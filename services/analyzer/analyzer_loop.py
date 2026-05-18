"""
Analyzer — reads fact tables, emits trading signals to Kafka + trading_signals.

New signals vs v1:
  - negative_price       — price < 0 (renewable oversupply, common in DK)
  - cross_zone_spread    — DK1/DK2 spread > threshold (interconnector signal)
  - grid_imbalance       — abs(imbalance_mw) > threshold
  - wind_curtailment_risk— wind covers >X% of total generation
  - carbon_intensity_spike— CO₂ g/kWh above threshold

All thresholds are env-var configurable.
Fingerprint-based dedup moves to DB (UNIQUE on fingerprint col),
so signals don't re-fire on every analyzer restart.
"""
from __future__ import annotations

import json
import os
import signal
import time
from datetime import datetime, timezone
from hashlib import sha256

import psycopg
from psycopg.rows import dict_row
from kafka import KafkaProducer
from prometheus_client import Counter, Gauge, start_http_server

# ── Config ────────────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
SIGNAL_TOPIC      = os.getenv("SIGNAL_TOPIC",  "trading.signals")
POSTGRES_URL      = os.getenv("POSTGRES_URL",  "postgresql://energy_user:energy_password@timescaledb:5432/energy_db")
INTERVAL_SECONDS  = int(os.getenv("ANALYSIS_INTERVAL_SECONDS", "30"))
METRICS_PORT      = int(os.getenv("METRICS_PORT", "9103"))

# Thresholds (all overridable)
ANOMALY_SIGMA    = float(os.getenv("ANOMALY_SIGMA_THRESHOLD",   "2.0"))
HIGH_PRICE       = float(os.getenv("HIGH_PRICE_THRESHOLD",      "100.0"))
LOW_PRICE        = float(os.getenv("LOW_PRICE_THRESHOLD",       "20.0"))
IMBALANCE_MW     = float(os.getenv("IMBALANCE_MW_THRESHOLD",    "500.0"))
CO2_SPIKE        = float(os.getenv("CO2_SPIKE_THRESHOLD",       "200.0"))  # g/kWh
SPREAD_THRESHOLD = float(os.getenv("SPREAD_THRESHOLD_EUR_MWH",  "10.0"))
WIND_SURPLUS_PCT = float(os.getenv("WIND_SURPLUS_PCT",          "80.0"))

# ── Metrics ───────────────────────────────────────────────────────────────────
SIGNALS_CREATED = Counter("analyzer_signals_created_total", "Signals created", ["signal_type", "severity"])
ANALYSIS_ERRORS = Counter("analyzer_errors_total", "Analyzer errors")
LAST_SUCCESS_TS = Gauge("analyzer_last_success_timestamp", "Last successful analysis")

_shutdown = False
_pg_conn: psycopg.Connection | None = None


# ── Postgres (with reconnect) ─────────────────────────────────────────────────
def _open_pg() -> psycopg.Connection:
    while not _shutdown:
        try:
            conn = psycopg.connect(POSTGRES_URL, autocommit=True)
            conn.cursor().execute("SELECT 1")
            return conn
        except Exception as exc:
            print(f"Postgres not ready: {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("Shutdown before Postgres ready")


def pg() -> psycopg.Connection:
    global _pg_conn
    try:
        if _pg_conn and not _pg_conn.closed:
            _pg_conn.cursor().execute("SELECT 1")
            return _pg_conn
    except Exception:
        _pg_conn = None
    _pg_conn = _open_pg()
    return _pg_conn


# ── Data fetchers ─────────────────────────────────────────────────────────────
def fetch_price_stats(conn: psycopg.Connection) -> list[dict]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            WITH latest AS (
                SELECT DISTINCT ON (zone)
                    zone, source, market, product,
                    delivery_start, price_eur_mwh
                FROM fact_prices
                WHERE delivery_start >= NOW() - INTERVAL '48 hours'
                ORDER BY zone, delivery_start DESC, created_at DESC
            ),
            stats AS (
                SELECT zone,
                    AVG(price_eur_mwh)        AS avg_24h,
                    STDDEV_POP(price_eur_mwh) AS std_24h,
                    COUNT(*)                  AS n
                FROM fact_prices
                WHERE delivery_start >= NOW() - INTERVAL '24 hours'
                GROUP BY zone
            )
            SELECT l.*, s.avg_24h, s.std_24h, s.n
            FROM latest l JOIN stats s ON l.zone = s.zone
        """)
        return list(cur.fetchall())


def fetch_dk_spread(conn: psycopg.Connection) -> dict | None:
    """Latest DK1 vs DK2 price spread."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT
                d1.delivery_start,
                d1.price_eur_mwh                          AS dk1_price,
                d2.price_eur_mwh                          AS dk2_price,
                ABS(d1.price_eur_mwh - d2.price_eur_mwh) AS spread
            FROM fact_prices d1
            JOIN fact_prices d2 ON d1.delivery_start = d2.delivery_start
            WHERE d1.zone = 'DK1' AND d2.zone = 'DK2'
              AND d1.delivery_start >= NOW() - INTERVAL '2 hours'
            ORDER BY d1.delivery_start DESC
            LIMIT 1
        """)
        return cur.fetchone()


def fetch_system_now(conn: psycopg.Connection) -> dict | None:
    """Most recent 5-min system balance record."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT * FROM fact_system
            WHERE event_time >= NOW() - INTERVAL '15 minutes'
            ORDER BY event_time DESC LIMIT 1
        """)
        return cur.fetchone()


def fetch_wind_vs_load(conn: psycopg.Connection) -> dict | None:
    """Latest wind % of total (wind + thermal) generation."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT
                w.event_time,
                w.total_mw AS wind_total_mw,
                COALESCE(s.central_power_mw, 0) + COALESCE(s.local_power_mw, 0) AS thermal_mw,
                CASE
                    WHEN (COALESCE(s.central_power_mw, 0) + COALESCE(s.local_power_mw, 0) + w.total_mw) > 0
                    THEN w.total_mw * 100.0
                         / (COALESCE(s.central_power_mw, 0) + COALESCE(s.local_power_mw, 0) + w.total_mw)
                END AS wind_pct
            FROM fact_wind w
            JOIN LATERAL (
                SELECT central_power_mw, local_power_mw
                FROM   fact_system
                WHERE  event_time BETWEEN w.event_time - INTERVAL '30 min'
                                      AND w.event_time + INTERVAL '30 min'
                ORDER BY ABS(EXTRACT(EPOCH FROM (event_time - w.event_time)))
                LIMIT 1
            ) s ON TRUE
            WHERE w.event_time >= NOW() - INTERVAL '2 hours'
            ORDER BY w.event_time DESC
            LIMIT 1
        """)
        return cur.fetchone()


def fetch_carbon_now(conn: psycopg.Connection) -> list[dict]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT DISTINCT ON (zone)
                zone, co2_g_per_kwh, event_time
            FROM fact_carbon
            WHERE event_time >= NOW() - INTERVAL '2 hours'
            ORDER BY zone, event_time DESC
        """)
        return list(cur.fetchall())


# ── Signal helpers ────────────────────────────────────────────────────────────
def _sig(zone: str, signal_type: str, severity: str,
         message: str, value: float | None = None,
         context: dict | None = None) -> dict:
    return {
        "zone": zone, "signal_type": signal_type,
        "severity": severity, "message": message,
        "value": value, "context": context or {},
    }


def _fingerprint(zone: str, signal_type: str) -> str:
    """Per-hour dedup key: same signal in same zone fires at most once per hour."""
    hour = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:00")
    return sha256(f"{zone}:{signal_type}:{hour}".encode()).hexdigest()[:32]


def emit(conn: psycopg.Connection, producer: KafkaProducer, sig: dict) -> None:
    fp = _fingerprint(sig["zone"], sig["signal_type"])
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO trading_signals
                (signal_time, zone, signal_type, severity, message, value, context, fingerprint)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (fingerprint) DO NOTHING
            RETURNING id
            """,
            (datetime.now(timezone.utc).isoformat(),
             sig["zone"], sig["signal_type"], sig["severity"],
             sig["message"], sig.get("value"),
             json.dumps(sig.get("context", {})), fp),
        )
        row = cur.fetchone()
    if row:
        sig["id"] = row[0]
        producer.send(SIGNAL_TOPIC, key=str(row[0]), value=sig)
        SIGNALS_CREATED.labels(signal_type=sig["signal_type"], severity=sig["severity"]).inc()
        print(f"[signal] {sig['severity'].upper():6} {sig['signal_type']} @ {sig['zone']}: {sig['message']}", flush=True)


# ── Signal builders ───────────────────────────────────────────────────────────
def price_signals(row: dict) -> list[dict]:
    sigs   = []
    latest = float(row["price_eur_mwh"])
    avg    = float(row["avg_24h"] or 0)
    std    = float(row["std_24h"] or 0)
    n      = int(row["n"] or 0)
    zone   = row["zone"]
    ctx    = {"avg_24h": avg, "std_24h": std, "n": n,
              "source": row["source"], "delivery_start": str(row["delivery_start"])}

    if latest < 0:
        sigs.append(_sig(zone, "negative_price", "high",
            f"{zone} price negative: {latest:.2f} EUR/MWh — renewable oversupply.", latest, ctx))
    elif latest >= HIGH_PRICE:
        sigs.append(_sig(zone, "high_price_watch", "medium",
            f"{zone} above {HIGH_PRICE} EUR/MWh: {latest:.2f}.", latest, ctx))
    elif 0 <= latest <= LOW_PRICE:
        sigs.append(_sig(zone, "low_price_watch", "low",
            f"{zone} below {LOW_PRICE} EUR/MWh: {latest:.2f}.", latest, ctx))

    if n >= 6 and std > 1.0:
        z = (latest - avg) / std
        if abs(z) >= ANOMALY_SIGMA:
            severity  = "high" if abs(z) >= 3.0 else "medium"
            direction = "above" if z > 0 else "below"
            sigs.append(_sig(zone, "price_anomaly", severity,
                f"{zone} price {direction} 24h mean by {abs(z):.1f}σ ({latest:.2f} vs avg {avg:.2f}).",
                latest, {**ctx, "z_score": round(z, 2)}))

    return sigs


def spread_signals(row: dict) -> list[dict]:
    spread = float(row["spread"])
    if spread < SPREAD_THRESHOLD:
        return []
    return [_sig("DK", "cross_zone_spread", "medium",
        f"DK1/DK2 spread {spread:.2f} EUR/MWh "
        f"(DK1={row['dk1_price']:.2f}, DK2={row['dk2_price']:.2f}) — interconnector opportunity.",
        spread, {"dk1": row["dk1_price"], "dk2": row["dk2_price"]})]


def imbalance_signals(row: dict) -> list[dict]:
    imb = row.get("imbalance_mw")
    if imb is None or abs(float(imb)) < IMBALANCE_MW:
        return []
    imb  = float(imb)
    side = "surplus" if imb > 0 else "deficit"
    return [_sig("DK", "grid_imbalance", "high",
        f"Grid {side}: {abs(imb):.0f} MW — short-term price impact likely.",
        imb, {"wind_mw": row.get("wind_power_mw"), "solar_mw": row.get("solar_power_mw")})]


def wind_curtailment_signals(row: dict) -> list[dict]:
    pct = row.get("wind_pct")
    if pct is None or float(pct) < WIND_SURPLUS_PCT:
        return []
    pct = float(pct)
    return [_sig("DK", "wind_curtailment_risk", "medium",
        f"Wind at {pct:.1f}% of total generation — curtailment or negative price risk.",
        pct, {"wind_mw": row.get("wind_total_mw"), "thermal_mw": row.get("thermal_mw")})]


def carbon_signals(rows: list[dict]) -> list[dict]:
    sigs = []
    for row in rows:
        co2 = row.get("co2_g_per_kwh")
        if co2 and float(co2) >= CO2_SPIKE:
            sigs.append(_sig(row["zone"], "carbon_intensity_spike", "medium",
                f"{row['zone']} CO₂ intensity {co2:.0f} g/kWh — high fossil mix.",
                float(co2), {}))
    return sigs


# ── Kafka ─────────────────────────────────────────────────────────────────────
def wait_for_kafka() -> KafkaProducer:
    while not _shutdown:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
                retries=10,
            )
        except Exception as exc:
            print(f"Kafka not ready: {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("Shutdown before Kafka ready")


def handle_shutdown(signum: int, _frame: object) -> None:
    global _shutdown
    _shutdown = True


# ── Main ──────────────────────────────────────────────────────────────────────
def main() -> None:
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT,  handle_shutdown)
    start_http_server(METRICS_PORT)

    conn     = pg()
    producer = wait_for_kafka()
    print(f"Analyzer ready. Interval: {INTERVAL_SECONDS}s → {SIGNAL_TOPIC}", flush=True)

    while not _shutdown:
        try:
            conn = pg()

            for row in fetch_price_stats(conn):
                for sig in price_signals(row):
                    emit(conn, producer, sig)

            if spread := fetch_dk_spread(conn):
                for sig in spread_signals(spread):
                    emit(conn, producer, sig)

            if system := fetch_system_now(conn):
                for sig in imbalance_signals(system):
                    emit(conn, producer, sig)

            if wind := fetch_wind_vs_load(conn):
                for sig in wind_curtailment_signals(wind):
                    emit(conn, producer, sig)

            for sig in carbon_signals(fetch_carbon_now(conn)):
                emit(conn, producer, sig)

            producer.flush(timeout=5)
            LAST_SUCCESS_TS.set(time.time())

        except Exception as exc:
            ANALYSIS_ERRORS.inc()
            print(f"Analysis error: {exc}", flush=True)

        time.sleep(INTERVAL_SECONDS)

    producer.close()
    conn.close()


if __name__ == "__main__":
    main()