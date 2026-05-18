"""
Processor — consumes raw.marketdata, deduplicates via raw_events,
routes each payload type to its own fact table, embeds news into Qdrant.

Improvements over v1:
  - Real sentence-transformer embeddings (384-dim, all-MiniLM-L6-L2)
  - Routes all 10 scraper payload types to dedicated fact tables
  - Postgres reconnect guard (no silent failures after DB restart)
  - Qdrant collection auto-recreated if vector size changed
"""
from __future__ import annotations

import json
import os
import signal
import time
from datetime import datetime
from hashlib import sha256
from typing import Any

import psycopg
from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter, Gauge, start_http_server
from pydantic import BaseModel, Field, ValidationError
from qdrant_client import QdrantClient
from qdrant_client.http.models import Distance, PointStruct, VectorParams
from sentence_transformers import SentenceTransformer

# ── Config ────────────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
RAW_TOPIC         = os.getenv("RAW_TOPIC",   "raw.marketdata")
CLEAN_TOPIC       = os.getenv("CLEAN_TOPIC", "clean.marketdata")
POSTGRES_URL      = os.getenv("POSTGRES_URL", "postgresql://energy_user:energy_password@timescaledb:5432/energy_db")
QDRANT_URL        = os.getenv("QDRANT_URL",  "http://qdrant:6333")
METRICS_PORT      = int(os.getenv("METRICS_PORT", "9102"))
EMBED_MODEL       = os.getenv("EMBED_MODEL", "all-MiniLM-L6-V2")
NEWS_COLLECTION   = "energy_news"
VECTOR_SIZE       = 384  # all-MiniLM-L6-V2

# ── Metrics ───────────────────────────────────────────────────────────────────
EVENTS_CONSUMED = Counter("processor_events_consumed_total", "Raw events consumed",    ["payload_type"])
EVENTS_STORED   = Counter("processor_events_stored_total",   "Events routed to tables",["payload_type"])
EVENTS_DEDUPED  = Counter("processor_events_deduped_total",  "Duplicate events skipped")
VALIDATION_ERRS = Counter("processor_validation_errors_total","Validation errors")
LAST_SUCCESS_TS = Gauge("processor_last_success_timestamp",  "Last successful process")

_shutdown = False
_pg_conn: psycopg.Connection | None = None
_embedder: SentenceTransformer | None = None


# ── Model ─────────────────────────────────────────────────────────────────────
class RawMarketEvent(BaseModel):
    source:       str
    market:       str
    zone:         str
    payload_type: str = "market_price"
    event_time:   datetime
    payload:      dict[str, Any]
    event_hash:   str = Field(default="")

    def ensure_hash(self) -> str:
        if self.event_hash:
            return self.event_hash
        body   = self.model_dump(mode="json", exclude={"event_hash"})
        stable = json.dumps(body, sort_keys=True, separators=(",", ":"))
        self.event_hash = sha256(stable.encode()).hexdigest()
        return self.event_hash


# ── Embedding ─────────────────────────────────────────────────────────────────
def get_embedder() -> SentenceTransformer:
    global _embedder
    if _embedder is None:
        print(f"Loading embedding model '{EMBED_MODEL}' …", flush=True)
        _embedder = SentenceTransformer(EMBED_MODEL)
        print("Embedding model ready.", flush=True)
    return _embedder


def embed(text: str) -> list[float]:
    return get_embedder().encode(text, normalize_embeddings=True).tolist()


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
    """Return a live connection, reconnecting transparently after DB restart."""
    global _pg_conn
    try:
        if _pg_conn and not _pg_conn.closed:
            _pg_conn.cursor().execute("SELECT 1")
            return _pg_conn
    except Exception:
        _pg_conn = None
    _pg_conn = _open_pg()
    return _pg_conn


# ── Insert: raw_events dedup gate ─────────────────────────────────────────────
def insert_raw(event: RawMarketEvent) -> bool:
    """Returns True only if this is a new event (not a duplicate)."""
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw_events (event_hash, source, market, zone, payload_type, event_time, payload)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING id
            """,
            (event.event_hash, event.source, event.market, event.zone,
             event.payload_type, event.event_time, json.dumps(event.payload)),
        )
        return cur.fetchone() is not None


# ── Insert: power prices (day-ahead, intraday, transparency) ──────────────────
def insert_price(event: RawMarketEvent) -> None:
    p = event.payload
    if "price_eur_mwh" not in p or "delivery_start" not in p:
        return
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_prices
                (source, market, zone, product, delivery_start, price_eur_mwh, currency, event_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (event.source, event.market, event.zone,
             p.get("product", "hourly"), p["delivery_start"],
             float(p["price_eur_mwh"]), p.get("currency", "EUR"), event.event_hash),
        )


# ── Insert: system balance (Energinet PowerSystemRightNow) ────────────────────
def insert_system(event: RawMarketEvent) -> None:
    p = event.payload
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_system
                (event_time, zone, source,
                 central_power_mw, local_power_mw, wind_power_mw, solar_power_mw,
                 exchange_no_mw, exchange_se_mw, exchange_de_mw, imbalance_mw, event_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (event.event_time, event.zone, event.source,
             p.get("central_power_mw"), p.get("local_power_mw"),
             p.get("wind_power_mw"),    p.get("solar_power_mw"),
             p.get("exchange_no_mw"),   p.get("exchange_se_mw"),
             p.get("exchange_de_mw"),   p.get("imbalance_mw"),
             event.event_hash),
        )


# ── Insert: wind production ───────────────────────────────────────────────────
def insert_wind(event: RawMarketEvent) -> None:
    p = event.payload
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_wind
                (event_time, zone, source, onshore_mw, offshore_mw, total_mw, event_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (event.event_time, event.zone, event.source,
             p.get("onshore_mw"), p.get("offshore_mw"), p.get("total_mw"),
             event.event_hash),
        )


# ── Insert: carbon intensity (Energinet CO2Emis, Electricity Maps) ────────────
def insert_carbon(event: RawMarketEvent) -> None:
    p   = event.payload
    co2 = p.get("co2_g_per_kwh") or p.get("carbon_intensity_gco2eq_kwh")
    if co2 is None:
        return
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_carbon (event_time, zone, source, co2_g_per_kwh, event_hash)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (event.event_time, event.zone, event.source, float(co2), event.event_hash),
        )


# ── Insert: weather forecast (Open Meteo) ─────────────────────────────────────
def insert_weather(event: RawMarketEvent) -> None:
    p = event.payload
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_weather
                (event_time, zone, source,
                 temperature_c, wind_speed_10m_ms, wind_speed_100m_ms,
                 solar_radiation_wm2, event_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (event.event_time, event.zone, event.source,
             p.get("temperature_c"),      p.get("wind_speed_10m_ms"),
             p.get("wind_speed_100m_ms"), p.get("solar_radiation_wm2"),
             event.event_hash),
        )


# ── Insert: commodity futures (Yahoo Finance / EIA) ───────────────────────────
def insert_commodity(event: RawMarketEvent) -> None:
    p     = event.payload
    price = p.get("price") or p.get("price_usd_mcf")
    if price is None:
        return
    with pg().cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_commodity
                (event_time, zone, source, market, price, currency, unit, symbol, event_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (event.event_time, event.zone, event.source, event.market,
             float(price), p.get("currency", "USD"),
             p.get("unit"), p.get("symbol"), event.event_hash),
        )


# ── Upsert: Qdrant news vectors ───────────────────────────────────────────────
def upsert_news_vector(client: QdrantClient, event: RawMarketEvent) -> None:
    if event.payload_type != "news":
        return
    text = " | ".join(
        f"{k}: {v}" for k, v in event.payload.items()
        if isinstance(v, str) and v
    )
    client.upsert(
        collection_name=NEWS_COLLECTION,
        points=[PointStruct(
            id      = int(event.event_hash[:15], 16),
            vector  = embed(text),
            payload = {
                "event_hash": event.event_hash,
                "source":     event.source,
                "market":     event.market,
                "zone":       event.zone,
                "event_time": event.event_time.isoformat(),
                "text":       text[:4000],
            },
        )],
    )


# ── Router: market → insert function ─────────────────────────────────────────
_ROUTES = {
    "power_day_ahead": insert_price,
    "power_intraday":  insert_price,
    "transparency":    insert_price,   # ENTSO-E day-ahead
    "system_data":     insert_system,
    "wind_production": insert_wind,
    "carbon_intensity":insert_carbon,
    "weather":         insert_weather,
    "gas":             insert_commodity,
    "oil":             insert_commodity,
}


def route(event: RawMarketEvent) -> None:
    handler = _ROUTES.get(event.market)
    if handler:
        handler(event)
    else:
        print(f"[processor] no route for market='{event.market}' source='{event.source}'", flush=True)


# ── Qdrant setup ──────────────────────────────────────────────────────────────
def wait_for_qdrant() -> QdrantClient:
    while not _shutdown:
        try:
            client    = QdrantClient(url=QDRANT_URL)
            existing  = {c.name for c in client.get_collections().collections}
            if NEWS_COLLECTION in existing:
                size = client.get_collection(NEWS_COLLECTION).config.params.vectors.size
                if size != VECTOR_SIZE:
                    print(f"[qdrant] Size mismatch ({size} → {VECTOR_SIZE}): recreating", flush=True)
                    client.delete_collection(NEWS_COLLECTION)
                    existing.discard(NEWS_COLLECTION)
            if NEWS_COLLECTION not in existing:
                client.create_collection(
                    collection_name=NEWS_COLLECTION,
                    vectors_config=VectorParams(size=VECTOR_SIZE, distance=Distance.COSINE),
                )
            return client
        except Exception as exc:
            print(f"Qdrant not ready: {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("Shutdown before Qdrant ready")


def wait_for_consumer() -> KafkaConsumer:
    while not _shutdown:
        try:
            return KafkaConsumer(
                RAW_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id="energy-processor",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode()),
            )
        except Exception as exc:
            print(f"Kafka consumer not ready: {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("Shutdown before Kafka ready")


def wait_for_producer() -> KafkaProducer:
    while not _shutdown:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
                retries=10,
            )
        except Exception as exc:
            print(f"Kafka producer not ready: {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("Shutdown before Kafka ready")


# ── Main ──────────────────────────────────────────────────────────────────────
def handle_shutdown(signum: int, _frame: object) -> None:
    global _shutdown
    _shutdown = True


def main() -> None:
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT,  handle_shutdown)
    start_http_server(METRICS_PORT)

    get_embedder()           # warm-up model at start — don't block first message
    qdrant   = wait_for_qdrant()
    consumer = wait_for_consumer()
    producer = wait_for_producer()
    pg()                     # open initial PG connection

    print(f"Processor ready. {RAW_TOPIC} → [{', '.join(_ROUTES)}] → {CLEAN_TOPIC}", flush=True)

    while not _shutdown:
        records = consumer.poll(timeout_ms=1000, max_records=50)
        for _tp, messages in records.items():
            for msg in messages:
                try:
                    event = RawMarketEvent.model_validate(msg.value)
                    event.ensure_hash()
                    EVENTS_CONSUMED.labels(payload_type=event.payload_type).inc()

                    if not insert_raw(event):
                        EVENTS_DEDUPED.inc()
                        continue

                    route(event)
                    upsert_news_vector(qdrant, event)
                    producer.send(CLEAN_TOPIC, key=event.event_hash, value=event.model_dump(mode="json"))
                    EVENTS_STORED.labels(payload_type=event.payload_type).inc()
                    LAST_SUCCESS_TS.set(time.time())

                except ValidationError as exc:
                    VALIDATION_ERRS.inc()
                    print(f"Validation error: {exc}", flush=True)
                except Exception as exc:
                    print(f"Processing error: {exc}", flush=True)

        producer.flush(timeout=5)

    consumer.close()
    producer.close()
    if _pg_conn and not _pg_conn.closed:
        _pg_conn.close()


if __name__ == "__main__":
    main()