"""
FastAPI service — energy pre-trade data API v2.

Improvements over v1:
  - psycopg_pool.ConnectionPool (no per-request reconnect)
  - Real sentence-transformer embeddings for semantic /news/search
  - API key auth via X-API-Key header (disabled if API_KEY env unset)
  - Keyset pagination on /prices/history
  - New endpoints: /prices/spread, /system/now, /system/history,
                   /wind/latest, /carbon/now, /commodities/latest,
                   /signals/latest (severity filter)
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import Counter, make_asgi_app
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from qdrant_client import QdrantClient
from sentence_transformers import SentenceTransformer

# ── Config ────────────────────────────────────────────────────────────────────
POSTGRES_URL    = os.getenv("POSTGRES_URL",  "postgresql://energy_user:energy_password@timescaledb:5432/energy_db")
QDRANT_URL      = os.getenv("QDRANT_URL",   "http://qdrant:6333")
API_TITLE       = os.getenv("API_TITLE",    "Energy Pre-Trade Data API")
API_KEY         = os.getenv("API_KEY",      "")   # empty = auth disabled (dev mode)
EMBED_MODEL     = os.getenv("EMBED_MODEL",  "all-MiniLM-L6-V2")
NEWS_COLLECTION = "energy_news"

# ── State ─────────────────────────────────────────────────────────────────────
_pool:  ConnectionPool | None = None
_embed: SentenceTransformer | None = None

# ── Metrics ───────────────────────────────────────────────────────────────────
REQUESTS = Counter("api_requests_total", "API requests", ["endpoint"])


# ── Lifespan ──────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _pool, _embed
    _pool  = ConnectionPool(POSTGRES_URL, min_size=2, max_size=10)
    print(f"Loading embedding model '{EMBED_MODEL}' …", flush=True)
    _embed = SentenceTransformer(EMBED_MODEL)
    print("API ready.", flush=True)
    yield
    _pool.close()


app = FastAPI(title=API_TITLE, version="2.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)
app.mount("/metrics", make_asgi_app())


# ── Auth ──────────────────────────────────────────────────────────────────────
def auth(x_api_key: Annotated[str, Header(alias="X-API-Key")] = "") -> None:
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header")


Authed = Annotated[None, Depends(auth)]


# ── DB helpers ────────────────────────────────────────────────────────────────
def _db(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    with _pool.connection() as conn:           # type: ignore[union-attr]
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]


def _one(sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = _db(sql, params)
    return rows[0] if rows else None


def _j(v: Any) -> Any:
    """Recursively make values JSON-serialisable (datetime → ISO string)."""
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if isinstance(v, dict):
        return {k: _j(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_j(x) for x in v]
    return v


def _embed(text: str) -> list[float]:
    return _embed_model().encode(text, normalize_embeddings=True).tolist()


def _embed_model() -> SentenceTransformer:
    if _embed is None:
        raise HTTPException(status_code=503, detail="Embedding model not loaded")
    return _embed


# ── Root / health ─────────────────────────────────────────────────────────────
@app.get("/")
def root() -> dict:
    return {
        "name":    API_TITLE,
        "version": "2.0.0",
        "auth":    "X-API-Key header required" if API_KEY else "disabled (set API_KEY to enable)",
    }


@app.get("/health")
def health() -> dict:
    REQUESTS.labels(endpoint="/health").inc()
    db_ok, qdrant_ok = False, False
    try:
        _db("SELECT 1")
        db_ok = True
    except Exception:
        pass
    try:
        QdrantClient(url=QDRANT_URL).get_collections()
        qdrant_ok = True
    except Exception:
        pass
    return {
        "status":      "healthy" if (db_ok and qdrant_ok) else "degraded",
        "database":    db_ok,
        "qdrant":      qdrant_ok,
        "embed_model": EMBED_MODEL,
    }


# ── Prices ────────────────────────────────────────────────────────────────────
@app.get("/prices/latest")
def prices_latest(_: Authed, limit: int = Query(50, ge=1, le=500)) -> dict:
    REQUESTS.labels(endpoint="/prices/latest").inc()
    rows = _db("""
        SELECT zone, source, market, product,
               delivery_start, price_eur_mwh, currency, created_at
        FROM   latest_prices
        ORDER BY zone, source
        LIMIT %s
    """, (limit,))
    return {"count": len(rows), "items": _j(rows)}


@app.get("/prices/history")
def prices_history(
    _:      Authed,
    zone:   str = Query("DK1"),
    hours:  int = Query(24, ge=1, le=168),
    limit:  int = Query(500, ge=1, le=5000),
    before: str = Query("", description="Keyset cursor: ISO delivery_start from previous page"),
) -> dict:
    REQUESTS.labels(endpoint="/prices/history").inc()
    if before:
        rows = _db("""
            SELECT zone, source, market, product, delivery_start, price_eur_mwh, currency
            FROM   fact_prices
            WHERE  zone = %s
              AND  delivery_start >= NOW() - (%s || ' hours')::interval
              AND  delivery_start <  %s::timestamptz
            ORDER BY delivery_start DESC
            LIMIT %s
        """, (zone.upper(), str(hours), before, limit))
    else:
        rows = _db("""
            SELECT zone, source, market, product, delivery_start, price_eur_mwh, currency
            FROM   fact_prices
            WHERE  zone = %s AND delivery_start >= NOW() - (%s || ' hours')::interval
            ORDER BY delivery_start DESC
            LIMIT %s
        """, (zone.upper(), str(hours), limit))
    next_cursor = _j(rows[-1]["delivery_start"]) if len(rows) == limit else None
    return {"zone": zone.upper(), "count": len(rows),
            "next_cursor": next_cursor, "items": _j(rows)}


@app.get("/prices/spread")
def prices_spread(_: Authed, hours: int = Query(24, ge=1, le=168)) -> dict:
    """DK1 vs DK2 hourly spread — primary interconnector / arbitrage signal."""
    REQUESTS.labels(endpoint="/prices/spread").inc()
    rows = _db("""
        SELECT
            d1.delivery_start,
            d1.price_eur_mwh                          AS dk1_price,
            d2.price_eur_mwh                          AS dk2_price,
            (d1.price_eur_mwh - d2.price_eur_mwh)    AS spread_dk1_minus_dk2
        FROM   fact_prices d1
        JOIN   fact_prices d2 ON d1.delivery_start = d2.delivery_start
        WHERE  d1.zone = 'DK1' AND d2.zone = 'DK2'
          AND  d1.delivery_start >= NOW() - (%s || ' hours')::interval
        ORDER BY d1.delivery_start ASC
    """, (str(hours),))
    return {"count": len(rows), "items": _j(rows)}


# ── System balance ────────────────────────────────────────────────────────────
@app.get("/system/now")
def system_now(_: Authed) -> dict:
    """Latest 5-min grid snapshot: wind, solar, exchanges, imbalance."""
    REQUESTS.labels(endpoint="/system/now").inc()
    row = _one("SELECT * FROM fact_system ORDER BY event_time DESC LIMIT 1")
    if not row:
        raise HTTPException(status_code=404, detail="No system data yet")
    return _j(row)


@app.get("/system/history")
def system_history(_: Authed, hours: int = Query(4, ge=1, le=48)) -> dict:
    REQUESTS.labels(endpoint="/system/history").inc()
    rows = _db("""
        SELECT event_time, wind_power_mw, solar_power_mw, central_power_mw,
               exchange_no_mw, exchange_se_mw, exchange_de_mw, imbalance_mw
        FROM   fact_system
        WHERE  event_time >= NOW() - (%s || ' hours')::interval
        ORDER BY event_time ASC
    """, (str(hours),))
    return {"count": len(rows), "items": _j(rows)}


# ── Wind ──────────────────────────────────────────────────────────────────────
@app.get("/wind/latest")
def wind_latest(_: Authed, hours: int = Query(24, ge=1, le=168)) -> dict:
    """Onshore + offshore wind production history."""
    REQUESTS.labels(endpoint="/wind/latest").inc()
    rows = _db("""
        SELECT event_time, zone, onshore_mw, offshore_mw, total_mw
        FROM   fact_wind
        WHERE  event_time >= NOW() - (%s || ' hours')::interval
        ORDER BY event_time DESC LIMIT 500
    """, (str(hours),))
    return {"count": len(rows), "items": _j(rows)}


# ── Carbon ────────────────────────────────────────────────────────────────────
@app.get("/carbon/now")
def carbon_now(_: Authed) -> dict:
    """Latest CO₂ intensity per price area (g CO₂eq/kWh)."""
    REQUESTS.labels(endpoint="/carbon/now").inc()
    rows = _db("""
        SELECT DISTINCT ON (zone)
            zone, co2_g_per_kwh, source, event_time
        FROM   fact_carbon
        WHERE  event_time >= NOW() - INTERVAL '2 hours'
        ORDER BY zone, event_time DESC
    """)
    return {"count": len(rows), "items": _j(rows)}


# ── Commodities ───────────────────────────────────────────────────────────────
@app.get("/commodities/latest")
def commodities_latest(_: Authed) -> dict:
    """Latest gas (Henry Hub) and oil (Brent) futures prices."""
    REQUESTS.labels(endpoint="/commodities/latest").inc()
    rows = _db("""
        SELECT DISTINCT ON (zone, market)
            zone, source, market, price, currency, unit, symbol, event_time
        FROM   fact_commodity
        WHERE  event_time >= NOW() - INTERVAL '2 hours'
        ORDER BY zone, market, event_time DESC
    """)
    return {"count": len(rows), "items": _j(rows)}


# ── Signals ───────────────────────────────────────────────────────────────────
@app.get("/signals/latest")
def signals_latest(
    _:        Authed,
    limit:    int = Query(50, ge=1, le=500),
    severity: str = Query("", description="Filter: high | medium | low"),
    zone:     str = Query("",  description="Filter by zone, e.g. DK1, DK, DK2"),
) -> dict:
    REQUESTS.labels(endpoint="/signals/latest").inc()
    where = ["1=1"]
    params: list = []
    if severity:
        where.append("severity = %s")
        params.append(severity)
    if zone:
        where.append("zone = %s")
        params.append(zone.upper())
    params.append(limit)
    rows = _db(f"""
        SELECT id, signal_time, zone, signal_type, severity, message, value, context
        FROM   trading_signals
        WHERE  {' AND '.join(where)}
        ORDER BY signal_time DESC LIMIT %s
    """, tuple(params))
    return {"count": len(rows), "items": _j(rows)}


# ── News semantic search ──────────────────────────────────────────────────────
@app.get("/news/search")
def news_search(
    _:     Authed,
    q:     str = Query(..., min_length=2),
    limit: int = Query(5, ge=1, le=20),
) -> dict:
    """Semantic similarity search over ingested news events using real embeddings."""
    REQUESTS.labels(endpoint="/news/search").inc()
    try:
        client = QdrantClient(url=QDRANT_URL)
        hits   = client.search(
            collection_name=NEWS_COLLECTION,
            query_vector=_embed_model().encode(q, normalize_embeddings=True).tolist(),
            limit=limit,
            with_payload=True,
        )
        return {
            "query": q,
            "count": len(hits),
            "items": [{"score": round(h.score, 4), "payload": h.payload} for h in hits],
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Vector search error: {exc}") from exc


# ── Raw events ────────────────────────────────────────────────────────────────
@app.get("/raw/latest")
def raw_latest(_: Authed, limit: int = Query(50, ge=1, le=500)) -> dict:
    REQUESTS.labels(endpoint="/raw/latest").inc()
    rows = _db("""
        SELECT id, source, market, zone, payload_type, event_time, ingested_at
        FROM   raw_events
        ORDER BY ingested_at DESC LIMIT %s
    """, (limit,))
    return {"count": len(rows), "items": _j(rows)}