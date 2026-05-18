CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS raw_events (
    id BIGSERIAL PRIMARY KEY,
    event_hash TEXT NOT NULL UNIQUE,
    source TEXT NOT NULL,
    market TEXT NOT NULL,
    zone TEXT NOT NULL,
    payload_type TEXT NOT NULL DEFAULT 'market_price',
    event_time TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_events_source_time ON raw_events (source, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_raw_events_zone_time ON raw_events (zone, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_raw_events_payload_gin ON raw_events USING GIN (payload);

CREATE TABLE IF NOT EXISTS fact_prices (
    id BIGSERIAL,
    source TEXT NOT NULL,
    market TEXT NOT NULL,
    zone TEXT NOT NULL,
    product TEXT NOT NULL,
    delivery_start TIMESTAMPTZ NOT NULL,
    price_eur_mwh DOUBLE PRECISION NOT NULL,
    currency TEXT NOT NULL DEFAULT 'EUR',
    event_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, delivery_start)
);

SELECT create_hypertable('fact_prices', 'delivery_start', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_fact_prices_zone_time ON fact_prices (zone, delivery_start DESC);
CREATE INDEX IF NOT EXISTS idx_fact_prices_source_time ON fact_prices (source, delivery_start DESC);

CREATE TABLE IF NOT EXISTS trading_signals (
    id BIGSERIAL PRIMARY KEY,
    signal_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    zone TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    message TEXT NOT NULL,
    value DOUBLE PRECISION,
    context JSONB NOT NULL DEFAULT '{}'::JSONB
);

CREATE INDEX IF NOT EXISTS idx_trading_signals_time ON trading_signals (signal_time DESC);
CREATE INDEX IF NOT EXISTS idx_trading_signals_zone_time ON trading_signals (zone, signal_time DESC);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id BIGSERIAL PRIMARY KEY,
    service_name TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    details JSONB NOT NULL DEFAULT '{}'::JSONB
);

CREATE OR REPLACE VIEW latest_prices AS
SELECT DISTINCT ON (zone, source, product)
    zone,
    source,
    market,
    product,
    delivery_start,
    price_eur_mwh,
    currency,
    created_at
FROM fact_prices
ORDER BY zone, source, product, delivery_start DESC;



-- System balance (Energinet PowerSystemRightNow5Minutes)
CREATE TABLE IF NOT EXISTS fact_system (
    id               BIGSERIAL,
    event_time       TIMESTAMPTZ      NOT NULL,
    zone             TEXT             NOT NULL,
    source           TEXT             NOT NULL,
    central_power_mw DOUBLE PRECISION,
    local_power_mw   DOUBLE PRECISION,
    wind_power_mw    DOUBLE PRECISION,
    solar_power_mw   DOUBLE PRECISION,
    exchange_no_mw   DOUBLE PRECISION,
    exchange_se_mw   DOUBLE PRECISION,
    exchange_de_mw   DOUBLE PRECISION,
    imbalance_mw     DOUBLE PRECISION,
    event_hash       TEXT,
    created_at       TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
);
SELECT create_hypertable('fact_system', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_fact_system_hash
ON fact_system (event_hash)
WHERE event_hash IS NOT NULL;

-- Wind production
CREATE TABLE IF NOT EXISTS fact_wind (
    id          BIGSERIAL,
    event_time  TIMESTAMPTZ      NOT NULL,
    zone        TEXT             NOT NULL,
    source      TEXT             NOT NULL,
    onshore_mw  DOUBLE PRECISION,
    offshore_mw DOUBLE PRECISION,
    total_mw    DOUBLE PRECISION,
    event_hash  TEXT,
    created_at  TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
);
SELECT create_hypertable('fact_wind', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_fact_wind_hash
ON fact_wind (event_hash)
WHERE event_hash IS NOT NULL;

-- Carbon intensity
CREATE TABLE IF NOT EXISTS fact_carbon (
    id            BIGSERIAL,
    event_time    TIMESTAMPTZ      NOT NULL,
    zone          TEXT             NOT NULL,
    source        TEXT             NOT NULL,
    co2_g_per_kwh DOUBLE PRECISION,
    event_hash    TEXT,
    created_at    TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
);
SELECT create_hypertable('fact_carbon', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_fact_carbon_hash
ON fact_carbon (event_hash)
WHERE event_hash IS NOT NULL;

-- Weather forecast
CREATE TABLE IF NOT EXISTS fact_weather (
    id                  BIGSERIAL,
    event_time          TIMESTAMPTZ      NOT NULL,
    zone                TEXT             NOT NULL,
    source              TEXT             NOT NULL,
    temperature_c       DOUBLE PRECISION,
    wind_speed_10m_ms   DOUBLE PRECISION,
    wind_speed_100m_ms  DOUBLE PRECISION,
    solar_radiation_wm2 DOUBLE PRECISION,
    event_hash          TEXT,
    created_at          TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
);
SELECT create_hypertable('fact_weather', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_fact_weather_hash
ON fact_weather (event_hash)
WHERE event_hash IS NOT NULL;

-- Commodity futures
CREATE TABLE IF NOT EXISTS fact_commodity (
    id         BIGSERIAL,
    event_time TIMESTAMPTZ      NOT NULL,
    zone       TEXT             NOT NULL,
    source     TEXT             NOT NULL,
    market     TEXT             NOT NULL,
    price      DOUBLE PRECISION,
    currency   TEXT,
    unit       TEXT,
    symbol     TEXT,
    event_hash TEXT,
    created_at TIMESTAMPTZ      DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
);
SELECT create_hypertable('fact_commodity', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_fact_commodity_hash
ON fact_commodity (event_hash)
WHERE event_hash IS NOT NULL;

-- Fingerprint column on trading_signals for DB-level dedup
ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS fingerprint TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS ux_trading_signals_fp ON trading_signals (fingerprint) WHERE fingerprint IS NOT NULL;

-- Unique index on fact_prices event_hash for idempotent inserts
CREATE INDEX IF NOT EXISTS idx_fact_prices_hash
ON fact_prices (event_hash)
WHERE event_hash IS NOT NULL;