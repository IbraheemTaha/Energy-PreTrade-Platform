# Energy Pre-Trade Data Intelligence Platform

A local Docker Compose platform for energy market data ingestion, validation, storage, analysis, API serving, dashboards, and monitoring.

The project is designed as a focused pre-trade data engineering system. It models how a trading-oriented data team can collect external market data, buffer it safely, validate and deduplicate events, store structured facts, generate operational signals, and expose the results through an API and dashboard.

This project is based on the earlier Enterprise AI Workflow Platform, but it has been refactored into a smaller and more focused energy market data platform.

![alt text](images/ui.PNG)


## What the platform does

The system implements this local pipeline:

```text
External energy market sources
  -> scraper service
  -> Redpanda Kafka-compatible topics
  -> processor service
  -> TimescaleDB fact tables
  -> analyzer service
  -> trading_signals table and Kafka signal topic
  -> FastAPI service
  -> Streamlit dashboard
  -> Prometheus and Grafana monitoring
```

The current implementation focuses on power prices, grid balance, carbon intensity, wind production, weather forecasts, commodity reference prices, and rule-based trading signals.

## Current status

This is a working local prototype, not a production trading system.

The current scraper uses real public/API-based sources where possible. Some sources require optional API keys and are skipped gracefully when the key is not set. The `DEMO_MODE` variable exists in the environment file and compose configuration, but the current scraper code is primarily real-source based and does not currently generate a full synthetic demo feed.

The Qdrant vector store and `/news/search` endpoint are present, but semantic news and regulatory ingestion is planned for later work. At the moment, Qdrant will only contain data if events with `payload_type = "news"` are produced and processed.

## Services

| Service | Container | Purpose |
|---|---|---|
| TimescaleDB | `energy-timescaledb` | Time-series and relational storage for raw events, fact tables, and trading signals |
| Redpanda | `energy-redpanda` | Kafka-compatible event buffer for raw, clean, and signal topics |
| Qdrant | `energy-qdrant` | Local vector database, currently prepared for future news/regulatory semantic search |
| Scraper | `energy-scraper` | Fetches external energy market data and publishes raw events to Redpanda |
| Processor | `energy-processor` | Consumes raw events, validates schema, deduplicates by hash, stores facts, and publishes clean events |
| Analyzer | `energy-analyzer` | Reads fact tables and emits rule-based market/system signals |
| FastAPI | `energy-api` | Exposes health, prices, system data, wind, carbon, commodities, raw events, signals, and metrics |
| Streamlit | `energy-dashboard` | Local dashboard for price history, latest signals, latest prices, raw events, and future semantic search |
| Prometheus | `energy-prometheus` | Collects service metrics |
| Grafana | `energy-grafana` | Visualizes operational metrics |

## Data sources

The scraper is implemented in:

```text
services/scraper/scraper_loop.py
```

Current source classes include:

| Source class | Data type | Key required |
|---|---|---|
| `EnerginetElspot` | DK1/DK2 day-ahead spot prices | No |
| `EnerginetSystemNow` | Danish grid balance and exchanges | No |
| `EnerginetCO2` | Carbon intensity | No |
| `EnerginetWind` | Wind production | No |
| `OpenMeteoWeather` | Weather forecast for western and eastern Denmark | No |
| `NordPoolPublic` | Public Nord Pool day-ahead price data | No |
| `ENTSOEDayAhead` | ENTSO-E day-ahead price data | Yes, `ENTSOE_API_KEY` |
| `ElectricityMapsCarbon` | Carbon intensity | Yes, `ELECTRICITY_MAPS_API_KEY` |
| `EIAGasPrice` | Henry Hub natural gas reference data | Yes, `EIA_API_KEY` |
| `YahooFinanceFutures` | Gas and oil futures reference prices | No |

The current Danish price configuration includes both `DK1` and `DK2`. This supports regional price analysis and enables DK1/DK2 spread features in the API and analyzer.

## Storage model

The database schema is defined in:

```text
scripts/init-db.sql
```

Main tables and views:

| Table or view | Purpose |
|---|---|
| `raw_events` | Raw deduplicated events from the Kafka raw topic |
| `fact_prices` | Time-series power price facts |
| `latest_prices` | View returning the latest price per zone, source, and product |
| `fact_system` | Grid balance and system data |
| `fact_wind` | Wind production facts |
| `fact_carbon` | Carbon intensity facts |
| `fact_weather` | Weather forecast facts |
| `fact_commodity` | Commodity reference prices |
| `trading_signals` | Analyzer-generated signals |
| `pipeline_runs` | Reserved table for service run/audit metadata |

Most fact tables are TimescaleDB hypertables, which makes them suitable for time-series queries.

## Kafka topics

Topic names are configured in `.env.example`:

```env
RAW_TOPIC=raw.marketdata
CLEAN_TOPIC=clean.marketdata
SIGNAL_TOPIC=trading.signals
```

Data flow:

```text
scraper -> raw.marketdata -> processor -> clean.marketdata
analyzer -> trading.signals
```

## Analyzer signals

The analyzer is implemented in:

```text
services/analyzer/analyzer_loop.py
```

It reads the fact tables and generates signals such as:

| Signal | Meaning |
|---|---|
| `negative_price` | Power price is below zero |
| `high_price_watch` | Latest price is above the configured high-price threshold |
| `low_price_watch` | Latest price is below the configured low-price threshold |
| `price_anomaly` | Latest price deviates from recent mean by a configured sigma threshold |
| `cross_zone_spread` | DK1/DK2 spread exceeds the configured threshold |
| `grid_imbalance` | System imbalance exceeds the configured MW threshold |
| `wind_curtailment_risk` | Wind share exceeds the configured generation-share threshold |
| `carbon_intensity_spike` | Carbon intensity exceeds the configured threshold |

Signal thresholds are configurable through environment variables.

## API endpoints

The API is implemented in:

```text
services/api/main.py
```

Main endpoints:

| Endpoint | Description |
|---|---|
| `GET /` | API metadata |
| `GET /health` | Database, Qdrant, and embedding model health |
| `GET /prices/latest` | Latest prices from the `latest_prices` view |
| `GET /prices/history?zone=DK1&hours=24` | Recent price history for a zone |
| `GET /prices/spread?hours=24` | DK1/DK2 price spread, when both zones are available |
| `GET /system/now` | Latest grid/system snapshot |
| `GET /system/history?hours=4` | Recent grid/system history |
| `GET /wind/latest?hours=24` | Recent wind production |
| `GET /carbon/now` | Latest carbon intensity |
| `GET /commodities/latest` | Latest commodity reference prices |
| `GET /signals/latest` | Latest generated signals |
| `GET /raw/latest` | Latest raw ingested events |
| `GET /news/search?q=wind` | Future-ready semantic search over indexed news events |
| `GET /metrics` | Prometheus metrics |

API authentication is optional. If `API_KEY` is empty, authentication is disabled for local development. If `API_KEY` is set, requests must include:

```text
X-API-Key: your_key
```

## Dashboard

The Streamlit dashboard is implemented in:

```text
services/streamlit/Home.py
```

It shows:

- API and service health
- price history by zone
- latest trading signals
- latest prices
- raw ingestion feed
- future-ready semantic search section

Important port note:

```env
FASTAPI_PORT=8001
API_URL=http://api:8000
```

`FASTAPI_PORT` controls the host port used by your browser. `API_URL` is used inside Docker, where the API service still listens on port `8000`.

## Dependency management

All custom Python services use `uv` inside their Dockerfiles.

Example pattern:

```dockerfile
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/
RUN uv pip install --system --no-cache -r requirements.txt
```

The custom services are:

```text
services/scraper
services/processor
services/analyzer
services/api
services/streamlit
```

## Environment variables

Start from:

```bash
cp .env.example .env
```

Main local settings:

```env
POSTGRES_USER=energy_user
POSTGRES_PASSWORD=energy_password
POSTGRES_DB=energy_db
POSTGRES_PORT=5432

REDPANDA_KAFKA_PORT=19092
REDPANDA_ADMIN_PORT=9644
QDRANT_PORT=6333
FASTAPI_PORT=8001
STREAMLIT_PORT=8501
PROMETHEUS_PORT=9090
GRAFANA_PORT=3000

RAW_TOPIC=raw.marketdata
CLEAN_TOPIC=clean.marketdata
SIGNAL_TOPIC=trading.signals

SCRAPE_INTERVAL_SECONDS=20
ANALYSIS_INTERVAL_SECONDS=30
API_URL=http://api:8000
```

Optional API keys:

```env
ENTSOE_API_KEY=
ELECTRICITY_MAPS_API_KEY=
EIA_API_KEY=
```

Analyzer thresholds:

```env
ANOMALY_SIGMA_THRESHOLD=2.0
HIGH_PRICE_THRESHOLD=100.0
LOW_PRICE_THRESHOLD=20.0
IMBALANCE_MW_THRESHOLD=500.0
CO2_SPIKE_THRESHOLD=200.0
SPREAD_THRESHOLD_EUR_MWH=10.0
WIND_SURPLUS_PCT=80.0
```

## Quick start

### 1. Create the environment file

```bash
make setup
```

### 2. Start the platform

```bash
make start
```

### 3. Open the services

Using the default `.env.example` ports:

```text
FastAPI docs:  http://localhost:8001/docs
Dashboard:     http://localhost:8501
Prometheus:    http://localhost:9090
Grafana:       http://localhost:3000
Redpanda API:  http://localhost:9644
Qdrant:        http://localhost:6333
```

Grafana default login:

```text
admin / admin
```

### 4. Check health

```bash
make health
```

or:

```bash
./scripts/check_system_health.sh
```

## Useful commands

Follow all logs:

```bash
make logs
```

Follow one service:

```bash
docker compose logs -f scraper
docker compose logs -f processor
docker compose logs -f analyzer
docker compose logs -f api
```

Check database counts:

```bash
docker compose exec timescaledb psql -U energy_user -d energy_db -c "SELECT COUNT(*) FROM raw_events;"
docker compose exec timescaledb psql -U energy_user -d energy_db -c "SELECT COUNT(*) FROM fact_prices;"
docker compose exec timescaledb psql -U energy_user -d energy_db -c "SELECT COUNT(*) FROM trading_signals;"
```

Show latest prices:

```bash
docker compose exec timescaledb psql -U energy_user -d energy_db -c "SELECT zone, source, delivery_start, price_eur_mwh FROM fact_prices ORDER BY created_at DESC LIMIT 10;"
```

Check Qdrant collections:

```bash
curl http://localhost:6333/collections
```

Check the `energy_news` collection point count:

```bash
curl -X POST http://localhost:6333/collections/energy_news/points/count \
  -H "Content-Type: application/json" \
  -d '{"exact": true}'
```

Delete all local project volumes and start fresh:

```bash
docker compose down -v --remove-orphans
docker compose up --build
```

## Troubleshooting

### API is reachable from the browser but not from Streamlit

Use the internal Docker URL in `.env`:

```env
API_URL=http://api:8000
```

Do not set it to `http://api:8001` unless the API container itself is configured to listen internally on `8001`.

### Price history is empty, but `fact_prices` has rows

The `/prices/history` endpoint filters by recent time:

```text
delivery_start >= NOW() - hours
```

If the stored data is old, the endpoint may return no rows. Check the stored timestamps:

```bash
docker compose exec timescaledb psql -U energy_user -d energy_db -c "SELECT zone, delivery_start, price_eur_mwh FROM fact_prices ORDER BY delivery_start DESC LIMIT 10;"
```

### Signals are empty

Signals require recent data that passes the analyzer rules. For example, price anomaly signals need enough recent price data, and DK1/DK2 spread signals require both DK1 and DK2 prices.

Check analyzer logs:

```bash
docker compose logs -f analyzer
```

### News search returns no results

This is expected unless news events have been added to the pipeline. The processor can index events with `payload_type = "news"`, but the current scraper does not yet ingest real news/regulatory sources.

### DK1/DK2 spread is empty

The `/prices/spread` endpoint and `cross_zone_spread` signal require matching DK1 and DK2 price records for the same delivery timestamps. If spread results are empty, check that both zones are being ingested and stored in `fact_prices`.

### A source fails while others work

External public APIs can change schemas, rate limits, or availability. Check the scraper logs:

```bash
docker compose logs -f scraper
```

The scraper catches per-source exceptions, logs the error, and continues running other sources.

## Repository structure

```text
.
├── docker-compose.yml
├── Makefile
├── .env.example
├── config/
│   ├── prometheus.yml
│   └── grafana/
│       └── datasources/
│           └── prometheus.yml
├── scripts/
│   ├── check_system_health.sh
│   ├── init-databases.sh
│   └── init-db.sql
├── services/
│   ├── analyzer/
│   │   ├── Dockerfile
│   │   ├── analyzer_loop.py
│   │   └── requirements.txt
│   ├── api/
│   │   ├── Dockerfile
│   │   ├── main.py
│   │   └── requirements.txt
│   ├── processor/
│   │   ├── Dockerfile
│   │   ├── processor_loop.py
│   │   └── requirements.txt
│   ├── scraper/
│   │   ├── Dockerfile
│   │   ├── scraper_loop.py
│   │   └── requirements.txt
│   ├── streamlit/
│   │   ├── Dockerfile
│   │   ├── Home.py
│   │   └── requirements.txt
│   └── images/
│       └── ui.PNG
└── README.md
```

## Design choices

This project intentionally avoids cloud storage and large platform components.

The goal is to keep the core pre-trade data workflow clear:

```text
collect data -> buffer events -> validate -> store -> analyze -> expose -> monitor
```

This makes the project easier to explain, run, debug, and extend.

## Limitations

- The platform is local-first and not hardened for production deployment.
- External source APIs may change or apply rate limits.
- Public website/API endpoints should not be treated as guaranteed market-data feeds.
- Semantic news and regulatory search is future-ready but not currently populated by the scraper.
- Authentication is optional and disabled by default unless `API_KEY` is set.
- The analyzer is rule-based and should not be interpreted as trading advice.

## Next steps

1. Add source-level retry/backoff with a shared `requests.Session` for all HTTP fetchers.
2. Add source run logging into Postgres so each scrape attempt has status, event count, error message, and timestamp.
4. Add real European gas market sources such as TTF and NBP from reliable providers.
5. Add real regulatory/news ingestion later, then populate Qdrant for semantic search.
6. Add data quality checks for freshness, missing values, schema drift, duplicate rates, and outlier ranges.
7. Add Grafana dashboards for scraper health, processor throughput, Kafka lag, API latency, and signal counts.
8. Add tests for scraper event schemas, processor routing, database inserts, and API endpoints.
9. Add CI checks for Docker Compose syntax, Python compilation, and dependency installation.
10. Consider separating high-frequency and low-frequency scrapers if the number of sources grows.
