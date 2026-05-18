"""
Energy scraper service — 10 real market data sources.

Sources (no key required):
  1. Energinet Elspot         — DK1/DK2 day-ahead spot prices
  2. Energinet Power System   — Live DK grid balance (5-min)
  3. Energinet CO2 Intensity  — g CO₂/kWh per price area
  4. Energinet Wind Power     — Onshore + offshore production
  5. Open Meteo Weather       — Wind speed, solar radiation, temperature
  6. Nord Pool Public API     — Day-ahead prices all areas incl. DK1/DK2

Sources (optional API key — skipped gracefully if not set):
  7. ENTSO-E Transparency     — ENTSOE_API_KEY   (free at transparency.entsoe.eu)
  8. Electricity Maps         — ELECTRICITY_MAPS_API_KEY (free tier at electricitymap.org)
  9. EIA Natural Gas          — EIA_API_KEY       (free at eia.gov/opendata)
 10. Yahoo Finance Futures    — no key (NG=F Henry Hub, BZ=F Brent via yfinance)
"""

from __future__ import annotations

import json
import os
import signal
import time
import xml.etree.ElementTree as ET
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from typing import Any

import requests
import yfinance as yf
from kafka import KafkaProducer
from prometheus_client import Counter, Gauge, start_http_server
from pydantic import BaseModel, Field

# ── Config ────────────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
RAW_TOPIC         = os.getenv("RAW_TOPIC", "raw.marketdata")
LOOP_INTERVAL     = int(os.getenv("SCRAPE_INTERVAL_SECONDS", "60"))
METRICS_PORT      = int(os.getenv("METRICS_PORT", "9101"))

ENTSOE_API_KEY         = os.getenv("ENTSOE_API_KEY", "")
ELECTRICITY_MAPS_KEY   = os.getenv("ELECTRICITY_MAPS_API_KEY", "")
EIA_API_KEY            = os.getenv("EIA_API_KEY", "")

# ── Prometheus ────────────────────────────────────────────────────────────────
EVENTS_PUBLISHED = Counter(
    "scraper_events_published_total", "Raw events published", ["source", "market"]
)
SCRAPE_ERRORS    = Counter("scraper_errors_total", "Scrape errors", ["source"])
LAST_SUCCESS_TS  = Gauge("scraper_last_success_timestamp", "Last successful publish")

_shutdown = False


# ── Domain model ─────────────────────────────────────────────────────────────
class RawMarketEvent(BaseModel):
    source:       str
    market:       str
    zone:         str
    payload_type: str = "market_price"
    event_time:   datetime
    payload:      dict[str, Any]
    event_hash:   str = Field(default="")

    def with_hash(self) -> "RawMarketEvent":
        body   = self.model_dump(mode="json", exclude={"event_hash"})
        stable = json.dumps(body, sort_keys=True, separators=(",", ":"))
        self.event_hash = sha256(stable.encode()).hexdigest()
        return self


# ── Base fetcher ──────────────────────────────────────────────────────────────
class Fetcher(ABC):
    name: str
    min_interval: int = 60  # seconds between real fetches

    def __init__(self) -> None:
        self._last_fetch: float = 0.0

    def _due(self) -> bool:
        return (time.time() - self._last_fetch) >= self.min_interval

    def fetch_safe(self) -> list[RawMarketEvent]:
        if not self._due():
            return []
        try:
            events = self.fetch()
            self._last_fetch = time.time()
            print(f"[{self.name}] published {len(events)} events", flush=True)
            return events
        except Exception as exc:
            SCRAPE_ERRORS.labels(source=self.name).inc()
            print(f"[{self.name}] ERROR: {exc}", flush=True)
            return []

    @abstractmethod
    def fetch(self) -> list[RawMarketEvent]: ...


# ── 1. Energinet Elspot Prices ────────────────────────────────────────────────
class EnerginetElspot(Fetcher):
    """DK1 / DK2 hourly day-ahead spot prices (EUR and DKK).
    Endpoint: https://api.energidataservice.dk/dataset/Elspotprices
    Docs: https://www.energidataservice.dk/
    """
    name         = "energinet_elspot"
    min_interval = 300

    def fetch(self) -> list[RawMarketEvent]:
        r = requests.get(
            "https://api.energidataservice.dk/dataset/Elspotprices",
            params={
                "limit":    48,
                "filter":   json.dumps({"PriceArea": ["DK1", "DK2"]}),
                "sort":     "HourUTC DESC",
                "timezone": "UTC",
            },
            timeout=20,
        )
        r.raise_for_status()
        events = []
        for rec in r.json().get("records", []):
            if rec.get("SpotPriceEUR") is None:
                continue
            events.append(RawMarketEvent(
                source     = self.name,
                market     = "power_day_ahead",
                zone       = rec["PriceArea"],
                event_time = datetime.fromisoformat(rec["HourUTC"]).replace(tzinfo=timezone.utc),
                payload    = {
                    "price_eur_mwh":  float(rec["SpotPriceEUR"]),
                    "price_dkk_mwh":  float(rec.get("SpotPriceDKK") or 0),
                    "currency":       "EUR",
                    "delivery_start": rec["HourUTC"],
                },
            ).with_hash())
        return events


# ── 2. Energinet Power System Right Now ───────────────────────────────────────
class EnerginetSystemNow(Fetcher):
    """Real-time DK grid: central/local/wind/solar power, cross-border flows,
    imbalance (5-min resolution).
    """
    name         = "energinet_system"
    min_interval = 60

    def fetch(self) -> list[RawMarketEvent]:
        r = requests.get(
            "https://api.energidataservice.dk/dataset/PowerSystemRightNow5Minutes",
            params={"limit": 1, "sort": "Minutes5UTC DESC"},
            timeout=15,
        )
        r.raise_for_status()
        records = r.json().get("records", [])
        if not records:
            return []
        rec = records[0]
        return [RawMarketEvent(
            source     = self.name,
            market     = "system_data",
            zone       = "DK",
            event_time = datetime.fromisoformat(rec["Minutes5UTC"]).replace(tzinfo=timezone.utc),
            payload    = {
                "central_power_mw":  rec.get("CentralPower"),
                "local_power_mw":    rec.get("LocalPower"),
                "wind_power_mw":     rec.get("WindPower"),
                "solar_power_mw":    rec.get("SolarPower"),
                "exchange_no_mw":    rec.get("ExchangeNO"),
                "exchange_se_mw":    rec.get("ExchangeSE"),
                "exchange_de_mw":    rec.get("ExchangeDE"),
                "imbalance_mw":      rec.get("ImbalanceMW"),
            },
        ).with_hash()]


# ── 3. Energinet CO2 Emission Intensity ───────────────────────────────────────
class EnerginetCO2(Fetcher):
    """g CO₂/kWh for DK1 and DK2, 5-min resolution."""
    name         = "energinet_co2"
    min_interval = 300

    def fetch(self) -> list[RawMarketEvent]:
        r = requests.get(
            "https://api.energidataservice.dk/dataset/CO2Emis",
            params={
                "limit":  24,
                "filter": json.dumps({"PriceArea": ["DK1", "DK2"]}),
                "sort":   "Minutes5UTC DESC",
            },
            timeout=15,
        )
        r.raise_for_status()
        events = []
        for rec in r.json().get("records", []):
            events.append(RawMarketEvent(
                source     = self.name,
                market     = "carbon_intensity",
                zone       = rec.get("PriceArea", "DK"),
                event_time = datetime.fromisoformat(rec["Minutes5UTC"]).replace(tzinfo=timezone.utc),
                payload    = {
                    "co2_g_per_kwh": rec.get("CO2Emission"),
                    "unit":          "g/kWh",
                },
            ).with_hash())
        return events


# ── 4. Energinet Wind Power Production ───────────────────────────────────────
class EnerginetWind(Fetcher):
    """Hourly onshore + offshore wind production for Denmark."""
    name         = "energinet_wind"
    min_interval = 300

    def fetch(self) -> list[RawMarketEvent]:
        r = requests.get(
            "https://api.energidataservice.dk/dataset/WindPowerProductionSummarized5Minutes",
            params={"limit": 48, "sort": "Minutes5UTC DESC"},
            timeout=15,
        )
        r.raise_for_status()
        events = []
        for rec in r.json().get("records", []):
            onshore  = float(rec.get("OnshoreWindPower")  or 0)
            offshore = float(rec.get("OffshoreWindPower") or 0)
            events.append(RawMarketEvent(
                source     = self.name,
                market     = "wind_production",
                zone       = "DK",
                event_time = datetime.fromisoformat(rec["HourUTC"]).replace(tzinfo=timezone.utc),
                payload    = {
                    "onshore_mw":  onshore,
                    "offshore_mw": offshore,
                    "total_mw":    round(onshore + offshore, 2),
                },
            ).with_hash())
        return events


# ── 5. Open Meteo — Weather Forecast (Denmark) ────────────────────────────────
class OpenMeteoWeather(Fetcher):
    """48-hour hourly forecast: wind (10m / 100m), solar radiation, temperature.
    No API key required. Rate limit: 10 000 req/day.
    """
    name         = "openmeteo"
    min_interval = 900  # 15 min is plenty for a 48-h forecast

    _SITES = [
        ("DK_WEST",  56.26,  9.50),   # Jutland centroid
        ("DK_EAST",  55.68, 12.57),   # Zealand centroid
    ]

    def fetch(self) -> list[RawMarketEvent]:
        events = []
        for zone, lat, lon in self._SITES:
            r = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude":      lat,
                    "longitude":     lon,
                    "hourly":        "temperature_2m,wind_speed_10m,wind_speed_100m,shortwave_radiation",
                    "forecast_days": 2,
                    "timezone":      "UTC",
                },
                timeout=20,
            )
            r.raise_for_status()
            h = r.json()["hourly"]
            for i, t in enumerate(h["time"]):
                events.append(RawMarketEvent(
                    source     = self.name,
                    market     = "weather",
                    zone       = zone,
                    event_time = datetime.fromisoformat(t).replace(tzinfo=timezone.utc),
                    payload    = {
                        "temperature_c":       h["temperature_2m"][i],
                        "wind_speed_10m_ms":   h["wind_speed_10m"][i],
                        "wind_speed_100m_ms":  h["wind_speed_100m"][i],
                        "solar_radiation_wm2": h["shortwave_radiation"][i],
                    },
                ).with_hash())
        return events


# ── 6. Nord Pool — Day-Ahead Hourly Prices ────────────────────────────────────
class NordPoolPublic(Fetcher):
    """Public data-portal endpoint — no auth required.
    Returns DK1, DK2 and system (SYS) day-ahead prices in EUR/MWh.
    """
    name         = "nordpool"
    min_interval = 600  # published once per day ~12:00 CET

    _URL     = "https://dataportal.nordpoolgroup.com/api/marketdata/page/10"
    _HEADERS = {
        "User-Agent": "Mozilla/5.0 (compatible; energy-intel/1.0)",
        "Accept":     "application/json",
        "Referer":    "https://www.nordpoolgroup.com/",
    }
    _AREAS   = {"DK1", "DK2", "SYS"}

    def fetch(self) -> list[RawMarketEvent]:
        r = requests.get(
            self._URL,
            params={"currency": "EUR"},
            headers=self._HEADERS,
            timeout=20,
        )
        r.raise_for_status()
        rows   = r.json().get("data", {}).get("Rows", [])
        events = []
        for row in rows:
            dt = self._parse_time(row.get("StartTime", ""))
            if dt is None:
                continue
            for col in row.get("Columns", []):
                area = col.get("Name", "")
                if area not in self._AREAS:
                    continue
                try:
                    price = float(
                        col["Value"]
                        .replace(",", ".")
                        .replace("\u00a0", "")
                        .strip()
                    )
                except (ValueError, KeyError, AttributeError):
                    continue
                events.append(RawMarketEvent(
                    source     = self.name,
                    market     = "power_day_ahead",
                    zone       = area,
                    event_time = dt,
                    payload    = {
                        "price_eur_mwh":  price,
                        "currency":       "EUR",
                        "delivery_start": dt.isoformat(),
                    },
                ).with_hash())
        return events

    @staticmethod
    def _parse_time(raw: str) -> datetime | None:
        if not raw:
            return None
        try:
            # .NET "/Date(ms)/" format
            if raw.startswith("/Date("):
                ms = int(raw[6 : raw.index(")")])
                return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
            return datetime.fromisoformat(raw).replace(tzinfo=timezone.utc)
        except Exception:
            return None


# ── 7. ENTSO-E Transparency Platform ─────────────────────────────────────────
class ENTSOEDayAhead(Fetcher):
    """Day-ahead prices (document type A44) via ENTSO-E REST/XML API.
    Free API key: https://transparency.entsoe.eu → My Account → Web API key
    Set env var: ENTSOE_API_KEY
    """
    name         = "entsoe"
    min_interval = 900

    _URL  = "https://web-api.tp.entsoe.eu/api"
    _NS   = "urn:iec62325.351:tc57wg16:451-3:publicationdocument:7:3"
    _ZONES = {
        "DK1": "10YDK-1--------W",
        "DK2": "10YDK-2--------M",
    }

    def __init__(self) -> None:
        super().__init__()
        self._enabled = bool(ENTSOE_API_KEY)
        if not self._enabled:
            print("[entsoe] ENTSOE_API_KEY not set — skipped", flush=True)

    def fetch(self) -> list[RawMarketEvent]:
        if not self._enabled:
            return []
        now    = datetime.now(timezone.utc)
        p_from = (now - timedelta(days=1)).strftime("%Y%m%d0000")
        p_to   = (now + timedelta(days=1)).strftime("%Y%m%d2300")
        events = []
        for zone, eic in self._ZONES.items():
            r = requests.get(
                self._URL,
                params={
                    "securityToken": ENTSOE_API_KEY,
                    "documentType":  "A44",
                    "in_Domain":     eic,
                    "out_Domain":    eic,
                    "periodStart":   p_from,
                    "periodEnd":     p_to,
                },
                timeout=30,
            )
            if r.status_code == 401:
                print("[entsoe] invalid API key — disabling", flush=True)
                self._enabled = False
                return []
            r.raise_for_status()
            ns   = {"ns": self._NS}
            root = ET.fromstring(r.text)
            for period in root.findall(".//ns:Period", ns):
                start_el = period.find("ns:timeInterval/ns:start", ns)
                if start_el is None:
                    continue
                start_dt = datetime.fromisoformat(start_el.text.replace("Z", "+00:00"))
                for pt in period.findall("ns:Point", ns):
                    pos_el   = pt.find("ns:position", ns)
                    price_el = pt.find("ns:price.amount", ns)
                    if pos_el is None or price_el is None:
                        continue
                    dt = start_dt + timedelta(hours=int(pos_el.text) - 1)
                    events.append(RawMarketEvent(
                        source     = self.name,
                        market     = "power_day_ahead",
                        zone       = zone,
                        event_time = dt,
                        payload    = {
                            "price_eur_mwh":  float(price_el.text),
                            "currency":       "EUR",
                            "delivery_start": dt.isoformat(),
                        },
                    ).with_hash())
        return events


# ── 8. Electricity Maps — Carbon Intensity ─────────────────────────────────────
class ElectricityMapsCarbon(Fetcher):
    """Real-time carbon intensity (g CO₂eq/kWh) for DK-DK1 and DK-DK2.
    Free tier: https://api.electricitymap.org/free-tier
    Set env var: ELECTRICITY_MAPS_API_KEY
    """
    name         = "electricity_maps"
    min_interval = 300

    _URL   = "https://api.electricitymap.org/v3/carbon-intensity/latest"
    _ZONES = {"DK-DK1": "DK1", "DK-DK2": "DK2"}

    def __init__(self) -> None:
        super().__init__()
        self._enabled = bool(ELECTRICITY_MAPS_KEY)
        if not self._enabled:
            print("[electricity_maps] ELECTRICITY_MAPS_API_KEY not set — skipped", flush=True)

    def fetch(self) -> list[RawMarketEvent]:
        if not self._enabled:
            return []
        events = []
        for api_zone, label in self._ZONES.items():
            r = requests.get(
                self._URL,
                headers={"auth-token": ELECTRICITY_MAPS_KEY},
                params={"zone": api_zone},
                timeout=15,
            )
            if r.status_code == 401:
                self._enabled = False
                print("[electricity_maps] invalid key — disabling", flush=True)
                return []
            r.raise_for_status()
            data = r.json()
            events.append(RawMarketEvent(
                source     = self.name,
                market     = "carbon_intensity",
                zone       = label,
                event_time = datetime.fromisoformat(
                    data.get("datetime", datetime.now(timezone.utc).isoformat())
                ).replace(tzinfo=timezone.utc),
                payload    = {
                    "carbon_intensity_gco2eq_kwh": data.get("carbonIntensity"),
                    "fossil_fuel_pct":             data.get("fossilFuelPercentage"),
                    "zone":                        api_zone,
                },
            ).with_hash())
        return events


# ── 9. EIA — Henry Hub Natural Gas Spot ──────────────────────────────────────
class EIAGasPrice(Fetcher):
    """US Henry Hub natural gas spot price (daily).
    Free API key: https://www.eia.gov/opendata/
    Set env var: EIA_API_KEY
    Used as a global gas reference alongside TTF/NBP.
    """
    name         = "eia"
    min_interval = 3600

    def __init__(self) -> None:
        super().__init__()
        self._enabled = bool(EIA_API_KEY)
        if not self._enabled:
            print("[eia] EIA_API_KEY not set — skipped", flush=True)

    def fetch(self) -> list[RawMarketEvent]:
        if not self._enabled:
            return []
        r = requests.get(
            "https://api.eia.gov/v2/natural-gas/pri/sum/data/",
            params={
                "api_key":          EIA_API_KEY,
                "frequency":        "monthly",
                "data[0]":          "value",
                "facets[duoarea][]":"NUS",
                "facets[product][]":"EPG0",
                "sort[0][column]":  "period",
                "sort[0][direction]": "desc",
                "length":           3,
            },
            timeout=20,
        )
        r.raise_for_status()
        records = r.json().get("response", {}).get("data", [])
        if not records:
            return []
        rec = records[0]
        return [RawMarketEvent(
            source     = self.name,
            market     = "gas",
            zone       = "US_HH",
            event_time = datetime.now(timezone.utc),
            payload    = {
                "price_usd_mcf": rec.get("value"),
                "period":        rec.get("period"),
                "units":         rec.get("units"),
                "product":       "Henry Hub natural gas (wellhead ref)",
            },
        ).with_hash()]


# ── 10. Yahoo Finance — Energy Futures ────────────────────────────────────────
class YahooFinanceFutures(Fetcher):
    """Gas and oil front-month futures via yfinance (no API key needed).
    NG=F  — NYMEX Henry Hub natural gas (USD/MMBtu)
    BZ=F  — ICE Brent crude (USD/bbl) — proxy for global energy cost
    """
    name         = "yahoo_futures"
    min_interval = 300

    _TICKERS = {
        "NG=F": ("gas", "HH_NYMEX", "USD/MMBtu"),
        "BZ=F": ("oil", "BRENT",    "USD/bbl"),
    }

    def fetch(self) -> list[RawMarketEvent]:
        events = []
        for symbol, (market, zone, unit) in self._TICKERS.items():
            try:
                ticker = yf.Ticker(symbol)
                price  = getattr(ticker.fast_info, "last_price", None)
                if price is None:
                    hist = ticker.history(period="1d", interval="1h")
                    if hist.empty:
                        continue
                    price = float(hist["Close"].iloc[-1])
                events.append(RawMarketEvent(
                    source     = self.name,
                    market     = market,
                    zone       = zone,
                    event_time = datetime.now(timezone.utc),
                    payload    = {
                        "price":    round(float(price), 4),
                        "currency": "USD",
                        "unit":     unit,
                        "symbol":   symbol,
                    },
                ).with_hash())
            except Exception as exc:
                print(f"[yahoo] {symbol}: {exc}", flush=True)
        return events


# ── Kafka helpers ─────────────────────────────────────────────────────────────
def handle_shutdown(signum: int, _frame: object) -> None:
    global _shutdown
    _shutdown = True


def wait_for_kafka() -> KafkaProducer:
    while not _shutdown:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
                retries=10,
                linger_ms=50,
            )
        except Exception as exc:
            print(f"Kafka not ready: {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("Shutdown before Kafka became available")


# ── Main loop ─────────────────────────────────────────────────────────────────
def main() -> None:
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT,  handle_shutdown)
    start_http_server(METRICS_PORT)

    producer = wait_for_kafka()

    fetchers: list[Fetcher] = [
        EnerginetElspot(),       # 1 — DK1/DK2 spot, no key
        EnerginetSystemNow(),    # 2 — live grid, no key
        EnerginetCO2(),          # 3 — CO₂ intensity, no key
        EnerginetWind(),         # 4 — wind production, no key
        OpenMeteoWeather(),      # 5 — weather forecast, no key
        NordPoolPublic(),        # 6 — day-ahead prices, no key
        ENTSOEDayAhead(),        # 7 — ENTSOE_API_KEY (optional)
        ElectricityMapsCarbon(), # 8 — ELECTRICITY_MAPS_API_KEY (optional)
        EIAGasPrice(),           # 9 — EIA_API_KEY (optional)
        YahooFinanceFutures(),   # 10 — no key
    ]

    active   = sum(1 for f in fetchers if getattr(f, "_enabled", True))
    print(
        f"Scraper started — {active}/{len(fetchers)} sources active. "
        f"Topic: {RAW_TOPIC} · Loop interval: {LOOP_INTERVAL}s",
        flush=True,
    )

    while not _shutdown:
        for fetcher in fetchers:
            events = fetcher.fetch_safe()
            for event in events:
                producer.send(
                    RAW_TOPIC,
                    key=event.event_hash,
                    value=event.model_dump(mode="json"),
                )
                EVENTS_PUBLISHED.labels(
                    source=event.source, market=event.market
                ).inc()
            if events:
                LAST_SUCCESS_TS.set(time.time())

        producer.flush(timeout=10)
        time.sleep(LOOP_INTERVAL)

    producer.close()


if __name__ == "__main__":
    main()