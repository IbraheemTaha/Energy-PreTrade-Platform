import os
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import requests
import streamlit as st


API_URL = os.getenv("API_URL", "http://api:8000").rstrip("/")

st.set_page_config(
    page_title="Energy Pre-Trade Intelligence",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)


def get_json(path: str, params: dict | None = None) -> dict:
    response = requests.get(f"{API_URL}{path}", params=params, timeout=10)
    response.raise_for_status()
    return response.json()


st.title("⚡ Energy Pre-Trade Intelligence")
st.caption("Local scraping, validation, time-series storage, signal generation, API serving, and monitoring.")

with st.sidebar:
    st.header("Controls")
    zone = st.selectbox("Zone", ["DK1", "DK2", "TTF", "NBP", "EU"], index=0)
    hours = st.slider("History window", min_value=1, max_value=168, value=24)
    st.markdown("### Links")
    st.markdown("[FastAPI docs](http://localhost:8000/docs)")
    st.markdown("[Prometheus](http://localhost:9090)")
    st.markdown("[Grafana](http://localhost:3000)")

try:
    health = get_json("/health")
    status = health.get("status", "unknown")
except Exception as exc:
    st.error(f"API is not reachable: {exc}")
    st.stop()

col1, col2, col3, col4 = st.columns(4)
col1.metric("API status", status)
col2.metric("Database", "OK" if health.get("database") else "Issue")
col3.metric("Vector store", "OK" if health.get("qdrant") else "Issue")
col4.metric("Updated", datetime.now(timezone.utc).strftime("%H:%M UTC"))

st.divider()

left, right = st.columns([2, 1])

with left:
    st.subheader(f"Price history: {zone}")
    try:
        history = get_json("/prices/history", {"zone": zone, "hours": hours})["items"]
        if history:
            df = pd.DataFrame(history)
            df["delivery_start"] = pd.to_datetime(df["delivery_start"])
            fig = px.line(
                df,
                x="delivery_start",
                y="price_eur_mwh",
                color="source",
                markers=True,
                labels={"delivery_start": "Delivery time", "price_eur_mwh": "EUR/MWh"},
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No price history yet. Wait for the scraper and processor to ingest events.")
    except Exception as exc:
        st.warning(f"Could not load price history: {exc}")

with right:
    st.subheader("Latest signals")
    try:
        signals = get_json("/signals/latest", {"limit": 20})["items"]
        if signals:
            for item in signals[:10]:
                severity = item.get("severity", "unknown").upper()
                st.markdown(f"**{severity} · {item['zone']} · {item['signal_type']}**")
                st.write(item["message"])
                st.caption(item["signal_time"])
                st.divider()
        else:
            st.info("No signals yet. Signals appear after enough price data is available.")
    except Exception as exc:
        st.warning(f"Could not load signals: {exc}")

st.subheader("Latest prices")
try:
    latest = get_json("/prices/latest", {"limit": 100})["items"]
    if latest:
        latest_df = pd.DataFrame(latest)
        st.dataframe(latest_df, use_container_width=True, hide_index=True)
    else:
        st.info("No latest prices yet.")
except Exception as exc:
    st.warning(f"Could not load latest prices: {exc}")

st.subheader("Raw ingestion feed")
try:
    raw = get_json("/raw/latest", {"limit": 25})["items"]
    if raw:
        raw_df = pd.DataFrame(raw)
        st.dataframe(raw_df[["source", "market", "zone", "payload_type", "event_time", "ingested_at"]], use_container_width=True, hide_index=True)
    else:
        st.info("No raw events yet.")
except Exception as exc:
    st.warning(f"Could not load raw events: {exc}")

st.subheader("News and regulatory semantic search")
query = st.text_input("Search demo news/regulatory payloads", value="wind forecast")
if query:
    try:
        results = get_json("/news/search", {"q": query, "limit": 5})["items"]
        for result in results:
            payload = result.get("payload", {})
            st.markdown(f"**Score:** {result.get('score', 0):.3f} · **Source:** {payload.get('source')} · **Zone:** {payload.get('zone')}")
            st.write(payload.get("text", "")[:600])
    except Exception as exc:
        st.info(f"Vector search is not ready yet: {exc}")
