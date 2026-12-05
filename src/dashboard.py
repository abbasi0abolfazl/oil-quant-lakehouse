"""
Oil Quant Lakehouse & Search Dashboard (Streamlit + Plotly).
Reads curated Parquet signals from Floci S3 and events/news from Elasticsearch.
"""

from __future__ import annotations

import io
from typing import Any

from elasticsearch import Elasticsearch
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import polars as pl
import streamlit as st

from src.ingest_news import ES_URL, INDEX_NAME
from src.ingest_prices import get_aws_client
from src.quant_engine import CURATED_BUCKET, CURATED_KEY, SPREAD_KEY

st.set_page_config(page_title="Oil Quant Lakehouse", layout="wide")


@st.cache_data(ttl=60)
def load_parquet_from_s3(bucket: str, key: str) -> pl.DataFrame | None:
    """Fetch a Parquet file from Floci S3 and return a Polars DataFrame."""
    try:
        s3 = get_aws_client("s3")
        obj = s3.get_object(Bucket=bucket, Key=key)
        return pl.read_parquet(io.BytesIO(obj["Body"].read()))
    except Exception:
        return None


@st.cache_data(ttl=60)
def load_es_events(
    query_text: str = "",
    event_type: str = "all",
    sentiment_label: str = "all",
    size: int = 100,
) -> list[dict[str, Any]]:
    """Query Elasticsearch oil_events index with optional filters."""
    try:
        es = Elasticsearch(ES_URL)
        if not es.indices.exists(index=INDEX_NAME):
            return []

        must_clauses: list[dict[str, Any]] = []
        if query_text.strip():
            must_clauses.append(
                {
                    "multi_match": {
                        "query": query_text.strip(),
                        "fields": ["title^2", "summary"],
                    }
                }
            )
        if event_type != "all":
            must_clauses.append({"term": {"event_type": event_type}})
        if sentiment_label != "all":
            must_clauses.append({"term": {"sentiment_label": sentiment_label}})

        body: dict[str, Any] = {
            "size": size,
            "sort": [{"published_at": {"order": "desc"}}],
            "query": {"bool": {"must": must_clauses}} if must_clauses else {"match_all": {}},
        }
        resp = es.search(index=INDEX_NAME, body=body)
        return [hit["_source"] for hit in resp["hits"]["hits"]]
    except Exception:
        return []


def render_price_and_regimes(signals_df: pl.DataFrame) -> None:
    """Render price chart with volatility regime coloring and 20d volatility."""
    symbols = sorted(signals_df["symbol"].unique().to_list())
    selected_symbol = st.selectbox("Select Symbol", symbols, index=0)

    sym_df = signals_df.filter(pl.col("symbol") == selected_symbol).sort("date")
    pdf = sym_df.to_pandas()

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.08,
        row_heights=[0.7, 0.3],
        subplot_titles=(f"{selected_symbol} Close Price & Volatility Regimes", "20d Annualized Volatility"),
    )

    fig.add_trace(
        go.Scatter(x=pdf["date"], y=pdf["close"], name="Close", line=dict(color="#1f77b4", width=1.8)),
        row=1,
        col=1,
    )

    regime_colors = {
        "low_vol_calm": "#2ca02c",
        "normal": "#ff7f0e",
        "high_vol_shock": "#d62728",
    }
    for regime, color in regime_colors.items():
        sub = pdf[pdf["regime"] == regime]
        if not sub.empty:
            fig.add_trace(
                go.Scatter(
                    x=sub["date"],
                    y=sub["close"],
                    mode="markers",
                    name=regime,
                    marker=dict(color=color, size=4, opacity=0.7),
                ),
                row=1,
                col=1,
            )

    fig.add_trace(
        go.Scatter(x=pdf["date"], y=pdf["vol_20d"], name="Vol 20d", line=dict(color="#9467bd", width=1.4)),
        row=2,
        col=1,
    )

    fig.update_layout(height=550, margin=dict(l=20, r=20, t=40, b=20), legend=dict(orientation="h"))
    st.plotly_chart(fig, use_container_width=True)


def render_spread_panel(spread_df: pl.DataFrame) -> None:
    """Render Brent-WTI spread and rolling Z-score."""
    pdf = spread_df.sort("date").to_pandas()
    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.08,
        subplot_titles=("Brent - WTI Spread ($/bbl)", "Spread 20d Z-Score"),
    )
    fig.add_trace(
        go.Scatter(x=pdf["date"], y=pdf["spread"], name="Spread", line=dict(color="#17becf")),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(x=pdf["date"], y=pdf["spread_ma"], name="20d MA", line=dict(color="#ff7f0e", dash="dash")),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(x=pdf["date"], y=pdf["spread_zscore"], name="Z-Score", line=dict(color="#d62728")),
        row=2,
        col=1,
    )
    fig.add_hline(y=2.0, line_dash="dot", line_color="gray", row=2, col=1)
    fig.add_hline(y=-2.0, line_dash="dot", line_color="gray", row=2, col=1)
    fig.update_layout(height=480, margin=dict(l=20, r=20, t=40, b=20), legend=dict(orientation="h"))
    st.plotly_chart(fig, use_container_width=True)


def main() -> None:
    st.title("Oil Quant Lakehouse & Search")
    st.caption("WTI & Brent Volatility Regimes, Spread Analytics, and Market News")

    tab_prices, tab_spread, tab_events = st.tabs(["Price & Regimes", "Brent-WTI Spread", "News & Regime Alerts"])

    with tab_prices:
        signals_df = load_parquet_from_s3(CURATED_BUCKET, CURATED_KEY)
        if signals_df is None or signals_df.is_empty():
            st.warning(
                f"No curated signals found at `s3://{CURATED_BUCKET}/{CURATED_KEY}`. "
                "Ensure Floci is running and run `uv run python -m src.quant_engine`."
            )
        else:
            render_price_and_regimes(signals_df)

    with tab_spread:
        spread_df = load_parquet_from_s3(CURATED_BUCKET, SPREAD_KEY)
        if spread_df is None or spread_df.is_empty():
            st.warning(
                f"No spread data found at `s3://{CURATED_BUCKET}/{SPREAD_KEY}`. "
                "Run `uv run python -m src.quant_engine` with both WTI and BRENT data."
            )
        else:
            render_spread_panel(spread_df)

    with tab_events:
        col1, col2, col3 = st.columns([2, 1, 1])
        with col1:
            q = st.text_input("Search title or summary", "")
        with col2:
            ev_type = st.selectbox("Event Type", ["all", "news", "regime_change"])
        with col3:
            sent = st.selectbox("Sentiment", ["all", "positive", "neutral", "negative"])

        events = load_es_events(query_text=q, event_type=ev_type, sentiment_label=sent)
        if not events:
            st.info("No events found (or Elasticsearch is not running on localhost:9200).")
        else:
            st.dataframe(
                [
                    {
                        "published_at": e.get("published_at", "")[:19],
                        "event_type": e.get("event_type"),
                        "sentiment": e.get("sentiment_label", "-"),
                        "score": e.get("sentiment_score", "-"),
                        "title": e.get("title"),
                        "source": e.get("source"),
                    }
                    for e in events
                ],
                use_container_width=True,
            )


if __name__ == "__main__":
    main()
