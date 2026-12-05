"""
Quant Engine:
1. Consume ingestion event from Floci SQS (or fallback to latest S3 key).
2. Read raw Parquet from Floci S3 and compute log returns & 20d annualized volatility via DuckDB SQL.
3. Decompose price cycles (Trend / Seasonal / Residual) via STL (period=252).
4. Classify Market Volatility Regimes (low_vol_calm / normal / high_vol_shock).
5. Save curated analytics Parquet to s3://oil-curated-data and publish regime-change events to Elasticsearch.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import io
import json
import os
from typing import Any, Final

import duckdb
from elasticsearch import Elasticsearch
import polars as pl
from statsmodels.tsa.seasonal import STL

from src.ingest_news import ES_URL, INDEX_NAME, ensure_index
from src.ingest_prices import S3_BUCKET, S3_KEY, SQS_QUEUE_NAME, get_aws_client

CURATED_BUCKET: Final[str] = os.getenv("OIL_CURATED_BUCKET", "oil-curated-data")
CURATED_KEY: Final[str] = "analytics/oil_quant_signals.parquet"
SPREAD_KEY: Final[str] = "analytics/oil_spread_signals.parquet"


def consume_ingestion_event() -> tuple[str, str, bool]:
    """Read one event from SQS and delete it; fallback to default S3 path if empty."""
    sqs = get_aws_client("sqs")
    queue_url = sqs.get_queue_url(QueueName=SQS_QUEUE_NAME)["QueueUrl"]
    resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=1)
    messages = resp.get("Messages", [])
    if not messages:
        return S3_BUCKET, S3_KEY, False

    msg = messages[0]
    body = json.loads(msg["Body"])
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
    return body.get("bucket", S3_BUCKET), body.get("key", S3_KEY), True


def load_raw_prices(bucket: str, key: str) -> pl.DataFrame:
    """Download Parquet from Floci S3 into a Polars DataFrame."""
    s3 = get_aws_client("s3")
    obj = s3.get_object(Bucket=bucket, Key=key)
    buf = io.BytesIO(obj["Body"].read())
    return pl.read_parquet(buf)


def compute_sql_features(raw_df: pl.DataFrame) -> pl.DataFrame:
    """Use DuckDB SQL window functions to compute log returns and 20-day annualized volatility."""
    con = duckdb.connect(database=":memory:")
    con.register("raw_prices", raw_df)
    query = """
        WITH lagged AS (
            SELECT
                date,
                symbol,
                close,
                LAG(close) OVER (PARTITION BY symbol ORDER BY date) AS prev_close
            FROM raw_prices
        ),
        returns AS (
            SELECT
                date,
                symbol,
                close,
                CASE
                    WHEN close > 0 AND prev_close > 0 THEN LN(close / prev_close)
                    ELSE NULL
                END AS log_return
            FROM lagged
        )
        SELECT
            date,
            symbol,
            close,
            log_return,
            STDDEV_SAMP(log_return) OVER (
                PARTITION BY symbol
                ORDER BY date
                ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
            ) * SQRT(252.0) AS vol_20d
        FROM returns
        ORDER BY symbol, date
    """
    return pl.from_arrow(con.sql(query).to_arrow_table())


def analyze_symbol(sym_df: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Run STL cycle decomposition and volatility regime classification for one symbol."""
    close_vals = sym_df["close"].to_numpy()
    stl_res = STL(close_vals, period=252, robust=True).fit()

    enriched = sym_df.with_columns(
        pl.Series("trend", stl_res.trend),
        pl.Series("seasonal", stl_res.seasonal),
        pl.Series("resid", stl_res.resid),
    )

    valid_vols = enriched.filter(pl.col("vol_20d").is_not_null())["vol_20d"]
    p33 = float(valid_vols.quantile(0.33))
    p75 = float(valid_vols.quantile(0.75))

    enriched = enriched.with_columns(
        pl.when(pl.col("vol_20d").is_null())
        .then(pl.lit("unknown"))
        .when(pl.col("vol_20d") <= p33)
        .then(pl.lit("low_vol_calm"))
        .when(pl.col("vol_20d") <= p75)
        .then(pl.lit("normal"))
        .otherwise(pl.lit("high_vol_shock"))
        .alias("regime")
    ).with_columns(
        pl.col("regime").shift(1).alias("prev_regime")
    )

    # Monthly average seasonal component to summarize annual oil cycle
    monthly_seasonal = (
        enriched.with_columns(pl.col("date").dt.month().alias("month"))
        .group_by("month")
        .agg(pl.col("seasonal").mean().alias("avg_seasonal"))
        .sort("month")
    )
    peak_month = int(monthly_seasonal.sort("avg_seasonal", descending=True)["month"][0])
    trough_month = int(monthly_seasonal.sort("avg_seasonal", descending=False)["month"][0])

    latest = enriched.tail(1).to_dicts()[0]
    summary = {
        "p33_vol": round(p33, 4),
        "p75_vol": round(p75, 4),
        "peak_seasonal_month": peak_month,
        "trough_seasonal_month": trough_month,
        "latest_date": str(latest["date"]),
        "latest_close": round(float(latest["close"]), 2),
        "latest_vol_20d": round(float(latest["vol_20d"]), 4) if latest["vol_20d"] is not None else None,
        "latest_regime": latest["regime"],
    }
    return enriched, summary


def compute_brent_wti_spread(raw_df: pl.DataFrame, window: int = 20) -> pl.DataFrame:
    """Compute daily Brent-WTI spread, rolling mean, and Z-score via DuckDB SQL."""
    symbols = set(raw_df["symbol"].unique().to_list())
    if not {"BRENT", "WTI"}.issubset(symbols):
        return pl.DataFrame(
            schema={
                "date": pl.Date,
                "brent_close": pl.Float64,
                "wti_close": pl.Float64,
                "spread": pl.Float64,
                "spread_ma": pl.Float64,
                "spread_zscore": pl.Float64,
            }
        )

    con = duckdb.connect(database=":memory:")
    con.register("raw_prices", raw_df)
    preceding = window - 1
    query = f"""
        WITH brent AS (
            SELECT date, close AS brent_close FROM raw_prices WHERE symbol = 'BRENT'
        ),
        wti AS (
            SELECT date, close AS wti_close FROM raw_prices WHERE symbol = 'WTI'
        ),
        joined AS (
            SELECT
                b.date,
                b.brent_close,
                w.wti_close,
                (b.brent_close - w.wti_close) AS spread
            FROM brent b
            INNER JOIN wti w ON b.date = w.date
        ),
        stats AS (
            SELECT
                date,
                brent_close,
                wti_close,
                spread,
                AVG(spread) OVER (
                    ORDER BY date
                    ROWS BETWEEN {preceding} PRECEDING AND CURRENT ROW
                ) AS spread_ma,
                STDDEV_SAMP(spread) OVER (
                    ORDER BY date
                    ROWS BETWEEN {preceding} PRECEDING AND CURRENT ROW
                ) AS spread_std
            FROM joined
        )
        SELECT
            date,
            brent_close,
            wti_close,
            spread,
            spread_ma,
            CASE
                WHEN spread_std IS NOT NULL AND spread_std > 0
                THEN (spread - spread_ma) / spread_std
                ELSE NULL
            END AS spread_zscore
        FROM stats
        ORDER BY date
    """
    return pl.from_arrow(con.sql(query).to_arrow_table())


def save_curated_parquet(df: pl.DataFrame, key: str = CURATED_KEY) -> int:
    """Write curated quant signals Parquet to Floci S3."""
    buf = io.BytesIO()
    df.write_parquet(buf)
    size_bytes = buf.getbuffer().nbytes
    buf.seek(0)
    s3 = get_aws_client("s3")
    s3.put_object(
        Bucket=CURATED_BUCKET,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    return size_bytes


def publish_regime_events(df: pl.DataFrame, max_per_symbol: int = 10) -> int:
    """Index recent regime transitions into Elasticsearch oil_events."""
    es = Elasticsearch(ES_URL)
    ensure_index(es, INDEX_NAME)

    transitions = df.filter(
        (pl.col("regime") != "unknown")
        & (pl.col("prev_regime").is_not_null())
        & (pl.col("prev_regime") != "unknown")
        & (pl.col("regime") != pl.col("prev_regime"))
    )

    now_iso = datetime.now(timezone.utc).isoformat()
    indexed = 0

    for symbol in sorted(transitions["symbol"].unique().to_list()):
        recent = transitions.filter(pl.col("symbol") == symbol).tail(max_per_symbol)
        for row in recent.to_dicts():
            dt_str = row["date"].isoformat()
            doc_key = f"regime:{symbol}:{dt_str}:{row['regime']}"
            doc_id = hashlib.sha256(doc_key.encode("utf-8")).hexdigest()[:16]
            vol_pct = round(float(row["vol_20d"]) * 100.0, 2)
            doc = {
                "published_at": f"{dt_str}T00:00:00+00:00",
                "ingested_at": now_iso,
                "title": f"[{symbol}] Regime shift: {row['prev_regime']} -> {row['regime']}",
                "summary": (
                    f"{symbol} transitioned from {row['prev_regime']} to {row['regime']} "
                    f"on {dt_str} at close=${row['close']:.2f} (20d annualized vol={vol_pct}%)."
                ),
                "source": "quant_engine",
                "event_type": "regime_change",
                "url": f"s3://{CURATED_BUCKET}/{CURATED_KEY}#{symbol}-{dt_str}",
            }
            es.index(index=INDEX_NAME, id=doc_id, document=doc)
            indexed += 1

    es.indices.refresh(index=INDEX_NAME)
    return indexed


def run() -> None:
    bucket, key, from_sqs = consume_ingestion_event()
    raw_df = load_raw_prices(bucket, key)
    feat_df = compute_sql_features(raw_df)

    enriched_frames: list[pl.DataFrame] = []
    summaries: dict[str, dict[str, Any]] = {}

    for symbol in sorted(feat_df["symbol"].unique().to_list()):
        sym_df = feat_df.filter(pl.col("symbol") == symbol)
        enriched, summary = analyze_symbol(sym_df)
        enriched_frames.append(enriched)
        summaries[symbol] = summary

    curated_df = pl.concat(enriched_frames, how="vertical").drop("prev_regime")
    full_for_events = pl.concat(enriched_frames, how="vertical")

    parquet_bytes = save_curated_parquet(curated_df, key=CURATED_KEY)
    spread_df = compute_brent_wti_spread(raw_df)
    spread_bytes = save_curated_parquet(spread_df, key=SPREAD_KEY) if not spread_df.is_empty() else 0
    events_indexed = publish_regime_events(full_for_events)

    print(f"[quant] sqs_consumed={from_sqs} source=s3://{bucket}/{key} rows={curated_df.height}")
    for sym, info in summaries.items():
        print(f"[quant:{sym}] {json.dumps(info)}")
    print(
        f"[quant] curated=s3://{CURATED_BUCKET}/{CURATED_KEY} ({parquet_bytes} bytes) "
        f"spread=s3://{CURATED_BUCKET}/{SPREAD_KEY} ({spread_bytes} bytes) "
        f"regime_events_indexed={events_indexed}"
    )


if __name__ == "__main__":
    run()
