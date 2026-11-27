"""
Ingest daily WTI & Brent prices (5y) via yfinance, normalize with Polars,
and keep the result in an in-memory Parquet buffer.

Stage 1: Extract   -> yfinance.download
Stage 2: Transform -> Polars (clean column names, drop nulls)
Stage 3: Buffer    -> io.BytesIO + df.write_parquet(buf)
(Stage 4 - Load     -> S3 upload, implemented in the next step)
"""

from __future__ import annotations

from datetime import datetime, timezone
import io
import json
import os
from typing import Any, Final

import boto3
from botocore.config import Config
import polars as pl
import yfinance as yf

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
TICKERS: Final[tuple[str, ...]] = ("CL=F", "BZ=F")   # WTI, Brent
SYMBOL_NAMES: Final[dict[str, str]] = {"CL=F": "WTI", "BZ=F": "BRENT"}
PERIOD: Final[str] = os.getenv("OIL_INGEST_PERIOD", "max")
INTERVAL: Final[str] = "1d"

S3_BUCKET: Final[str] = os.getenv("OIL_RAW_BUCKET", "oil-raw-data")
S3_KEY: Final[str] = "prices/oil_prices_daily.parquet"
SQS_QUEUE_NAME: Final[str] = os.getenv("OIL_INGESTION_QUEUE", "oil-ingestion-events")

OUTPUT_COLUMNS: Final[list[str]] = [
    "date", "symbol", "open", "high", "low", "close", "volume", "ingested_at",
]


# ---------------------------------------------------------------------------
# Stage 1 — Extract
# ---------------------------------------------------------------------------
def extract_prices() -> pl.DataFrame:
    """Download 5y daily OHLCV for WTI & Brent from Yahoo Finance."""
    raw = yf.download(
        tickers=list(TICKERS),
        period=PERIOD,
        interval=INTERVAL,
        group_by="ticker",
        auto_adjust=False,
        progress=False,
        threads=True,
    )
    if raw is None or raw.empty:
        raise RuntimeError("yfinance returned no data")

    # yfinance returns a MultiIndex (ticker, field) when >1 ticker.
    # Flatten to long format manually: one frame per ticker, then concat.
    frames: list[pl.DataFrame] = []
    for ticker in TICKERS:
        if ticker not in raw.columns.get_level_values(0):
            continue
        sub = raw[ticker].reset_index()  # 'Date' becomes a column
        sub.columns = [str(c).lower() for c in sub.columns]
        sub["symbol"] = SYMBOL_NAMES.get(ticker, ticker)
        frames.append(pl.from_pandas(sub, include_index=False))

    if not frames:
        raise RuntimeError("No frames extracted for configured tickers")

    return pl.concat(frames, how="vertical_relaxed")


# ---------------------------------------------------------------------------
# Stage 2 — Transform
# ---------------------------------------------------------------------------
def transform(df: pl.DataFrame) -> pl.DataFrame:
    """Normalize columns, cast types, drop empty rows, and stamp ingested_at."""
    ingested_at = datetime.now(timezone.utc)

    # Keep only the canonical schema; add missing columns as null
    for col in OUTPUT_COLUMNS:
        if col not in df.columns:
            df = df.with_columns(pl.lit(None).alias(col))

    df = df.select(OUTPUT_COLUMNS)

    date_expr = (
        pl.col("date").str.to_date()
        if df.schema.get("date") == pl.Utf8
        else pl.col("date").cast(pl.Date)
    )

    # Cast & normalize (fill_nan prevents float NaN -> Int64 cast errors)
    df = df.with_columns(
        date_expr.alias("date"),
        pl.col("symbol").cast(pl.Utf8).str.to_uppercase(),
        pl.col("open").cast(pl.Float64).fill_nan(None),
        pl.col("high").cast(pl.Float64).fill_nan(None),
        pl.col("low").cast(pl.Float64).fill_nan(None),
        pl.col("close").cast(pl.Float64).fill_nan(None),
        pl.col("volume").cast(pl.Float64).fill_nan(None).cast(pl.Int64),
        pl.lit(ingested_at).cast(pl.Datetime("us", time_zone="UTC")).alias("ingested_at"),
    )

    # Drop rows missing any required price field
    df = df.drop_nulls(subset=["date", "symbol", "open", "high", "low", "close"])

    # Sort for deterministic output
    df = df.sort(["symbol", "date"])

    return df


# ---------------------------------------------------------------------------
# Stage 3 — In-memory Parquet buffer
# ---------------------------------------------------------------------------
def to_parquet_buffer(df: pl.DataFrame) -> io.BytesIO:
    """Serialize the DataFrame to an in-memory Parquet buffer (no disk I/O)."""
    buf = io.BytesIO()
    df.write_parquet(buf)
    buf.seek(0)  # rewind so callers can read/upload from position 0
    return buf


# ---------------------------------------------------------------------------
# Stage 4 — Load to S3 & emit SQS event (Floci / AWS)
# ---------------------------------------------------------------------------
def get_aws_client(service: str) -> Any:
    """Create a boto3 client configured for Floci (or real AWS if env is set)."""
    kwargs: dict[str, Any] = {
        "endpoint_url": os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
        "region_name": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", "test"),
        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
    }
    if service == "s3":
        kwargs["config"] = Config(s3={"addressing_style": "path"})
    return boto3.client(service, **kwargs)


def load_to_s3(buf: io.BytesIO, bucket: str, key: str) -> None:
    """Upload an in-memory Parquet buffer to S3."""
    s3 = get_aws_client("s3")
    buf.seek(0)
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )


def emit_ingestion_event(queue_name: str, payload: dict[str, Any]) -> str:
    """Publish a JSON ingestion event to SQS and return the MessageId."""
    sqs = get_aws_client("sqs")
    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    resp = sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(payload))
    return str(resp["MessageId"])


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def run() -> None:
    raw_df = extract_prices()
    clean_df = transform(raw_df)
    buf = to_parquet_buffer(clean_df)

    load_to_s3(buf, S3_BUCKET, S3_KEY)

    event_payload: dict[str, Any] = {
        "event": "prices_ingested",
        "bucket": S3_BUCKET,
        "key": S3_KEY,
        "rows": clean_df.height,
        "symbols": sorted(clean_df["symbol"].unique().to_list()),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    msg_id = emit_ingestion_event(SQS_QUEUE_NAME, event_payload)

    print(
        f"[ingest] rows={clean_df.height} "
        f"symbols={event_payload['symbols']} "
        f"parquet_bytes={buf.getbuffer().nbytes} "
        f"s3=s3://{S3_BUCKET}/{S3_KEY} "
        f"sqs_msg_id={msg_id}"
    )


if __name__ == "__main__":
    run()
