from __future__ import annotations

from datetime import date, timedelta
import math
import urllib.request

import polars as pl
import pytest

from src.ingest_news import make_doc_id, score_sentiment
from src.ingest_prices import OUTPUT_COLUMNS, to_parquet_buffer, transform
from src.quant_engine import (
    analyze_symbol,
    compute_brent_wti_spread,
    compute_sql_features,
    get_aws_client,
)


def _floci_is_up() -> bool:
    try:
        with urllib.request.urlopen("http://localhost:4566/_floci/health", timeout=1):
            return True
    except Exception:
        # Fallback: check S3 endpoint root
        try:
            get_aws_client("s3").list_buckets()
            return True
        except Exception:
            return False


def test_transform_handles_nan_and_enforces_schema() -> None:
    raw = pl.DataFrame(
        {
            "date": ["2024-01-02", "2024-01-01", "2024-01-03"],
            "symbol": ["wti", "wti", "wti"],
            "open": [70.0, 71.0, 72.0],
            "high": [72.0, 73.0, 74.0],
            "low": [69.0, 70.0, 71.0],
            "close": [71.5, 72.0, None],  # 2024-01-03 should be dropped
            "volume": [100.0, float("nan"), 200.0],
        }
    )
    cleaned = transform(raw)
    assert cleaned.columns == OUTPUT_COLUMNS
    assert cleaned.height == 2
    assert cleaned["date"].dtype == pl.Date
    assert cleaned["date"].to_list() == [date(2024, 1, 1), date(2024, 1, 2)]
    assert cleaned["symbol"].to_list() == ["WTI", "WTI"]
    assert cleaned["volume"].to_list() == [None, 100]


def test_to_parquet_buffer_is_rewound_and_valid() -> None:
    df = pl.DataFrame({"a": [1, 2, 3]})
    buf = to_parquet_buffer(df)
    assert buf.tell() == 0
    assert buf.getvalue()[:4] == b"PAR1"


def test_compute_sql_features_handles_negative_oil_price() -> None:
    # Mimic April 20, 2020 WTI negative settlement without crashing LN()
    df = pl.DataFrame(
        {
            "date": [date(2020, 4, 17), date(2020, 4, 20), date(2020, 4, 21)],
            "symbol": ["WTI", "WTI", "WTI"],
            "close": [18.27, -37.63, 10.01],
        }
    )
    feat = compute_sql_features(df)
    assert feat.height == 3
    assert feat["log_return"].to_list() == [None, None, None]


def test_analyze_symbol_stl_and_regimes() -> None:
    n = 600
    start = date(2022, 1, 1)
    dates = [start + timedelta(days=i) for i in range(n)]
    closes = [75.0 + 5.0 * math.sin(2 * math.pi * i / 252.0) + (0.01 * i) for i in range(n)]
    raw = pl.DataFrame({"date": dates, "symbol": ["WTI"] * n, "close": closes})
    feat = compute_sql_features(raw)

    enriched, summary = analyze_symbol(feat)
    assert {"trend", "seasonal", "resid", "regime"}.issubset(set(enriched.columns))
    assert summary["latest_regime"] in {"low_vol_calm", "normal", "high_vol_shock"}
    assert 1 <= summary["peak_seasonal_month"] <= 12
    assert 1 <= summary["trough_seasonal_month"] <= 12


def test_make_doc_id_is_deterministic_and_fixed_length() -> None:
    long_url = "https://oilprice.com/Energy/Crude-Oil/" + ("a" * 600)
    id1 = make_doc_id(long_url)
    id2 = make_doc_id(long_url)
    assert id1 == id2
    assert len(id1) == 16


@pytest.mark.skipif(not _floci_is_up(), reason="Floci local AWS emulator is not running")
def test_floci_s3_buckets_and_objects_exist() -> None:
    s3 = get_aws_client("s3")
    buckets = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    assert {"oil-raw-data", "oil-curated-data"}.issubset(buckets)


def test_compute_brent_wti_spread() -> None:
    dates = [date(2024, 1, 1) + timedelta(days=i) for i in range(5)]
    brent_prices = [80.0, 81.0, 82.0, 85.0, 84.0]
    wti_prices = [75.0, 76.0, 77.0, 78.0, 79.0]
    df = pl.DataFrame(
        {
            "date": dates + dates,
            "symbol": ["BRENT"] * 5 + ["WTI"] * 5,
            "close": brent_prices + wti_prices,
        }
    )
    spread_df = compute_brent_wti_spread(df, window=3)
    assert spread_df.height == 5
    assert spread_df["spread"].to_list() == [5.0, 5.0, 5.0, 7.0, 5.0]
    assert spread_df["spread_zscore"][0] is None
    assert spread_df["spread_zscore"][3] > 0


def test_score_sentiment_lexicon() -> None:
    pos_score, pos_label = score_sentiment("Oil prices surge on strong demand growth")
    assert pos_score > 0.1
    assert pos_label == "positive"

    neg_score, neg_label = score_sentiment("Crude prices plunge amid oversupply and recession fears")
    assert neg_score < -0.1
    assert neg_label == "negative"

    neu_score, neu_label = score_sentiment("Weekly inventory report scheduled for Wednesday")
    assert neu_score == 0.0
    assert neu_label == "neutral"
