# Oil Quant Lakehouse & Search

An end-to-end **Quant + Data Engineering + Local Cloud DevOps** platform for analyzing **WTI (`CL=F`)** and **Brent (`BZ=F`)** crude oil cycles, volatility regimes, and market news — running 100% locally on **Floci** (AWS emulator), **OpenTofu**, **Polars**, **DuckDB**, and **Elasticsearch**.

## Architecture

```mermaid
flowchart TD
    A["Market Data (yfinance CL=F, BZ=F)<br/>& Oil News RSS"] --> B["Python Ingestion (Polars + feedparser)"]
    B -->|"Parquet (26y WTI / 19y Brent)"| C["Floci S3: oil-raw-data"]
    B -->|"Events JSON (Explicit Mapping + SHA-256 ID)"| D["Elasticsearch: oil_events"]
    B -->|"JSON Event"| E["Floci SQS: oil-ingestion-events"]
    E --> F["Quant Engine (DuckDB SQL + STL + Volatility Regimes)"]
    C --> F
    F -->|"Curated Signals Parquet"| G["Floci S3: oil-curated-data"]
    F -->|"Regime Shift Alerts"| D
```

## Tech Stack

- **Local AWS Cloud:** [Floci](https://github.com/floci-io/floci) (`S3`, `SQS` on `localhost:4566`)
- **IaC:** OpenTofu (`infra/main.tf`)
- **Search & Events:** Single-node Elasticsearch `8.17.4` (`compose.yaml`, JVM heap capped at `512m`)
- **Data & Quant:** Python 3.14, `uv`, `yfinance`, `polars`, `pyarrow`, `duckdb`, `statsmodels` (`STL`), `pytest`

## Quickstart

```bash
# 1. Start local AWS emulator (Floci) & Elasticsearch
floci start
docker compose up -d

# 2. Provision S3 buckets & SQS queue with OpenTofu
cd infra && tofu init && tofu apply -auto-approve && cd ..

# 3. Install Python dependencies
uv sync

# 4. Run ingestion & quant pipeline
uv run python -m src.ingest_prices
uv run python -m src.ingest_news
uv run python -m src.quant_engine

# 5. Run unit & integration tests
uv run pytest -v
```

## Sample Output & Observed Insights

- **Historical Seasonality (STL `period=252` on 19y Brent, 2007–2026):**
  - Peak seasonal month: **April** (`month=4`)
  - Trough seasonal month: **August** (`month=8`)
- **Volatility Regime Detection (20d Annualized Rolling Vol):**
  - Classifies market states into `low_vol_calm` ($\le$ 33rd pct), `normal`, and `high_vol_shock` ($>$ 75th pct).
  - Regime shift alerts are indexed alongside live oil RSS news in Elasticsearch `oil_events` with deterministic SHA-256 IDs for idempotent correlation.
- **Test Suite:** `6 passed` (`pytest` unit + Floci S3 integration checks, including negative-price guard for April 2020 WTI).

