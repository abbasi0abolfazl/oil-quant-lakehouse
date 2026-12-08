<div align="center">

# Oil Quant Lakehouse

**A local-first data engineering and quantitative analytics platform for crude oil futures.**

Market data ingestion, event-driven processing, quantitative signals, full-text news search, and interactive analytics for WTI and Brent.

![Python](https://img.shields.io/badge/Python-3.14-243B53?style=flat-square)
![DuckDB](https://img.shields.io/badge/DuckDB-Analytics-243B53?style=flat-square)
![Polars](https://img.shields.io/badge/Polars-Data%20Processing-243B53?style=flat-square)
![Floci](https://img.shields.io/badge/Floci-Local%20AWS-243B53?style=flat-square)
![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.17.4-243B53?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-0F766E?style=flat-square)

[Architecture](#architecture) · [Quickstart](#quickstart) · [Dashboard](#dashboard) · [Quantitative Methods](#quantitative-methods) · [BI Extension](#optional-bi-extension-metabase)

</div>

---

## Overview

Oil Quant Lakehouse brings together data engineering, local cloud infrastructure, and quantitative research in a single reproducible project. It ingests daily crude oil futures prices and market news, produces analytical Parquet datasets, and exposes the results through an interactive dashboard and a searchable event index.

| Market | Yahoo Finance ticker | Dataset symbol |
| :--- | :--- | :--- |
| West Texas Intermediate (WTI) | `CL=F` | `WTI` |
| Brent crude | `BZ=F` | `BRENT` |

The infrastructure runs locally using an AWS emulator. Internet access is needed for fetching market data and RSS feeds, and for downloading dependencies and container images.

## Core capabilities

| Capability | Implementation |
| :--- | :--- |
| Market data ingestion | Daily OHLCV history, schema normalization, and in-memory Parquet serialization |
| Local lakehouse storage | Separate raw and curated S3 buckets backed by Floci |
| Event-driven processing | SQS ingestion messages with an S3 fallback |
| Quantitative analytics | DuckDB SQL window functions, annualized volatility, STL decomposition, and volatility regimes |
| Cross-market analysis | Brent–WTI spread, rolling mean, and rolling Z-score |
| News intelligence | RSS ingestion, lexicon-based sentiment, deterministic document IDs, and Elasticsearch full-text search |
| Interactive visualization | Streamlit and Plotly dashboards for price, volatility, spread, and market events |
| Infrastructure as code | OpenTofu provisioning and Docker Compose for Elasticsearch |

## Architecture

```mermaid
flowchart TD
    subgraph Sources["External data sources"]
        P["Yahoo Finance: WTI / Brent"]
        N["OilPrice RSS"]
    end

    subgraph Ingestion["Ingestion"]
        IP["Price ingestion: Python + Polars"]
        IN["News ingestion: feedparser + sentiment"]
    end

    subgraph Storage["Local AWS infrastructure: Floci + OpenTofu"]
        RAW["S3: oil-raw-data"]
        Q["SQS: oil-ingestion-events"]
        CUR["S3: oil-curated-data"]
    end

    subgraph Processing["Quantitative processing"]
        QE["DuckDB SQL + STL + regime detection"]
    end

    subgraph Serving["Search and visualization"]
        ES["Elasticsearch: oil_events"]
        UI["Streamlit + Plotly"]
    end

    P --> IP
    N --> IN
    IP -->|Raw Parquet| RAW
    IP -->|Ingestion event| Q
    RAW --> QE
    Q --> QE
    QE -->|Curated signals and spread| CUR
    QE -->|Regime-change alerts| ES
    IN -->|News and sentiment| ES
    CUR --> UI
    ES --> UI
```

The Python quant engine consumes an ingestion event when available, reads the raw Parquet dataset, computes market features, writes curated datasets back to S3, and indexes recent regime transitions. The dashboard reads both curated files and Elasticsearch events. Processing is invoked explicitly; a continuous worker or scheduler is not included.

## Technology stack

| Layer | Technologies |
| :--- | :--- |
| Language and environment | Python 3.14+, [uv](https://docs.astral.sh/uv/) |
| Market and news data | yfinance, feedparser |
| Data processing | Polars, PyArrow, Parquet |
| Analytical SQL | DuckDB |
| Quantitative modeling | statsmodels STL |
| Cloud emulation | [Floci](https://github.com/floci-io/floci), S3, SQS, boto3 |
| Infrastructure | OpenTofu, Docker Compose |
| Search | Elasticsearch 8.17.4 |
| Visualization | Streamlit, Plotly |
| Testing | pytest |

## Repository structure

```text
oil-quant-lakehouse/
├── compose.yaml              # Local Elasticsearch service
├── infra/
│   └── main.tf               # Floci S3 and SQS resources
├── src/
│   ├── ingest_prices.py      # Market data ingestion
│   ├── ingest_news.py        # News, sentiment, and indexing
│   ├── quant_engine.py       # Quantitative feature generation
│   └── dashboard.py          # Streamlit and Plotly interface
├── tests/
│   └── test_pipeline.py      # Unit and integration checks
├── pyproject.toml            # Project configuration
├── uv.lock                   # Locked dependencies
├── LICENSE
└── README.md
```

## Quickstart

### Prerequisites

- Python 3.14+ and uv
- Docker Engine and Docker Compose
- OpenTofu 1.5+ and the Floci CLI
- Internet access for market data, news, and initial dependency downloads

### 1. Clone the repository

```bash
git clone https://github.com/abbasi0abolfazl/oil-quant-lakehouse.git
cd oil-quant-lakehouse
```

### 2. Start local services

```bash
floci start
docker compose up -d
```

Ensure Floci and Elasticsearch are ready before proceeding. The Compose configuration starts Elasticsearch; Floci runs separately.

### 3. Provision local AWS resources

```bash
tofu -chdir=infra init
tofu -chdir=infra apply
```

Review the plan and approve creation of the raw S3 bucket, curated S3 bucket, and ingestion queue.

### 4. Install dependencies and run the pipeline

```bash
uv sync --locked

uv run python -m src.ingest_prices
uv run python -m src.ingest_news
uv run python -m src.quant_engine
```

### 5. Launch the dashboard

```bash
uv run python -m streamlit run src/dashboard.py
```

| Service | Local URL |
| :--- | :--- |
| Streamlit dashboard | http://localhost:8501 |
| Elasticsearch | http://localhost:9200 |
| Floci AWS endpoint | http://localhost:4566 |

### Configuration

The following environment variables override the Python pipeline defaults:

| Variable | Default |
| :--- | :--- |
| `OIL_INGEST_PERIOD` | `max` |
| `AWS_ENDPOINT_URL` | `http://localhost:4566` |
| `AWS_DEFAULT_REGION` | `us-east-1` |
| `AWS_ACCESS_KEY_ID` | `test` |
| `AWS_SECRET_ACCESS_KEY` | `test` |
| `OIL_RAW_BUCKET` | `oil-raw-data` |
| `OIL_CURATED_BUCKET` | `oil-curated-data` |
| `OIL_INGESTION_QUEUE` | `oil-ingestion-events` |
| `ELASTICSEARCH_URL` | `http://localhost:9200` |
| `OIL_EVENTS_INDEX` | `oil_events` |

The OpenTofu configuration provisions the default names and endpoint. If you change those settings, update the infrastructure configuration to match.

> The default infrastructure uses emulator credentials and disables Elasticsearch security. It is intended for trusted local development only, not public deployment.

## Dashboard

The existing [Streamlit application](src/dashboard.py) provides three views:

| View | What you can explore |
| :--- | :--- |
| Price & Regimes | Symbol selection, historical closing prices, volatility regime markers, and 20-session annualized volatility |
| Brent–WTI Spread | Price differential, 20-session rolling mean, rolling Z-score, and reference levels at +2 and −2 |
| News & Regime Alerts | Search across event titles and summaries, filter by event type and sentiment, and inspect recent records |

## Quantitative methods

The [quant engine](src/quant_engine.py) derives features from daily futures price history.

| Metric | Method |
| :--- | :--- |
| Log return | Natural logarithm of current close divided by previous close, only when both are positive |
| Realized volatility | Rolling sample standard deviation over up to 20 observations, annualized using the square root of 252 |
| Seasonal decomposition | Robust STL with a period of 252 trading observations; trend, seasonal, and residual components |
| Brent–WTI spread | Brent closing price minus WTI closing price on matched dates |
| Spread Z-score | Spread minus its rolling mean, divided by its rolling sample standard deviation |
| News sentiment | Lightweight positive/negative word lexicon with a neutral band |

### Volatility regimes

The thresholds are estimated separately for each symbol from the available non-null volatility history.

| Regime | Rule |
| :--- | :--- |
| `low_vol_calm` | At or below the 33rd percentile |
| `normal` | Above the 33rd and at or below the 75th percentile |
| `high_vol_shock` | Above the 75th percentile |
| `unknown` | Volatility is unavailable |

The log-return calculation explicitly handles non-positive prices, including the April 2020 WTI negative-price scenario.

An earlier project run reported April as the Brent seasonal peak and August as the trough. These are historical sample observations, not fixed market rules; rerun the pipeline to reproduce or update the result.

The regime thresholds and STL decomposition use the full input history. They are descriptive research features, not point-in-time trading signals or a validated backtest.

## Data products

| Dataset | Default location | Grain |
| :--- | :--- | :--- |
| Raw oil prices | `s3://oil-raw-data/prices/oil_prices_daily.parquet` | Date and symbol |
| Quant signals | `s3://oil-curated-data/analytics/oil_quant_signals.parquet` | Date and symbol |
| Spread signals | `s3://oil-curated-data/analytics/oil_spread_signals.parquet` | Matched trading date |
| Market events | Elasticsearch index `oil_events` | News or regime-change event |

<details>
<summary>Dataset schemas</summary>

| Dataset | Fields |
| :--- | :--- |
| Raw prices | `date`, `symbol`, `open`, `high`, `low`, `close`, `volume`, `ingested_at` |
| Quant signals | `date`, `symbol`, `close`, `log_return`, `vol_20d`, `trend`, `seasonal`, `resid`, `regime` |
| Spread signals | `date`, `brent_close`, `wti_close`, `spread`, `spread_ma`, `spread_zscore` |
| Events | `published_at`, `ingested_at`, `title`, `summary`, `source`, `event_type`, `url`, optional sentiment fields |

</details>

## Testing

```bash
uv run pytest -v
```

The repository contains eight test functions covering schema normalization, Parquet serialization, non-positive price handling, STL and regime classification, deterministic event IDs, spread calculation, sentiment scoring, and local S3 integration.

The S3 integration check is skipped when Floci is unavailable; when enabled, the default buckets must already be provisioned.

## Optional BI extension: Metabase

**Status: proposed, not implemented.**

Metabase can complement the existing Streamlit dashboard with SQL exploration, reusable questions, KPI dashboards, and business intelligence reporting.

```mermaid
flowchart LR
    S3["Curated Parquet in Floci S3"] --> ETL["BI export job"]
    ES["Elasticsearch events"] -.-> ETL
    ETL --> PG["PostgreSQL: analytics database"]
    PG --> MB["Metabase: read-only analytics"]
```

A recommended integration is to export curated data into PostgreSQL with an idempotent Python job and connect Metabase using a dedicated read-only account. PostgreSQL has an officially supported Metabase driver. Suggested analytics tables are `oil_quant_signals`, `oil_spread_signals`, and, optionally, `oil_events`.

Alternatively, self-hosted Metabase can use a community DuckDB driver with a separate, persistent DuckDB snapshot. The current quant engine uses in-memory DuckDB connections, so there is no existing database file for Metabase to connect to. Driver compatibility and snapshot refresh behavior would need to be validated.

Neither route is included in the current Docker Compose configuration. Keep the existing Parquet and Elasticsearch layers as the primary data sources.

See [Metabase PostgreSQL documentation](https://www.metabase.com/docs/latest/databases/connections/postgresql) and [community drivers](https://www.metabase.com/docs/latest/developers-guide/community-drivers).

## Roadmap

Potential next steps:

- Optional PostgreSQL serving layer and Metabase dashboards
- Scheduled ingestion and analytics refresh with reliable event acknowledgments
- Data quality checks and pipeline observability
- Point-in-time quantitative features and reproducible backtesting
- Automated CI and dashboard screenshots

## License

Released under the [MIT License](LICENSE).

This project is intended for educational and quantitative research purposes. Market data and news remain subject to their respective providers' terms.

---

<div align="center">

Built by [Abolfazl Abbasi](https://github.com/abbasi0abolfazl).

</div>
