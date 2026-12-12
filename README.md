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

[Getting Started](#getting-started) · [Architecture](#architecture) · [Dashboard](#dashboard) · [Quantitative Methods](#quantitative-methods)

</div>

---

## Overview

Oil Quant Lakehouse brings together data engineering, local cloud infrastructure, and quantitative research in a single reproducible project. It ingests daily crude oil futures prices and market news, produces analytical Parquet datasets, and exposes the results through an interactive dashboard and a searchable event index.

| Market | Yahoo Finance ticker | Dataset symbol |
| :--- | :--- | :--- |
| West Texas Intermediate (WTI) | `CL=F` | `WTI` |
| Brent crude | `BZ=F` | `BRENT` |

The infrastructure runs locally using an AWS emulator. Internet access is needed for fetching market data and RSS feeds, and for downloading dependencies and container images.

## Getting started

Run the complete pipeline locally, from market data ingestion to the interactive dashboard. The commands below use a Linux or macOS shell (or WSL with Docker access).

### 1. Install prerequisites

| Requirement | Installation |
| :--- | :--- |
| Git | [Install Git](https://git-scm.com/downloads) |
| Docker Engine / Desktop and Compose v2 | [Install Docker](https://docs.docker.com/get-docker/) |
| OpenTofu 1.5+ | [Install OpenTofu](https://opentofu.org/docs/intro/install/) |
| uv | [Install uv](https://docs.astral.sh/uv/getting-started/installation/) |
| Python 3.14+ | Managed by uv; no separate system Python installation required |
| Floci CLI | [Install Floci CLI](https://github.com/floci-io/floci-cli#installation) |

Install Git, Docker and OpenTofu for your operating system using the links above. Start Docker and make sure your user can access it. For uv and Floci, the official Linux/macOS installers are:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
curl -fsSL https://floci.io/install.sh | sh
```

Review remote installer scripts before running them, or use the package-manager alternatives in the installation guides. Open a new terminal if required, then check the tools and install the project's Python version:

```bash
git --version
docker info
docker compose version
tofu version
uv --version
floci doctor
uv python install 3.14
```

Internet access is required to download packages and container images and retrieve market data and news. Ports 4566, 9200 and 8501 should be available. No real AWS account or AWS CLI is required.

### 2. Clone and install

```bash
git clone https://github.com/abbasi0abolfazl/oil-quant-lakehouse.git
cd oil-quant-lakehouse
uv sync --locked --python 3.14
```

### 3. Start local infrastructure

```bash
floci start
docker compose up -d
```

Wait until both services are ready. Docker Compose runs Elasticsearch; Floci is started separately. Use the emulator settings in a dedicated terminal so your local pipeline does not use an existing AWS configuration:

```bash
export AWS_ENDPOINT_URL=http://localhost:4566
export AWS_DEFAULT_REGION=us-east-1
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
```

Provision the local S3 buckets and SQS queue:

```bash
tofu -chdir=infra init
tofu -chdir=infra apply
```

Review the plan and enter `yes` to approve it.

### 4. Run the data pipeline

```bash
uv run python -m src.ingest_prices
uv run python -m src.ingest_news
uv run python -m src.quant_engine
```

### 5. Open the dashboard

```bash
uv run --locked python -m streamlit run src/dashboard.py \
  --server.headless true \
  --server.address 127.0.0.1 \
  --browser.gatherUsageStats false
```

Headless mode avoids the first-run interactive email prompt and binds the dashboard to the local machine only.

Open [http://localhost:8501](http://localhost:8501) in your browser.

### Verify the dashboard using existing data

If the curated Parquet objects and Elasticsearch index already exist, keep the local services running and launch only the dashboard; rerunning ingestion is unnecessary.

```bash
curl -fsS http://127.0.0.1:8501/_stcore/health
uv run --locked pytest -v
```

The health endpoint should return `ok`. In the dashboard, open **Brent-WTI Spread** and verify that the spread, rolling mean, 20-session Z-score, and reference levels at +2 and -2 are visible with historical data. An HTTP health check alone does not verify chart contents.

See [Validated local run](#validated-local-run) for the recorded end-to-end validation results.

| Service | Local endpoint |
| :--- | :--- |
| Streamlit | http://localhost:8501 |
| Elasticsearch | http://localhost:9200 |
| Floci | http://localhost:4566 |

### Stop local services

Stop Streamlit with `Ctrl+C`, then run:

```bash
docker compose down
floci stop
```

These commands stop the services without explicitly deleting the Elasticsearch volume. The setup is for trusted local development only. Elasticsearch security is disabled and the Compose port is published to the host; do not expose it to untrusted networks.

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

## Dashboard

The existing [Streamlit application](src/dashboard.py) provides three views:

| View | What you can explore |
| :--- | :--- |
| Price & Regimes | Symbol selection, historical closing prices, volatility regime markers, and 20-session annualized volatility |
| Brent–WTI Spread | Price differential, 20-session rolling mean, rolling Z-score, and reference levels at +2 and −2 |
| News & Regime Alerts | Search across event titles and summaries, filter by event type and sentiment, and inspect recent records |

### Dashboard preview

Screenshots from the Playwright validation run on 2026-12-12 using the existing curated datasets.

![Brent-WTI spread, rolling mean, and Z-score](artifacts/dashboard-validation/brent-wti-spread.png)

<details>
<summary>Price and volatility regimes</summary>

![Brent historical prices and volatility regimes](artifacts/dashboard-validation/price-regimes.png)

</details>

<details>
<summary>News and regime alerts</summary>

![Indexed market events and news filters](artifacts/dashboard-validation/news-regime-alerts.png)

</details>

[Validation report](artifacts/dashboard-validation/validation-report.md) | [Machine-readable results](artifacts/dashboard-validation/validation-report.json)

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

## Configuration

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

## Testing

```bash
uv run pytest -v
```

The repository contains eight test functions covering schema normalization, Parquet serialization, non-positive price handling, STL and regime classification, deterministic event IDs, spread calculation, sentiment scoring, and local S3 integration.

The S3 integration check is skipped when Floci is unavailable; when enabled, the default buckets must already be provisioned.

### Validated local run

On 2026-12-12, the complete local pipeline was executed on Debian 13 with Python 3.14.10, OpenTofu 1.13.11, Floci Server 2.6.0, Elasticsearch 8.17.4, and Streamlit 1.68.0. All three infrastructure resources were created and all eight repository tests passed. Streamlit AppTest rendered three tabs, two Plotly charts, and an events table without exceptions.

The subsequent project-author Playwright validation reported the following results using existing curated Parquet data, without repeating ingestion:

| Check | Observed result |
| :--- | :--- |
| Quant signals Parquet | 11,428 rows; 2000-08-23 to 2026-12-11 |
| Spread Parquet | 4,822 rows; 2007-07-30 to 2026-12-11 |
| Spread and rolling mean | 4,822 plotted points each; no nulls |
| Spread Z-score | 4,821 plotted points; one null in Parquet; reference lines at +2 and -2 |
| Dashboard | All three tabs rendered; Brent price chart populated; news table populated |
| Browser errors | No console errors or uncaught page errors observed |
| Elasticsearch | 35 indexed events; yellow cluster health with one unassigned shard |
| Floci and Streamlit | Responded successfully |

Runtime checkout: `0b2daf6a17dcce937348cb2cf166b687c8a86b88`. Playwright validation workspace: `1395e6fd1174a00c59ae3d0c7325cd2f4f9c928e`. The dashboard source matched between the two checkouts according to the validation report.

These are results from a dated local validation run, not fixed dataset sizes, a production availability guarantee, or evidence of trading performance. The original [validation report](artifacts/dashboard-validation/validation-report.md), [JSON results](artifacts/dashboard-validation/validation-report.json), and screenshots are included. The report records one null spread Z-score, four null log returns, four null volatility values, and one failed all-values-non-null check; the browser checks passed. The complete news table row count was not independently extracted from the browser.

## Roadmap

Potential next steps:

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
