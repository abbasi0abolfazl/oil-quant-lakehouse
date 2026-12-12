# Dashboard validation report

Validated at 2026-12-12T12:56:28.325847+00:00. This is a reproducible quantitative research platform, not a validated trading strategy.

## Commits and services

- Workspace commit: `1395e6fd1174a00c59ae3d0c7325cd2f4f9c928e`.
- Running dashboard checkout: `0b2daf6a17dcce937348cb2cf166b687c8a86b88`. Its `src/dashboard.py` has the same SHA-256 as the workspace file; the running checkout is a different commit.
- Floci: UP; S3: running.
- Elasticsearch: yellow; 1 unassigned shard, primary shard active; 35 indexed oil events.
- Streamlit health endpoint: `ok`.

## Curated datasets

- Spread: 4,822 rows, 2007-07-30 through 2026-12-11. The previously reported 4,822 rows matches the current object.
- Signals: 11,428 rows, 2000-08-23 through 2026-12-11.
- Spread schema: `date` Date; `brent_close`, `wti_close`, `spread`, `spread_ma`, and `spread_zscore` Float64.
- Spread null counts: {"date": 0, "brent_close": 0, "wti_close": 0, "spread": 0, "spread_ma": 0, "spread_zscore": 1}. All float columns have zero NaNs. The all-values-non-null check fails because one Z-score is null.
- Signals null counts: {"date": 0, "symbol": 0, "close": 0, "log_return": 4, "vol_20d": 4, "trend": 0, "seasonal": 0, "resid": 0, "regime": 0}. Full schema and NaN counts are in the JSON report.

## Playwright checks

- All three tabs opened. BRENT was selected; its close trace has 4,823 numeric points.
- Spread chart: 4,822 numeric spread points, 4,822 rolling mean points, and 4,821 Z-score points; reference lines are at +2 and -2. Historical dates span 2007-07-30 through 2026-12-11.
- The news table displays records. A visible news title was matched to an Elasticsearch search hit; the index contains 35 records. The table is canvas-rendered, so its full row count was not independently extracted from the browser.
- Browser console errors: 0. Uncaught page errors: 0.

## Evidence

- [Price and regimes](price-regimes.png)
- [Brent-WTI spread](brent-wti-spread.png)
- [News and regime alerts](news-regime-alerts.png)
- [Machine-readable results](validation-report.json)

## Limitations

Elasticsearch is yellow because a shard is unassigned. The running dashboard is in a separate checkout at a different commit, although its dashboard source matches. One spread Z-score is null. No ingestion or dataset regeneration was performed. These checks do not validate the quantitative model or establish trading performance.
