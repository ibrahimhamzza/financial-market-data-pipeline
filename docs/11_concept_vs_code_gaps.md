# Concept PDF → code traceability

**Scope:** read-only verification of the repository against *Data Engineer Projects*, project 2
("Automated Financial Market Data Pipeline", pp. 3–4). The PDF records the intent; the code,
database, and executed artifacts record the delivered state.

**Verified:** 4 December 2026, against PostgreSQL `financial_db` and Airflow 2.8.1.

---

## A. PDF scope → implementation

| PDF item | Implementation | Evidence | Status |
|---|---|---|---|
| Consume a financial REST API | `ingestion/api_client.py`: Alpha Vantage `TIME_SERIES_DAILY` + yfinance | `test_api_client`, live 2,216-row load | Done |
| Validate HTTP responses and payloads | `validate_http_response`, `parse_alpha_vantage_payload` | `test_api_client` (5 tests) | Done |
| Parse JSON | `api_client.py`, raw JSON persisted under `raw_data/` | Raw payload files + loader | Done |
| Store raw data separately from transformed | `raw_market_data` vs `transformed_market_data` | 2,216 rows in each; 1:1 close match | Done |
| Clean/standardize timestamps | `transform/cleaner.py` (UTC → calendar date) | `test_cleaner` | Done |
| Handle missing/duplicate records | `clean_data()` drops invalid rows, dedupes keep-last; `UNIQUE (symbol, trade_date)` | `test_cleaner`, 0 duplicate keys | Done |
| Incremental extraction | `ingestion/incremental.py` + XNYS gate in `ingestion/market_calendar.py` | `test_incremental`, `test_market_calendar`, `pipeline_runs id=4` | Done |
| PostgreSQL storage | SQLAlchemy 1.4 + psycopg2, three tables and four views | `database/schema.sql`, `views.sql` | Done |
| Tables and indexes | 3 tables, 6 indexes, CHECK/UNIQUE constraints | `database/schema.sql` | Done |
| Pandas transformations | `transform/cleaner.py`, `calculator.py`, `staged_metrics.py` | `test_calculator`, `test_staged_metrics` | Done |
| Daily returns, MAs, volume stats, time-series metrics | `daily_return`, `ma_7/20/50`, `avg_volume_7d`, `volume_ratio`, `cumulative_return`, `volatility_20d`, `max_drawdown` | 2,216 transformed rows; 0 unexpected NULLs | Done |
| SQL window functions and CTEs | `database/analytics.sql` Q1–Q10, `views.sql` | 10 queries executed; CSV + Markdown results | Done |
| Schedule with Airflow | `dags/financial_pipeline_dag.py`, `0 18 * * 1-5` America/New_York | Two successful Airflow runs + screenshots | Done |
| Retry failed API calls | `_retry_call` exponential backoff + DAG `retries=3` / 5-minute delay | `test_api_client`, `test_airflow_dag` | Done |
| Log pipeline execution | `utils/logger.py`, `@instrumented`, `pipeline_runs` | `logs/pipeline.log`, audit rows id=1–6 | Done |
| Data-quality report | `docs/Data_Quality_Report.md` + PDF + 7 charts | Report generated from live SQL | Done |
| Time-series visualization | Executed notebook + report charts + live dashboard | `notebooks/01_data_quality_report.ipynb`, `docs/charts/quality/`, `live/` | Done |
| ERD, architecture, README | `docs/diagrams/` (SVG + PNG), rewritten `README.md` | Rendered exports + link check | Done |

---

## B. Documentation/code alignment

| # | Earlier discrepancy | Current state |
|---|---|---|
| B1 | Schedule documented as `0 22 * * 1-5` UTC | **Corrected:** `0 18 * * 1-5` in `America/New_York`; code, docs 01/03/07/08 and the architecture diagram agree |
| B2 | Cleaning described as forward-fill | **Corrected:** `clean_data()` drops rows with missing/invalid OHLCV; docs 01 and 07 match the code |
| B3 | `max_drawdown` not persisted | **Corrected:** column, migration 003, loader, view, query Q10 and report all include it |
| B4 | ERD showed `pipeline_runs.run_date` | **Corrected:** ERD shows `start_time` / `end_time`, matching `schema.sql` and migration 001 |
| B5 | Airflow did not write `pipeline_runs` | **Corrected:** Airflow audit via XCom + failure/retry callbacks; runs id=5/6 prove it |
| B6 | README structure did not match the repository | **Corrected:** rewritten README reflects the actual tree, including `notebooks/`, `live/`, `scripts/`, and 12 test modules |
| B7 | Walkthrough said 23 tests, 22:00 UTC, forward-fill | **Corrected:** 147 passed, 18:00 New York, drop-invalid cleaning |
| B8 | `alpha-vantage` library listed but unused | **Corrected:** requirements and code now agree; Alpha Vantage is called with `requests` directly |
| B9 | Visualization dependencies described as absent | **Corrected:** Matplotlib/Jupyter are installed; notebook executed and charts exported |

---

## C. Runtime evidence

PostgreSQL `pipeline_runs` (verified 4 Dec 2026):

| ID | Status | Symbols | Rows | Duration | Meaning |
|---:|---|---:|---:|---:|---|
| 2 | success | 8 | 2,008 | 15.403 s | Full-history backfill |
| 3 | success | 8 | 0 | 24.914 s | Incremental no-new-data |
| 4 | success | 8 | 208 | 12.485 s | Incremental load through 2026-12-03 |
| 5 | success | 0 | 0 | 20.233 s | Airflow-triggered no-new-data |
| 6 | success | 0 | 0 | 19.477 s | Airflow-triggered no-new-data |
| 1 | failed | 0 | 0 | — | Stale 28 Oct run closed by `mark_stale_runs()` |

- **Database:** 2,216 raw / 2,216 transformed bars, 2025-10-28 → 2026-12-03, 277 XNYS sessions,
  8 symbols, 100% coverage.
- **Quality:** 0 duplicate keys, 0 OHLC violations, 0 null required prices, 0 orphan rows,
  0 close mismatches, 0 unexpected metric NULLs.
- **Airflow:** scheduled run `scheduled__2026-12-02T23:00:00+00:00` and manual run
  `manual__2026-12-04T07:57:38+00:00`, both successful.
- **Tests:** 147 passed, 0 failed, 0 skipped.
- **Notebook:** 14 code cells, 5 charts, 0 errors.
- **SQL:** 10 queries executed against the live database; full CSVs in `docs/results/sql/`.
