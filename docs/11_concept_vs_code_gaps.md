# Concept PDF vs. code: gaps found in the 3 Dec 2026 review

**Scope:** read-only review of the whole repository against *Data Engineer Projects_.pdf*, project 2
("Automated Financial Market Data Pipeline", pp. 3–4). The PDF records the intent; the code
records the current state. Each gap below is **noted, not resolved**: no existing file was changed to
close any of them. The only addition is the bonus live dashboard (`docs/10_live_dashboard.md`).

## A. PDF scope → implementation

| PDF item (pp. 3–4) | Where it is in the code | State |
|---|---|---|
| Consume a financial REST API | `ingestion/api_client.py` (`fetch_alpha_vantage`, `fetch_yfinance`) | Done |
| Validate HTTP responses and payloads | `validate_http_response`, `parse_alpha_vantage_payload` | Done |
| Parse JSON | `api_client.py` | Done |
| Store raw data separately from transformed | `raw_data/*.json` + `raw_market_data` vs `transformed_market_data` (`database/schema.sql`) | Done |
| Clean/standardize timestamps | `_standardize_frame`, `transform/cleaner.py` (UTC → calendar date) | Done |
| Handle missing/duplicate records | `cleaner.py` (drop invalid, dedupe keep-last), `UNIQUE(symbol, trade_date)` | Done (policy differs from docs, see B2) |
| Incremental extraction | `ingestion/incremental.py` (`resolve_start_dates`) + XNYS gate (`market_calendar.py`) | Done |
| PostgreSQL/MySQL | PostgreSQL via SQLAlchemy 1.4 (`database/`) | Done |
| Tables and indexes | `schema.sql`: 3 tables, 5 indexes, CHECK/UNIQUE constraints | Done |
| Pandas transformations | `transform/` | Done |
| Daily returns, moving averages, volume stats, time-series metrics | `transform/calculator.py` | Done (see B3) |
| SQL window functions and CTEs | `database/analytics.sql` Q1–Q9, `views.sql` | Done |
| Schedule with Airflow | `dags/financial_pipeline_dag.py` | Done |
| Retry logic for failed API calls | `_retry_call` (exponential backoff) + DAG `retries=3` | Done |
| Log pipeline execution | `utils/logger.py`, `@instrumented`, `pipeline_runs` | Done |
| **Deliverable: Data-quality report** | Checks exist (`transform/quality.py`); no report artifact | **Gap**: the live dashboard shows the checks live; the notebook/PDF report is still missing |
| **Deliverable: Time-series visualization** | `notebooks/` absent | **Partly closed** by the live dashboard (charts); FR16's notebooks still missing |
| Deliverables: ERD, architecture diagram, README | `docs/diagrams/exports/*.png/.svg`, `README.md` | Done |
| Optional: MongoDB raw-JSON collection | none (`requirements.txt` has it commented out) | Not started (optional) |

## B. Documentation vs. code disagreements

| # | Documents say | Code does | Evidence |
|---|---|---|---|
| B1 | Schedule `0 22 * * 1-5` (UTC) | `schedule="0 18 * * 1-5"` evaluated in `America/New_York` | `docs/01_project_proposal.md` §3, `docs/07` FR13, `docs/diagrams/system-architecture.mmd` vs `dags/financial_pipeline_dag.py` |
| B2 | Cleaning forward-fills missing prices | `clean_data()` **drops** rows with missing/invalid OHLCV; no forward-fill | `docs/01` §4, `docs/07` FR7 vs `transform/cleaner.py`; the stale `.pytest_cache/lastfailed` still names `test_clean_forward_fills_price_nulls` |
| B3 | Metrics in the transformed table | `max_drawdown` is computed but never stored (absent from `TRANSFORMED_COLUMNS` and from `schema.sql`) | `transform/calculator.py` `METRIC_COLUMNS` vs `database/loader.py`, `database/schema.sql` |
| B4 | ERD shows `pipeline_runs.run_date` | Table has `start_time` / `end_time` (migration 001) | `docs/diagrams/erd.mmd` vs `database/schema.sql`, `migrations/001_*.sql` |
| B5 | "Airflow does not write `pipeline_runs`" (FR12 / NFR1 gap) | Airflow runs are audited through XCom plus the failure/retry callbacks | `docs/07` §9.2 vs `pipeline.py` (`_audit_start`, `airflow_on_failure`, `airflow_on_retry`) |
| B6 | README tree lists `notebooks/`, `docker-compose.yml`, three test files | No notebooks, no Compose file, 11 test files (12 with `test_live_app.py`) | `README.md` "Project Structure" vs the repository |
| B7 | `DEPI_Project_Walkthrough_Report.md`: 23 tests, 22:00 UTC, forward-fill | 120 test functions before this change, 18:00 New York, drop-invalid | report §§3, 7, 9 vs current code |
| B8 | `alpha-vantage` library pinned | Alpha Vantage is called with `requests` directly | `requirements.txt` vs `fetch_alpha_vantage` |
| B9 | `plotly`, `matplotlib`, `jupyter`, `apache-airflow` pinned | Not installed in the project `.venv` (Windows; the README says Airflow needs WSL2) | `.venv/Lib/site-packages` listing |

## C. Runtime evidence in the repository

`logs/pipeline.log` records, on 20 Nov 2026:
- 14:44:43–14:44:50: `pipeline_runs id=1` did a full-history yfinance load of 8 symbols × 251 bars = **2,008** raw rows. The quality checks then passed (0 duplicates, 0 orphans, 0 invalid prices), and the run finished in **7.33 s**.
- 14:46:48: `pipeline_runs id=2` re-ran. The watermark was 2026-11-19, no XNYS session was expected, and the run ended with no new data in 0.15 s. This is evidence of incremental, idempotent behaviour.

The repository holds no Airflow UI screenshots and no captured `airflow dags test` output.
