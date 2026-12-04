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
| B1 | ~~Schedule `0 22 * * 1-5` (UTC)~~ **Resolved 4 Dec 2026** | `schedule="0 18 * * 1-5"` evaluated in `America/New_York`; docs/01, docs/03, docs/07, docs/08, and the Mermaid diagram now match | `docs/01_project_proposal.md` §3, `docs/08` §2, `docs/diagrams/system-architecture.mmd` vs `dags/financial_pipeline_dag.py` |
| B2 | ~~Cleaning forward-fills missing prices~~ **Resolved 4 Dec 2026** | `clean_data()` **drops** rows with missing/invalid OHLCV; docs/07 FR7 now documents that policy | `docs/07` FR7, `transform/cleaner.py` |
| B3 | Metrics in the transformed table | **Resolved:** `max_drawdown` is now persisted (`schema.sql`, migration 003, `loader.TRANSFORMED_COLUMNS`) and exposed by `v_latest_prices` / the live API | `transform/calculator.py` `METRIC_COLUMNS`, `database/migrations/003_max_drawdown.sql`, `database/loader.py`, `database/schema.sql` |
| B4 | ~~ERD shows `pipeline_runs.run_date`~~ **Resolved 4 Dec 2026** | ERD now shows `start_time` / `end_time`, matching `database/schema.sql` and migration 001 | `docs/diagrams/erd.mmd` vs `database/schema.sql`, `migrations/001_*.sql` |
| B5 | ~~"Airflow does not write `pipeline_runs`" (FR12 / NFR1 gap)~~ **Resolved 4 Dec 2026** | Airflow runs are audited through XCom plus the failure/retry callbacks; docs/07 FR12/NFR1 now record this | `docs/07` §5.1/§9, `pipeline.py` (`_audit_start`, `airflow_on_failure`, `airflow_on_retry`), `pipeline_runs id=5/id=6` |
| B6 | ~~README tree lists `notebooks/`, `docker-compose.yml`, three test files~~ **Resolved 4 Dec 2026** | README tree now matches the repository (12 test modules, `live/`, `scripts/`, docs 10/11); `notebooks/` is intentionally absent (FR16 gap) | `README.md` "Project Structure" vs the repository |
| B7 | ~~The historical walkthrough report said 23 tests, 22:00 UTC, forward-fill~~ **Resolved 4 Dec 2026** | The refreshed report records 147 passing tests, the 18:00 New York schedule, and the drop-invalid cleaner policy | `DEPI_Project_Walkthrough_Report.md`, `tests/`, `dags/financial_pipeline_dag.py`, `transform/cleaner.py` |
| B8 | `alpha-vantage` library pinned | Alpha Vantage is called with `requests` directly | `requirements.txt` vs `fetch_alpha_vantage` |
| B9 | `plotly`, `matplotlib`, `jupyter`, `apache-airflow` pinned | Airflow 2.8.1 is installed and ran on 4 Dec 2026; `plotly`, `matplotlib`, and `jupyter` are still not installed in the project `.venv` | `.venv/lib/python3.10/site-packages`, `docs/screenshots/airflow_*.png` |

## C. Runtime evidence in the repository

Current `pipeline_runs` (verified 4 Dec 2026):
- `id=2` `success`: full-history load of 8 symbols × 251 bars = **2,008** rows in 15.403 s.
- `id=3` `success`: no-new-data run in 24.914 s, evidence of the incremental watermark.
- `id=4` `success`: incremental load of **208** rows in 12.485 s, through **2026-12-03**.
- `id=5` / `id=6` `success`: Airflow-triggered no-new-data runs (20.233 s / 19.477 s).
- `id=1` `failed`: the stale run from 28 Oct 2026, closed during migration verification.

On 4 Dec 2026 the project Airflow 2.8.1 instance (port 8081) ran `financial_pipeline_dag` twice:
`scheduled__2026-12-02T23:00:00+00:00` and `manual__2026-12-04T07:57:38+00:00`, both `success`.
Real UI captures are in `docs/screenshots/airflow_dag_list.png`, `airflow_grid.png`,
`airflow_graph.png`, `airflow_run_success.png`, and `airflow_task_logs.png`. The database now holds
2,216 raw/transformed bars through 2026-12-03 for 8 symbols; `pipeline_runs id=4` loaded 208 new rows,
and the Airflow-triggered runs `id=5`/`id=6` logged successful no-new-data runs.
