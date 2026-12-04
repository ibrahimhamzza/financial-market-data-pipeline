# Requirements Gathering

**Project:** Automated Financial Market Data Pipeline
**Date:** 26 October 2026

This document covers DEPI section 3: stakeholders, user stories / use cases, functional requirements, and non-functional requirements. UI wireframes are **not** applicable; actors use Airflow, SQL, and notebooks.

---

## 1. Stakeholder analysis

| Stakeholder | Type | Needs | How the pipeline serves them |
|-------------|------|-------|------------------------------|
| DEPI evaluation panel | External | Working repo, docs, 15-min defense, clear roles | GitHub + this `docs/` pack + demo DAG and SQL |
| Group instructor / mentor | External | Checkpoints on DEPI dates, honest progress | Milestone uploads; leader communication |
| Team members (A–D) | Internal | Clear modules, no overlapping files, runnable local setup | Roles file + README |
| Market analyst (persona) | Internal / hypothetical | Trusted daily OHLCV + returns/MAs in SQL | Curated table + views + notebooks |
| Data engineer (persona) | Internal / hypothetical | Scheduled job, logs, no duplicate loads | Airflow + `pipeline_runs` + idempotent loader |
| API provider (Alpha Vantage) | External constraint | Respect rate limits and API key secrecy | yfinance for volume work; key in `.env` only |

---

## 2. Actors

| Actor | Description |
|-------|-------------|
| **Operator** | Starts/monitors the DAG (team member on demo day). |
| **Analyst** | Reads PostgreSQL / notebooks; does not call the API by hand. |
| **Developer** | Changes Python/SQL; runs pytest. |
| **Scheduler** | Airflow scheduler (system actor) at 18:00 America/New_York weekdays, after the 16:00 market close. |
| **Market Data API** | External system (Alpha Vantage or yfinance). |
| **PostgreSQL** | System of record. |

---

## 3. User stories

| ID | Story | Acceptance idea |
|----|--------|-----------------|
| US1 | As an **operator**, I want a one-click / scheduled DAG so I do not run five scripts by hand. | Airflow graph extract → validate → transform → load → quality_check turns green. |
| US2 | As an **analyst**, I want daily close and volume per symbol in a table. | `raw_market_data` has one row per `(symbol, trade_date)`. |
| US3 | As an **analyst**, I want daily return and 7/20/50-day MAs already computed. | `transformed_market_data` populated; sample SQL returns rows. |
| US4 | As a **developer**, I want retries on HTTP 429/5xx so a blip does not fail the night run. | Client retries up to 3 times with backoff. |
| US5 | As a **developer**, I want re-running today not to duplicate yesterday. | Second run inserts 0 duplicate keys. |
| US6 | As an **operator**, I want to see whether last night failed and why. | `pipeline_runs` has status + `error_message`. |
| US7 | As an **analyst**, I want only **new** days fetched after the first backfill. | Incremental watermark per symbol. |
| US8 | As an **evaluator**, I want SQL that uses window functions, not only Pandas. | ≥ 5 queries in `analytics.sql`. |
| US9 | As an **evaluator**, I want proof the data is not garbage. | Quality notebook: nulls, duplicates, completeness. |
| US10 | As a **developer**, I want secrets out of Git. | `.env` gitignored; `.env.example` committed. |

---

## 4. Use cases (brief)

### UC-01 Nightly incremental load

1. Scheduler triggers `financial_pipeline_dag`.
2. System reads last loaded date per symbol.
3. System calls API for missing dates.
4. System validates HTTP + payload during extraction.
5. System writes JSON files and the staging CSV.
6. System validates the staging CSV.
7. System cleans, calculates metrics, loads raw and transformed tables, and runs quality checks.
8. System records `pipeline_runs = success`.
**Exception:** API down after retries, or any symbol failing while others succeed → run `failed` (`ExtractionError`), error stored, and no staging/load occurs; partial success is never reported as success.

### UC-02 First-time historical backfill

Same flow with an empty watermark (full history within API limits / yfinance range).

### UC-03 Analyst ranking query

Analyst runs a CTE + `RANK() OVER (PARTITION BY symbol ORDER BY daily_return DESC)` on the last 90 days (see README sample).

### UC-04 Local quality inspection

Developer opens the data-quality notebook against PostgreSQL and exports figures for the report.

---

## 5. Functional requirements

| ID | Requirement | Priority |
|----|-------------|----------|
| FR1 | Fetch daily OHLCV for the configured symbol list | Must |
| FR2 | Support Alpha Vantage REST as the official API; yfinance as the development source | Must |
| FR3 | Validate HTTP status and required JSON fields before parse | Must |
| FR4 | Retry transient failures (max 3, exponential backoff) | Must |
| FR5 | Persist raw vendor JSON under `raw_data/` | Must |
| FR6 | Persist raw structured rows in `raw_market_data` | Must |
| FR7 | Clean: types, duplicate `(symbol, date)`, missing-price policy | Must |
| FR8 | Compute daily return, SMA 7/20/50, volume ratio, cumulative return, 20d volatility | Must |
| FR9 | Persist metrics in `transformed_market_data` | Must |
| FR10 | Incremental extract using last loaded date per symbol | Must |
| FR11 | Idempotent load (no duplicate business keys) | Must |
| FR12 | Log each run in `pipeline_runs` | Must |
| FR13 | Airflow DAG with five tasks and weekday 18:00 America/New_York schedule | Must |
| FR14 | ≥ 5 analytical SQL queries (windows + CTEs) and reusable views | Must |
| FR15 | Unit tests for client, cleaner, calculator | Must |
| FR16 | Data quality report + time-series charts | Must |
| FR17 | Configuration via environment variables (`.env.example`) | Must |
| FR18 | Central logging module used by pipeline stages | Should |
| FR19 | Docker Compose for app + Postgres | Optional |
| FR20 | MongoDB raw document store | Optional |

### 5.1 Acceptance criteria — functional requirements

Each criterion is written against the existing design in [08_system_analysis_and_design.md](./08_system_analysis_and_design.md) and [09_api_research.md](./09_api_research.md). A requirement is satisfied only when all of its criteria are met. The criteria do not change the requirement text above; where the current implementation does not meet a criterion, the gap is recorded in the traceability table in §9.

Verification methods used below: **Test** = automated pytest or equivalent repeatable check; **SQL query** = query run against `financial_db`; **Inspection** = source, configuration, or repository review; **Manual check** = documented operator step.

#### FR1 — Fetch daily OHLCV for the configured symbol list

- **FR1-AC1:** Given `SYMBOLS` (default `AAPL,MSFT,GOOGL,AMZN,META,TSLA,NVDA,JPM`), `extractor.run_extraction()` attempts a fetch for every configured ticker, regardless of whether an earlier ticker failed.
- **FR1-AC2:** A successful per-symbol fetch returns rows with the standardized columns `symbol`, `trade_date`, `open_price`, `high_price`, `low_price`, `close_price`, and `volume`; `symbol` is upper-case and `trade_date` is a timezone-naive UTC date.
- **FR1-AC3:** If all requested symbols return data without error, the combined extraction result is non-empty and contains at least one row for each symbol that returned data. Symbols that return an empty frame without error are logged as “No new rows” and omitted; symbols that raise an error are handled by FR3/FR4 and the failure policy in [08 §8](./08_system_analysis_and_design.md#8-error-handling-policy).

#### FR2 — Support Alpha Vantage REST as the official API; yfinance as the development source

- **FR2-AC1:** `DATA_SOURCE` is normalized for case and surrounding whitespace and accepts only `yfinance` and `alphavantage`. Any other value raises `ValueError` when settings are loaded and is converted to `APIClientError` if passed directly to `fetch_daily()`.
- **FR2-AC2:** With `DATA_SOURCE=alphavantage`, a non-placeholder `ALPHA_VANTAGE_API_KEY` causes a request to `https://www.alphavantage.co/query` with `function=TIME_SERIES_DAILY`, `symbol`, `outputsize`, `apikey`, and `datatype=json`. A missing or placeholder key raises `RuntimeError` before any HTTP request is sent.
- **FR2-AC3:** With `DATA_SOURCE=yfinance`, data is fetched without requiring an Alpha Vantage key. Both sources return the same standardized column set defined in FR1-AC2.

#### FR3 — Validate HTTP status and required JSON fields before parse

- **FR3-AC1:** `validate_http_response()` raises `APIClientError` for a non-200 HTTP status or an empty response body, and raises `PayloadValidationError` for a body that is not JSON or whose decoded JSON is empty.
- **FR3-AC2:** Alpha Vantage payloads containing `Error Message`, `Note`, or `Information`, missing `Time Series (Daily)`, a bar that is not an object, or a bar missing any of `1. open`, `2. high`, `3. low`, `4. close`, `5. volume` raise `PayloadValidationError` and do not return a DataFrame.
- **FR3-AC3:** A yfinance frame missing any of `Open`, `High`, `Low`, `Close`, or `Volume` raises `PayloadValidationError`; an empty yfinance download raises `APIClientError`.
- **FR3-AC4:** No invalid response or payload reaches staging, transformation, or the database as if it were valid OHLCV data.

#### FR4 — Retry transient failures (max 3, exponential backoff)

- **FR4-AC1:** `_retry_call()` makes at most `MAX_RETRIES` attempts (default `3`) when the wrapped call raises `requests.ConnectionError`, `requests.Timeout`, or `APIClientError` (including its `PayloadValidationError` subclass). Other exception types are not retried.
- **FR4-AC2:** After failed attempt *n* (where *n* < `MAX_RETRIES`), the client sleeps `RETRY_BASE_DELAY_SECONDS × 2^(n−1)` seconds. With defaults this is 1 second after attempt 1 and 2 seconds after attempt 2. No sleep occurs after the final attempt.
- **FR4-AC3:** If an attempt succeeds, its result is returned immediately. If all attempts fail, the client raises `APIClientError` containing the attempt count and the last error, and the caller records that symbol as failed.
- **FR4-AC4:** Each retry logs a warning containing the attempt number, maximum attempts, error text, and delay.

#### FR5 — Persist raw vendor JSON under `raw_data/`

- **FR5-AC1:** For Alpha Vantage, each response that passes `validate_http_response()` is written before parsing; for yfinance, each successful non-empty download is written. Both use `RAW_DATA_DIR` (default `raw_data/`) and the file name `<UPPERCASE_SYMBOL>_<YYYYMMDDTHHMMSSZ>.json`. The directory is created if it does not exist.
- **FR5-AC2:** The JSON file is valid JSON. Alpha Vantage files contain the vendor payload; yfinance files contain `{"source": "yfinance", "symbol": "<SYMBOL>", "bars": [...]}`.
- **FR5-AC3:** Files matching `raw_data/*.json` are excluded by `.gitignore` and are not committed.

#### FR6 — Persist raw structured rows in `raw_market_data`

- **FR6-AC1:** After a successful `load_task()` on a non-empty staging file, every staging row with a valid `(symbol, trade_date)` key has a corresponding row in `raw_market_data`.
- **FR6-AC2:** The stored columns `symbol`, `trade_date`, `open_price`, `high_price`, `low_price`, `close_price`, and `volume` match the staging values, and `loaded_at` is populated by the database default.
- **FR6-AC3:** A second load of the same business keys does not insert a second raw row; this is enforced by the unique constraint and `ON CONFLICT DO NOTHING` (see FR11).

#### FR7 — Clean: types, duplicate `(symbol, date)`, missing-price policy

- **FR7-AC1:** `clean_data()` renames supported source names (`Open`, `High`, `Low`, `Close`, `Volume`, `Date`, etc.) to canonical names, upper-cases and trims `symbol`, parses `trade_date` to a timezone-naive UTC datetime, numeric-casts prices and volume, and raises `ValueError` if a required column is missing.
- **FR7-AC2:** Rows are sorted by `symbol` and `trade_date`; duplicate `(symbol, trade_date)` pairs collapse to one row, keeping the last occurrence.
- **FR7-AC3:** Rows with a null/invalid `open_price`, `high_price`, `low_price`, `close_price`, `symbol`, or `trade_date` are dropped; prices are **not** forward-filled. Null volume becomes 0, negative volume is clipped to 0, and volume is stored as an integer. Rows with `high_price < low_price` are dropped.
- **FR7-AC4:** The transform stage applies `clean_data()` before metric calculation. The raw load path persists extractor-standardized staging rows without an additional cleaning call, so de-duplication and invalid-row dropping affect transformed metrics rather than `raw_market_data`.

#### FR8 — Compute daily return, SMA 7/20/50, volume ratio, cumulative return, 20d volatility

Metrics are calculated per symbol in ascending `trade_date` order.

- **FR8-AC1:** `daily_return = close_price.pct_change()`; the first row of each symbol has a null return.
- **FR8-AC2:** `ma_7`, `ma_20`, and `ma_50` are rolling means of `close_price` with windows 7, 20, and 50 and `min_periods` equal to the window; values are null until enough observations exist.
- **FR8-AC3:** `avg_volume_7d` is the 7-row rolling mean of `volume` with `min_periods=7`; `volume_ratio = volume / avg_volume_7d` using pandas division and is null when `avg_volume_7d` is null. The current code has no separate guard for an `avg_volume_7d` of zero.
- **FR8-AC4:** `cumulative_return = (1 + daily_return.fillna(0)).cumprod() − 1`, compounding from the first row of the supplied per-symbol history.
- **FR8-AC5:** `volatility_20d` is the 20-row rolling standard deviation of `daily_return` with `min_periods=20` and pandas' default sample standard deviation (`ddof=1`); it is null until 20 returns exist.
- **FR8-AC6:** Metrics for different symbols do not share rolling windows or cumulative state.

#### FR9 — Persist metrics in `transformed_market_data`

- **FR9-AC1:** When the transform output is non-empty, every metric row produced for a staging key has exactly one row in `transformed_market_data` with the same `(symbol, trade_date)`.
- **FR9-AC2:** The persisted columns `close_price`, `daily_return`, `ma_7`, `ma_20`, `ma_50`, `avg_volume_7d`, `volume_ratio`, `cumulative_return`, `volatility_20d`, and `max_drawdown` match the FR8 definitions. `max_drawdown` is nullable for warm-up rows, added by idempotent migration 003, and refreshed by the same `ON CONFLICT DO UPDATE` upsert as every other metric.
- **FR9-AC3:** Re-loading the same business keys updates the metric values with `ON CONFLICT DO UPDATE` and does not create duplicate keys.

#### FR10 — Incremental extract using last loaded date per symbol

- **FR10-AC1:** For a symbol whose maximum stored date is *D*, `incremental.next_start_date(symbol)` returns `D + 1 day` in ISO format. If no row exists, it returns `None` (full history).
- **FR10-AC2:** `run_extraction()` passes the watermark result as the `start` argument to `fetch_daily()` when `incremental=True` and no explicit start was supplied.
- **FR10-AC3:** Alpha Vantage results are filtered to `trade_date >= start` before being returned. yfinance receives `start` through its history/download call and relies on the provider to honor it; the code does not apply an additional post-filter to the yfinance frame.
- **FR10-AC4:** If the watermark query fails, extraction logs a warning and falls back to a full-history request for that symbol. An empty yfinance download is treated as a symbol failure (`APIClientError`), not as `NO_NEW_DATA`, consistent with [08 §8](./08_system_analysis_and_design.md#8-error-handling-policy).

#### FR11 — Idempotent load (no duplicate business keys)

- **FR11-AC1:** `raw_market_data` and `transformed_market_data` each have a unique constraint on `(symbol, trade_date)`.
- **FR11-AC2:** Running the same non-empty batch twice leaves the number of distinct business keys unchanged. The second raw load inserts 0 new rows; the transformed upsert may update existing rows but creates no duplicate keys.
- **FR11-AC3:** After loading, `SELECT COUNT(*) FROM (SELECT symbol, trade_date FROM raw_market_data GROUP BY symbol, trade_date HAVING COUNT(*) > 1) d` returns 0.

#### FR12 — Log each run in `pipeline_runs`

- **FR12-AC1:** On the CLI path (`run_pipeline(record_run=True)`), one `pipeline_runs` row is inserted with `status='running'` before extraction, and the same row is updated to `success` or `failed` after the run.
- **FR12-AC2:** For a successful non-empty CLI run, `duration_seconds` is the measured wall time, `rows_inserted` is the raw insert count returned by `load_task()`, and `symbols_processed` is the `COUNT(DISTINCT symbol)` returned by `run_quality_checks()` at the end of the run (not only symbols fetched that night).
- **FR12-AC3:** A `NO_NEW_DATA` run is recorded as `success` with `symbols_processed=0` and `rows_inserted=0`. A failed run stores `status='failed'` and a non-empty `error_message` containing the exception text. If the initial audit insert fails, the pipeline logs a warning and continues without a run row.
- **FR12-AC4:** Airflow-triggered runs are also audited. `extract_task()` creates the `pipeline_runs` row and pushes its id/start time through XCom; `quality_check_task()` closes it as `success`, and the DAG's failure/retry callbacks close failed attempts. This was exercised on 4 Dec 2026 (Airflow runs `id=5` and `id=6` in `pipeline_runs`).

#### FR13 — Airflow DAG with five tasks and weekday 18:00 America/New_York schedule

- **FR13-AC1:** `dags/financial_pipeline_dag.py` defines a DAG with `dag_id="financial_pipeline_dag"`, `schedule="0 18 * * 1-5"` evaluated in `America/New_York`, `start_date=pendulum.datetime(2026, 10, 26, tz=America/New_York)`, `catchup=False`, and `max_active_runs=1`.
- **FR13-AC2:** The DAG contains exactly five `PythonOperator` tasks with IDs `extract`, `validate`, `transform`, `load`, and `quality_check`, wired as `extract >> validate >> transform >> load >> quality_check`.
- **FR13-AC3:** Verified on 4 Dec 2026: the DAG imported without error and appeared in a real Airflow 2.8.1 UI; both a scheduled run and a manual run completed `success`. Screenshots are in `docs/screenshots/airflow_*.png`.

#### FR14 — ≥ 5 analytical SQL queries (windows + CTEs) and reusable views

- **FR14-AC1:** `database/analytics.sql` contains at least five top-level `SELECT` statements, each executable against `financial_db` after `schema.sql` has been applied.
- **FR14-AC2:** At least five queries use a window function (`RANK`, `LAG`, `LEAD`, `AVG() OVER`, or `ROW_NUMBER`); at least one query uses a common table expression. All referenced tables and columns exist in the schema.
- **FR14-AC3:** `database/views.sql` creates reusable views after `schema.sql`; the current views are `v_latest_prices`, `v_top_gainers`, and `v_volume_spikes`, and each can be queried successfully against a populated database.

#### FR15 — Unit tests for client, cleaner, calculator

- **FR15-AC1:** `tests/test_api_client.py`, `tests/test_cleaner.py`, and `tests/test_calculator.py` exist and each contains at least one test of its module.
- **FR15-AC2:** `pytest tests/ -v` exits with status 0 and reports no failures or errors. The suite does not require a live database or network access.
- **FR15-AC3:** The tests cover, at minimum: HTTP/payload rejection and Alpha Vantage parsing; duplicate removal and invalid-price dropping; daily return and the full-window requirement for MA 7/20/50.

#### FR16 — Data quality report + time-series charts

- **FR16-AC1:** `notebooks/01_data_quality_report.ipynb` exists, executes against a populated `financial_db` without manual data editing, and has embedded outputs; the same evidence is exported to `docs/Data_Quality_Report.md` and `docs/Data_Quality_Report.pdf`.
- **FR16-AC2:** The data-quality report shows row counts, OHLC null counts/rates, duplicate `(symbol, trade_date)` counts, per-symbol coverage/completeness, orphan transformed rows, and a `pipeline_runs` summary.
- **FR16-AC3:** The time-series output includes, per configured symbol, a price chart with MA 7/20/50, a volume or volume-ratio chart, and a daily/cumulative return chart. At least one chart is exported as an image for the report.
- **FR16-AC4:** Charts are generated from PostgreSQL query results, not from hard-coded sample values.

#### FR17 — Configuration via environment variables (`.env.example`)

- **FR17-AC1:** Settings are read from environment variables, with `.env` loaded from the project root. Supported variables include `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `ALPHA_VANTAGE_API_KEY`, `DATA_SOURCE`, `SYMBOLS`, `RAW_DATA_DIR`, `ALPHA_VANTAGE_OUTPUT_SIZE`, `LOG_LEVEL`, `HTTP_TIMEOUT_SECONDS`, `MAX_RETRIES`, and `RETRY_BASE_DELAY_SECONDS`.
- **FR17-AC2:** `.env.example` is committed, contains the operator-facing variables needed to run the pipeline with placeholder values, and contains no real credentials.
- **FR17-AC3:** `.env` is excluded by `.gitignore` and is not tracked by Git.
- **FR17-AC4:** Invalid configuration — unsupported `DATA_SOURCE`, non-integer or out-of-range `DB_PORT`, non-positive `HTTP_TIMEOUT_SECONDS`, negative `MAX_RETRIES` or `RETRY_BASE_DELAY_SECONDS`, placeholder `DB_PASSWORD`, or missing/placeholder `ALPHA_VANTAGE_API_KEY` for Alpha Vantage — produces a clear `ValueError` or `RuntimeError` rather than a silent fallback. `RETRY_BASE_DELAY_SECONDS` has a code default and is not currently listed in `.env.example`.

#### FR18 — Central logging module used by pipeline stages

- **FR18-AC1:** `utils/logger.py:get_logger()` returns a logger in the `financial_pipeline` hierarchy and attaches exactly one stdout handler and one file handler (`logs/pipeline.log`) on first use; repeated calls do not duplicate handlers.
- **FR18-AC2:** `LOG_LEVEL` (default `INFO`) controls the logger level, and log lines include timestamp, level, logger name, and message.
- **FR18-AC3:** Ingestion, transform, database, and pipeline modules use `get_logger()` rather than `print()` or ad-hoc logger configuration.
- **FR18-AC4:** Stage logs at `INFO` include row/symbol counts, and failures log at `ERROR` with exception text. Airflow captures the same stdout in its task logs.

#### FR19 — Docker Compose for app + Postgres (optional)

- **FR19-AC1:** If implemented, `docker compose up` starts a PostgreSQL 15 service and a pipeline service, with database readiness checked before the pipeline runs.
- **FR19-AC2:** The pipeline service connects to the Compose database using environment variables, applies `schema.sql` and `views.sql`, and completes `python pipeline.py` without changing application code.
- **FR19-AC3:** README documents the Docker setup and credentials are supplied through `.env`, not committed in Compose files.
- **FR19-AC4:** Optional item. The delivered deployment is the native Python + PostgreSQL + Airflow path documented in [15_deployment.md](./15_deployment.md); Docker Compose is retained as an optional alternative and is not part of the must-have acceptance gate.

#### FR20 — MongoDB raw document store (optional)

- **FR20-A:** Optional item. The delivered pipeline retains every vendor JSON payload under `raw_data/` and every structured bar in `raw_market_data`, which covers the raw-document retention need. MongoDB is not selected for this deployment and is not part of the must-have acceptance gate.

---

## 6. Non-functional requirements

| ID | Category | Requirement |
|----|----------|-------------|
| NFR1 | Reliability | DAG retries (`retries=3`, 5-minute delay); failed runs visible in UI and `pipeline_runs`. |
| NFR2 | Data integrity | Unique `(symbol, trade_date)`; transformed row implies raw row. |
| NFR3 | Security | No secrets in Git; DB user is least-privilege for local student use. |
| NFR4 | Performance | Incremental weekday run for 8 symbols completes in < 10 minutes locally (see KPIs). Respect API quotas. |
| NFR5 | Maintainability | Modular packages (`ingestion`, `transform`, `database`, `dags`); docstrings; README setup. |
| NFR6 | Reproducibility | Python 3.10+, pinned `requirements.txt`, schema scripts. |
| NFR7 | Observability | Logs at INFO for counts; ERROR with exception text; Airflow task logs. |
| NFR8 | Usability | Operator uses Airflow UI + pgAdmin/psql + Jupyter; no custom web app required. |
| NFR9 | Portability | Linux/macOS/Windows documented; paths via config, not hardcoded user homes. |
| NFR10 | Compliance (academic) | Fixed GitHub URL; role split visible in docs and presentation. |

### 6.1 Acceptance criteria — non-functional requirements

#### NFR1 — Reliability — DAG retries (`retries=3`, 5-minute delay); failed runs visible in UI and `pipeline_runs`

- **NFR1-AC1:** The DAG's `default_args` set `retries=3`, `retry_delay=timedelta(minutes=5)`, and `depends_on_past=False`; these settings apply to all five tasks.
- **NFR1-AC2:** A task that raises is retried at most three times. A final failure is visible as a failed task in the Airflow UI and in Airflow task logs.
- **NFR1-AC3:** A CLI run that raises records `status='failed'` and the exception text in `pipeline_runs`; a `NO_NEW_DATA` run records `status='success'` with zero rows as specified in FR12.
- **NFR1-AC4:** “Failed runs visible in UI **and** `pipeline_runs`” is met: Airflow shows task/run state, and Airflow-triggered executions create/close their own `pipeline_runs` row via XCom and the failure/retry callbacks. CLI runs continue to write `pipeline_runs` directly.

#### NFR2 — Data integrity — Unique `(symbol, trade_date)`; transformed row implies raw row

- **NFR2-AC1:** The schema enforces `UNIQUE (symbol, trade_date)` on both fact tables, `volume >= 0`, and `high_price >= low_price` on raw rows.
- **NFR2-AC2:** `run_quality_checks()` raises `ValueError` when the duplicate raw-key count is greater than 0 or the orphan transformed-row count is greater than 0; it returns the counts when both are 0.
- **NFR2-AC3:** After a successful quality check, these queries return 0:
  - `SELECT COUNT(*) FROM (SELECT symbol, trade_date FROM raw_market_data GROUP BY symbol, trade_date HAVING COUNT(*) > 1) d;`
  - `SELECT COUNT(*) FROM transformed_market_data t LEFT JOIN raw_market_data r ON r.symbol = t.symbol AND r.trade_date = t.trade_date WHERE r.id IS NULL;`
- **NFR2-AC4:** Raw rows are loaded before transformed rows. Detection happens after load; a failed quality check does not roll back rows already committed (documented limitation in [08 §8](./08_system_analysis_and_design.md#8-error-handling-policy)).

#### NFR3 — Security — No secrets in Git; DB user is least-privilege for local student use

- **NFR3-AC1:** `git ls-files` contains no `.env`, API key, database password, private key, or PEM file. `.env` is matched by `.gitignore`, and `.env.example` contains placeholders only.
- **NFR3-AC2:** Automated tests confirm that a configured Alpha Vantage key is not printed in logs or error messages, and that placeholder/empty database passwords are rejected without echoing the password.
- **NFR3-AC3:** The local student deployment uses the existing PostgreSQL account from `.env`; the shared-server deployment path in [15_deployment.md](./15_deployment.md) defines a dedicated `pipeline_app` role with only the privileges required for the three tables (no `SUPERUSER`, `CREATEDB`, or `CREATEROLE`). Secrets never enter Git; `.env` is ignored and `chmod 600` is documented.

#### NFR4 — Performance — Incremental weekday run for 8 symbols completes in < 10 minutes locally; respect API quotas

- **NFR4-AC1:** On a recorded reference machine, an incremental weekday run for the 8 default symbols completes extract → validate → transform → load → quality_check in less than 600 seconds, measured by `pipeline_runs.duration_seconds` or by the CLI wall-clock result. The evidence must record the date, hardware, data source, and whether the run was a first backfill or incremental.
- **NFR4-AC2:** For `DATA_SOURCE=alphavantage`, a full refresh of 8 symbols with `outputsize=compact` sends at most 8 successful requests when no retries occur; each symbol is limited to at most `MAX_RETRIES` attempts by FR4. The total Alpha Vantage requests in a calendar day must remain at or below the free-tier limit of 25.
- **NFR4-AC3:** The default development configuration uses `DATA_SOURCE=yfinance`, which consumes no Alpha Vantage quota. Alpha Vantage is used only for the official API demonstration or a limited symbol set.
- **NFR4-AC4:** The reference host is an AMD Ryzen 5 5500 (6 cores / 12 threads) with 15 GB RAM, running Linux and PostgreSQL 15. Measured incremental run: **208 rows in 12.49 s** (`pipeline_runs id=4`); full backfill: **2,008 rows in 15.40 s** (`id=2`). The default development source is yfinance (no Alpha Vantage quota); Alpha Vantage use is an operator procedure with at most eight symbol requests per compact refresh.

#### NFR5 — Maintainability — Modular packages (`ingestion`, `transform`, `database`, `dags`); docstrings; README setup

- **NFR5-AC1:** The repository contains the packages `ingestion/`, `transform/`, `database/`, `dags/`, `config/`, and `utils/`, and each module has a single documented responsibility matching [08 §9](./08_system_analysis_and_design.md#9-component--class-view).
- **NFR5-AC2:** Public modules, functions, and classes have docstrings describing purpose and important behavior. Pipeline orchestration lives in `pipeline.py`; stage logic is not duplicated across the DAG and modules.
- **NFR5-AC3:** `README.md` documents project structure, setup, environment configuration, database schema, manual run command, and test command.

#### NFR6 — Reproducibility — Python 3.10+, pinned `requirements.txt`, schema scripts

- **NFR6-AC1:** `README.md` states Python 3.10+ and gives commands for virtual environment creation, dependency installation, database creation, and schema/views application.
- **NFR6-AC2:** `requirements.txt` pins the core runtime dependencies to exact versions (`pandas`, `numpy`, `requests`, `python-dotenv`, `SQLAlchemy`, `psycopg2-binary`, `apache-airflow`, `pytest`), and `database/schema.sql` plus `database/views.sql` are present and applied in that order.
- **NFR6-AC3:** A fresh clone can import `config.settings` and run the unit tests without a database connection; a documented setup dry run can create `financial_db` and execute `python pipeline.py`. Any deviation found during the dry run must be corrected in the README, not worked around silently.

#### NFR7 — Observability — Logs at INFO for counts; ERROR with exception text; Airflow task logs

- **NFR7-AC1:** Every pipeline stage logs through `utils/logger.py`. `INFO` records include row counts, symbol counts, and stage transitions; `ERROR` records include the exception message for failed symbols or stages.
- **NFR7-AC2:** Logs are written to stdout and to `logs/pipeline.log` in a timestamped `timestamp | level | logger | message` format, controlled by `LOG_LEVEL`.
- **NFR7-AC3:** Airflow task logs contain the same stage output for each task attempt. `pipeline_runs.error_message` holds the exception text for failed CLI runs.

#### NFR8 — Usability — Operator uses Airflow UI + pgAdmin/psql + Jupyter; no custom web app required

- **NFR8-AC1:** There is no custom web or mobile application in the repository; operator surfaces are the Airflow UI, `psql`/pgAdmin, and Jupyter.
- **NFR8-AC2:** README explains how to start Airflow (project instance on `localhost:8081`; the generic Docker instance uses 8080), run `psql`/apply SQL, and run tests. The DAG can be triggered and monitored from the Airflow UI, and analysts can run the SQL in `database/analytics.sql`.
- **NFR8-AC3:** The executed Jupyter notebook for quality inspection and charting opens against `financial_db`; the live dashboard is an additional read-only surface and does not replace the notebook.

#### NFR9 — Portability — Linux/macOS/Windows documented; paths via config, not hardcoded user homes

- **NFR9-AC1:** `README.md` documents virtual-environment activation for Linux/macOS and Windows.
- **NFR9-AC2:** Paths are derived with `pathlib` from `PROJECT_ROOT` or from environment variables (`RAW_DATA_DIR`); no source file hard-codes `/home/<user>`, `C:\Users\<user>`, or another absolute user home.
- **NFR9-AC3:** Database location, port, name, user, and password come from `DB_*` environment variables, and data-source/symbol configuration comes from environment variables with documented defaults.

#### NFR10 — Compliance (academic) — Fixed GitHub URL; role split visible in docs and presentation

- **NFR10-AC1:** The repository has one fixed GitHub remote (`git remote -v` shows the project origin) and the documentation instructs the team not to recreate or rename the repository.
- **NFR10-AC2:** The team table in `README.md` and [03_task_assignment_and_roles.md](./03_task_assignment_and_roles.md) lists all four members, their student IDs, and their roles; the RACI table shows accountability by work item.
- **NFR10-AC3:** The final presentation deck is in the repository root and the technical walkthrough covers each member's module, consistent with the KPI of ≤ 3 minutes per member.
- **NFR10-AC4:** The README clone command uses the actual repository URL; no placeholder remains.

---

## 7. Constraints and assumptions

- US equity **daily** bars only; no intraday.
- Free-tier APIs; development must not depend on paid keys.
- Team of four; local or single shared Postgres, not a cloud production account.
- Evaluation is a 15-minute presentation + GitHub + ZIP, not 24/7 hosting.
- Column names in the database follow the README schema (`open_price`, `trade_date`, …).

---

## 8. Traceability (story → requirement)

| Stories | Requirements |
|---------|----------------|
| US1 | FR13 |
| US2 | FR1, FR6 |
| US3 | FR8, FR9 |
| US4 | FR3, FR4 |
| US5, US7 | FR10, FR11 |
| US6 | FR12, NFR1, NFR7 |
| US8 | FR14 |
| US9 | FR15, FR16 |
| US10 | FR17, NFR3 |

---

## 9. Requirements traceability

**Status:** every must-have requirement is implemented and verified against the delivered artifacts.
Two optional items (FR19 Docker Compose, FR20 MongoDB) were **not selected** for the single-host
deployment; their underlying needs are covered by the documented native deployment and the raw JSON
+ `raw_market_data` store. They are retained below for completeness and are outside the must-have
acceptance gate.

| Requirement ID | Requirement title | Verification method | Status |
|---|---|---|---|
| FR1 | Fetch daily OHLCV for the configured symbol list | Tests (`test_extraction_pipeline_failure`, `test_extractor_calendar`) + live DB | Implemented |
| FR2 | Alpha Vantage REST + yfinance development source | Tests (`test_api_client`, `test_config_validation`) + live fetch | Implemented |
| FR3 | Validate HTTP status and required JSON fields | Tests (`test_api_client`) | Implemented |
| FR4 | Retry transient failures (max 3, backoff) | Tests (`test_api_client`, `test_extraction_pipeline_failure`) | Implemented |
| FR5 | Persist raw vendor JSON under `raw_data/` | Filesystem check + `save_raw_json` tests | Implemented |
| FR6 | Persist raw rows in `raw_market_data` | Live DB: 2,216 rows | Implemented |
| FR7 | Clean types, duplicates, missing-price policy | Tests (`test_cleaner`) + live integrity checks | Implemented |
| FR8 | Daily return, SMA 7/20/50, volume, cumulative return, volatility, drawdown | Tests (`test_calculator`, `test_staged_metrics`) + live DB | Implemented |
| FR9 | Persist metrics in `transformed_market_data` | Live DB: 2,216 rows, 0 unexpected NULLs | Implemented |
| FR10 | Incremental extract using per-symbol watermark | Tests (`test_incremental`) + `pipeline_runs id=4` | Implemented |
| FR11 | Idempotent load (no duplicate business keys) | Tests (`test_db_hardening`) + 0 duplicate keys | Implemented |
| FR12 | Log each run in `pipeline_runs` | Tests + live audit rows id=1–6 (CLI and Airflow) | Implemented |
| FR13 | Airflow DAG, five tasks, weekdays 18:00 America/New_York | Test (`test_airflow_dag`) + two successful Airflow runs + screenshots | Implemented |
| FR14 | Analytical SQL queries and reusable views | `scripts/run_analytics.py`; 10 queries + 4 views executed | Implemented |
| FR15 | Automated tests for client, cleaner, calculator | `pytest -q` → 147 passed, 0 failed, 0 skipped | Implemented |
| FR16 | Data-quality report + time-series charts | `docs/Data_Quality_Report.md` + PDF + 7 charts + executed notebook | Implemented |
| FR17 | Configuration via environment variables | Tests (`test_config_validation`); `.env` ignored; `.env.example` tracked | Implemented |
| FR18 | Central logging used by all stages | `utils/logger.py`, `logs/pipeline.log`, Airflow task logs | Implemented |
| FR19 | Docker Compose for app + PostgreSQL (optional) | Native deployment documented in `docs/15_deployment.md`; Compose not selected | Optional (not selected) |
| FR20 | MongoDB raw document store (optional) | Raw JSON retained in `raw_data/` and structured rows in `raw_market_data`; MongoDB not selected | Optional (not selected) |
| NFR1 | Reliability: retries + failed runs visible in UI and `pipeline_runs` | Test (`test_airflow_dag`) + audit rows + screenshots | Implemented |
| NFR2 | Data integrity: unique keys, transformed implies raw | Tests (`test_db_hardening`) + live checks (0 duplicates/orphans/mismatches) | Implemented |
| NFR3 | Security: no secrets in Git; least-privilege deployment | `git check-ignore .env`, secret tests, dedicated role documented in `docs/15` | Implemented |
| NFR4 | Incremental run < 10 minutes; respect API quotas | 208 rows in 12.49 s (`id=4`); 2,008 rows in 15.40 s (`id=2`); yfinance default | Implemented |
| NFR5 | Maintainability: modular packages, docstrings, README | Repository inspection + rewritten README | Implemented |
| NFR6 | Reproducibility: Python 3.10, pinned requirements, schema scripts | `requirements.txt`, `database/init_db.py`, fresh setup documented | Implemented |
| NFR7 | Observability: INFO counts, ERROR details, Airflow logs | Logger inspection + `logs/pipeline.log` + task logs | Implemented |
| NFR8 | Usability: Airflow + psql + Jupyter | Executed notebook, SQL results, Airflow UI, user manual | Implemented |
| NFR9 | Portability: Linux/macOS/Windows documented; paths via config | README + `config/settings.py` + WSL2 instructions | Implemented |
| NFR10 | Compliance: fixed GitHub URL, roles visible, presentation | `git remote -v`, team tables, PPTX + walkthrough | Implemented |

### 9.1 Implementation status summary

| Status | Count | Requirements |
|---|---:|---|
| Implemented | 28 | FR1–FR18, NFR1–NFR10 |
| Optional (not selected) | 2 | FR19, FR20 |
| **Total** | **30** | |

### 9.2 Verification evidence (4 December 2026)

| Evidence | Result |
|---|---|
| Test suite | **147 passed, 0 failed, 0 skipped** in 13.67 s (final re-run) |
| Database | 2,216 raw / 2,216 transformed bars, 2025-10-28 → 2026-12-03, 277 XNYS sessions |
| Coverage | 100% per symbol; 0 duplicate keys; 0 OHLC violations; 0 orphan/mismatched rows |
| Freshness | 0 XNYS sessions behind the last completed session (2026-12-03) |
| Pipeline runs | 6 rows: 5 success, 1 stale run closed as failed; 2,216 rows loaded by runs #2 and #4 |
| Airflow | Two successful DAG runs; real screenshots in `docs/screenshots/` |
| Notebook | `notebooks/01_data_quality_report.ipynb` executed, 14 code cells, 5 charts, 0 errors |
| Analytical SQL | 10 queries executed; CSV + Markdown results in `docs/` |
| Security | `.env` gitignored; no tracked secrets; placeholder validation tests pass |

### 9.3 Source inspection used for this review

- `pipeline.py`, `ingestion/`, `transform/`, `database/`, `dags/`, `config/settings.py`, `utils/logger.py`.
- `README.md`, `docs/08_system_analysis_and_design.md`, `docs/09_api_research.md`,
  `docs/10_live_dashboard.md`, `docs/11_concept_vs_code_gaps.md`.
- Live SQL: row counts, duplicate/orphan/mismatch queries, `pipeline_runs`, `v_data_freshness`.
