# Testing and QA

**Project:** Automated Financial Market Data Pipeline  
**Test framework:** pytest 7.4.3  
**Last full run:** 4 December 2026  
**Result:** **147 passed, 0 failed, 0 skipped** (1 third-party deprecation warning)

---

## 1. Test strategy

The suite is layered so a failure points to the smallest responsible component:

| Layer | What is exercised | External dependency |
|---|---|---|
| Unit | HTTP payload validation, retries, calendar logic, cleaning, metric formulas | None |
| Integration | PostgreSQL constraints, idempotent upserts, transaction rollback, audit helpers | Real `financial_db` |
| Contract | Staged metrics against full-history metrics; Airflow task names and order | None |
| Application | Live dashboard JSON API, SSE change detection, HTTP status codes, traversal rejection | Local HTTP server; optionally PostgreSQL |
| Manual / E2E | Real Airflow run, real database load, dashboard capture, notebook execution, SQL results | PostgreSQL + Airflow + browser |

Tests that need PostgreSQL use the project's `.env` connection and **skip only when the database is
unreachable**. The recorded run below has **0 skipped**, so the database tests executed against the
real schema.

```bash
.venv/bin/python -m pytest -q
```

Recorded output:

```text
147 passed, 1 warning in 13.67s
```

The warning is Airflow/Pendulum's `__version__` deprecation notice (`pendulum` 3.x); it is emitted by
a third-party package and does not affect a test result.

---

## 2. Exact test inventory

| Test module | Tests | Focus |
|---|---:|---|
| `tests/test_airflow_dag.py` | 18 | DAG id, five tasks and order, schedule `0 18 * * 1-5`, New York timezone, retries, callbacks, docs |
| `tests/test_api_client.py` | 5 | HTTP status/body validation, Alpha Vantage payload parsing, raw JSON persistence |
| `tests/test_calculator.py` | 3 | Daily return, moving averages, volume ratio, volatility, max drawdown |
| `tests/test_cleaner.py` | 3 | Column normalization, invalid-row removal, duplicate handling, volume casting |
| `tests/test_config_validation.py` | 19 | Data-source values, integer/float validation, example secrets, database URL encoding |
| `tests/test_db_hardening.py` | 14 | Unique keys, checks, idempotent load, transaction atomicity, NaN-to-NULL, migrations |
| `tests/test_extraction_pipeline_failure.py` | 6 | Partial symbol failure, no-new-data sentinel, failed-run audit, stale staging cleanup |
| `tests/test_extractor_calendar.py` | 12 | Incremental start dates, XNYS gating, per-symbol error isolation |
| `tests/test_incremental.py` | 11 | Watermark resolution, empty history, duplicate dates, symbol filtering |
| `tests/test_live_app.py` | 21 | API shape, validation, SSE events, caching, outage/recovery, path traversal, real DB reads |
| `tests/test_market_calendar.py` | 28 | XNYS sessions, holidays, weekends, previous/next session, timezone behavior |
| `tests/test_staged_metrics.py` | 7 | Staging-only backfill, history + staging merge, metrics parity, removed-row rejection |
| **Total** | **147** | |

Re-generate the inventory:

```bash
.venv/bin/python -m pytest --collect-only -q
```

---

## 3. What each layer proves

### Unit and contract tests

- **API resilience:** non-200 responses, empty/invalid JSON, malformed Alpha Vantage bars, and
  yfinance schema errors raise the documented exception instead of reaching the database.
- **Retry policy:** transient connection/timeout/API errors retry with exponential backoff; the
  final failure carries the attempt count and last error.
- **Calendar correctness:** weekends and US market holidays are excluded; the 18:00
  `America/New_York` schedule is asserted from the DAG object, not from documentation.
- **Cleaning policy:** rows with missing/invalid OHLCV are dropped (never forward-filled); volume is
  clipped to a non-negative integer; duplicate `(symbol, trade_date)` keys keep the staging row.
- **Metric parity:** metrics computed for a staging batch match the same rows recomputed from full
  history, including `max_drawdown`.

### PostgreSQL integration tests

- `UNIQUE (symbol, trade_date)` prevents duplicate raw and transformed bars.
- A second load inserts zero raw rows and still refreshes metrics.
- Raw and transformed writes commit or roll back together.
- NaN/infinity become SQL `NULL`, never the PostgreSQL numeric `NaN`.
- Quality helpers detect duplicate keys, null closes, invalid OHLC, orphan rows, and close
  mismatches.
- Audit helpers create `running`, finish `success`/`failed`, and close stale runs.

### Live dashboard tests

- JSON endpoints return the documented shape and reject invalid symbols/limits with 400.
- Static-file traversal returns 404; unknown routes return 404; a database outage returns 503.
- SSE emits one `update` per fingerprint change, one `down` event per outage, and recovers once.
- Dashboard reads never change the data fingerprint.

---

## 4. End-to-end evidence

| Evidence | Result |
|---|---|
| Full-history load (`pipeline_runs` #2) | 2,008 rows, success, 15.40 s |
| Incremental load through 2026-12-03 (`pipeline_runs` #4) | 208 rows, success, 12.49 s |
| No-new-data runs (#3, #5, #6) | Success with 0 rows inserted |
| Airflow 2.8.1 | Scheduled and manual DAG runs both succeeded; screenshots in `docs/screenshots/` |
| Database | 2,216 raw / 2,216 transformed rows; 100% coverage; 0 duplicate/OHLC/orphan/mismatch |
| Notebook | `01_data_quality_report.ipynb` executed; 14 code cells, 5 charts, 0 errors |
| Analytical SQL | 10 queries executed; results in `docs/Analytical_SQL_Results.md` + CSV |
| Dashboard | Captured against the real database; light, dark, and mobile screenshots |
| Report | `Data_Quality_Report.md` + 10-page standalone PDF generated from the DB |

The final Project_Documentation.pdf includes the full Data Quality Report.

---

## 5. Requirements coverage

| Requirement group | Verified by |
|---|---|
| FR1–FR5 extraction, validation, retries, raw JSON | `test_api_client`, `test_extractor_calendar`, `test_extraction_pipeline_failure` |
| FR6–FR9 cleaning, metrics, transformed storage | `test_cleaner`, `test_calculator`, `test_staged_metrics`, `test_db_hardening` |
| FR10–FR12 incremental load, idempotency, audit | `test_incremental`, `test_db_hardening`, `test_extraction_pipeline_failure` |
| FR13 Airflow schedule and task graph | `test_airflow_dag` + real Airflow screenshots |
| FR14 analytical SQL and views | `scripts/run_analytics.py` + `docs/Analytical_SQL_Results.md` |
| FR15 test suite | This document |
| FR16 quality report and time-series charts | `docs/Data_Quality_Report.md`, notebook, seven charts |
| FR17 environment configuration | `test_config_validation`, `.env.example`, `git check-ignore .env` |
| FR18 logging | `utils/logger.py`, `logs/pipeline.log`, Airflow task logs |
| NFR1 reliability | retry tests + `pipeline_runs` failure/stale handling |
| NFR2 integrity | `test_db_hardening` + live integrity checks |
| NFR3 security | no tracked `.env`/keys; credential validation tests |
| NFR4 performance | 12.49 s incremental run, far below the 10-minute target |
| NFR5–NFR10 maintainability, reproducibility, observability, usability, portability | README, docs 14/15, real runs on the documented commands |

---

## 6. QA sign-off

- No failing or skipped tests in the recorded full run.
- No open data-quality defect: the one legacy metric gap (2026-10-27, eight rows) was repaired and
  verified; remaining NULLs are the documented warm-up windows.
- All acceptance evidence is reproducible from the commands in
  [`14_user_manual.md`](./14_user_manual.md) and the top-level README.

**Signed off:** 4 December 2026.
