# Bonus feature — Live dashboard (`live/`)

**Status:** implemented (bonus, beyond the concept PDF's scope) · **Added:** 3 Dec 2026
**Run:** `python -m live.server` → <http://127.0.0.1:8050>

![Live dashboard (light)](./screenshots/live_dashboard.png)

![Live dashboard (mobile)](./screenshots/live_dashboard_mobile.png)

> Captured on 4 Dec 2026 from `python -m live.server` connected to the real PostgreSQL
> `financial_db`: 8 symbols, 2,216 bars, latest session 2026-12-03. The pipeline run that loaded
> the new window is `pipeline_runs id=4` (208 rows, 12.5 s); the later Airflow-triggered runs
> `id=5` and `id=6` are recorded as successful no-new-data runs. The dark-mode capture is
> `live_dashboard_dark.png`.

## 1. Why this feature

The concept PDF (project 2, *Automated Financial Market Data Pipeline*) asks for a
**time-series visualization** and a **data-quality report** among the expected deliverables.
`docs/07_requirements_gathering.md` §9 records FR16 (data-quality report + time-series charts)
as *Not Implemented* because `notebooks/` is empty. The live dashboard covers the
time-series visualization part of FR16, and shows the quality checks as a live panel. It also adds
something a notebook cannot: it **updates by itself** while the pipeline runs.

It does **not** replace the planned Jupyter notebooks. FR16-AC1 names
`notebooks/data_quality_report.ipynb` and `notebooks/market_analysis.ipynb`, and those still don't exist.

## 2. What it shows

| Panel | Source (read-only) |
|---|---|
| Summary tiles: symbols, bars, latest session, last run, quality | `data_version()`, `v_data_freshness`, `pipeline_runs`, `run_quality_checks()` |
| Close + MA 7/20/50, volume, daily return (one symbol, 1M–All) | `transformed_market_data` ⋈ `raw_market_data` |
| Latest session movers | `v_top_gainers` |
| Pipeline runs (status, rows, duration, error on hover) | `pipeline_runs` |
| Data freshness (days behind, flagged > 3) | `v_data_freshness` |
| Volume spikes (≥ 1.5× 7-day average) | `v_volume_spikes` |
| Quality checks | `transform/quality.py::run_quality_checks` (the same function the DAG's `quality_check` task calls) |

## 3. How "live" works

```
Airflow / python pipeline.py ──writes──▶ PostgreSQL ◀──SELECT only── live/queries.py
                                                                         │
                       browser ◀── SSE "update" ── live/server.py ◀──────┘
                       (EventSource /api/events)   polls data_version() every LIVE_POLL_SECONDS
```

`data_version()` makes one cheap query that returns a fingerprint: the transformed row count, the latest
`trade_date`, the latest `loaded_at`, and the latest `pipeline_runs` id/status/end_time. The fingerprint
changes when a run **starts** (status `running`), **finishes**, or **loads/re-upserts bars**.
When it changes, the server pushes an `update` event and every open tab refetches. A toast
reports the result, for example "Run #4 finished: 8 new bars loaded in 7.3s". If PostgreSQL goes down, the
server sends one `status: down` event and the page shows a banner. Both recover automatically.

## 4. Endpoints

| Path | Returns |
|---|---|
| `GET /` | the single-page UI (`live/static/`) |
| `GET /api/overview` | every panel in one JSON document |
| `GET /api/series?symbol=AAPL&days=180` | daily rows for one symbol (`days` 1–3650) |
| `GET /api/runs?limit=15` | newest `pipeline_runs` rows (`limit` 1–200) |
| `GET /api/version` | the change fingerprint |
| `GET /api/events` | Server-Sent Events stream (`update`, `status`, keep-alive comments) |
| `GET /healthz` | 200 when PostgreSQL answers, 503 otherwise |

## 5. Design decisions

| Decision | Reason |
|---|---|
| **Zero new dependencies** (stdlib `http.server`, hand-drawn SVG charts) | `requirements.txt` is pinned around Airflow 2.8.1 (SQLAlchemy 1.4, pandas 2.1.4). Flask/Dash/Streamlit would add their own pins. Also, `plotly` is listed in `requirements.txt` but is not installed in the project's `.venv`. With no CDN, the demo works offline. |
| **Read-only** | `load_task()` stays the only writer of `raw_market_data` / `transformed_market_data` (`docs/08` §2). The dashboard cannot affect the watermark, idempotency, or the audit trail. |
| **Reuse `run_quality_checks()`**, cached once per data version | The dashboard and the DAG can never disagree on what "passed" means. The cache avoids re-scanning both tables (and writing a `Quality checks:` log line) on every refresh. |
| **Push (SSE) over browser polling** | One cheap query per interval per tab. The browser reconnects automatically and needs no WebSocket library. |
| **"Latest" = `MAX(trade_date)`**, not `CURRENT_DATE` | Same rule as `database/analytics.sql`, so the panels are never empty on weekends or holidays. |
| **Binds to 127.0.0.1; inputs validated; bound parameters only** | No authentication exists, so the app is local by default. Symbols must match the `VARCHAR(10)` shape. Static files are served from a whitelist, which blocks path traversal. |
| **Charts follow one validated palette and include a table view** | One y-axis per chart (price, volume, and return are separate charts). Lines are labelled directly and backed by a legend. A crosshair tooltip lists every series. Dark mode uses its own colour steps. |

## 6. Configuration

| Variable | Default | Meaning |
|---|---|---|
| `LIVE_HOST` | `127.0.0.1` | bind address (use `0.0.0.0` only on a trusted network) |
| `LIVE_PORT` | `8050` | port (the project Airflow UI uses 8081; the generic Docker instance uses 8080) |
| `LIVE_POLL_SECONDS` | `5` | seconds between change checks |

The app uses the same `DB_*` settings as the pipeline (`config/settings.py`).

## 7. Troubleshooting

| Banner | Cause | Fix |
|---|---|---|
| **Schema out of date** (e.g. `column "end_time" does not exist`) | The database was created with an older `schema.sql` and `database/migrations/` was never applied (`pipeline_runs` still has `run_date`). | `python -m database.init_db`. It applies the migrations, then `schema.sql`, then `views.sql` in one transaction. It is idempotent and keeps existing rows (migration 001 renames `run_date` → `start_time` and backfills `end_time`). The pipeline needs this too: `finish_pipeline_run()` writes `end_time`. |
| **Database unreachable** | PostgreSQL is stopped or the `DB_*` values in `.env` are wrong. | Start PostgreSQL and check `.env`; the page recovers by itself. |
| **Server unreachable** | `python -m live.server` was stopped. | Start it again. |

## 8. Tests

`tests/test_live_app.py`:
- **Offline:** JSON conversion, symbol/parameter validation, schema-out-of-date vs outage detection, SSE change detection (one event per change, down/up once, keep-alive), quality caching, and a real HTTP server on an ephemeral localhost port (page, API, 400/404/503, path traversal, event stream).
- **PostgreSQL** (skipped when unreachable, same fixture pattern as `test_db_hardening.py`): queries read exactly what `load_batch()` wrote, NULL metrics stay NULL, and the dashboard never changes the data fingerprint.

## 9. Files added (no existing file was changed except README/docs index entries)

```
live/__init__.py          package docstring
live/queries.py           read-only SQL (engine-injectable, JSON-safe rows)
live/server.py            LiveDashboard (testable core) + HTTP/SSE layer + CLI
live/static/index.html    page
live/static/dashboard.css styles (light + dark)
live/static/dashboard.js  fetch, SSE, SVG charts, tables
tests/test_live_app.py    offline + PostgreSQL tests
docs/10_live_dashboard.md this document
docs/screenshots/         live_dashboard.png, live_dashboard_dark.png, live_dashboard_mobile.png
```
