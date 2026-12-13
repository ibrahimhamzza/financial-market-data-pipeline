# Deployment Guide

**Deployment model:** Python batch application + PostgreSQL + Apache Airflow on a Linux host.  
**Verified on:** Ubuntu/Linux, Python 3.10, PostgreSQL 14.24, Airflow 2.8.1 (4 December 2026).

The repository does not require a container platform: the pipeline runs from the project virtual
environment, Airflow supplies scheduling, and PostgreSQL is the system of record. Docker is used
only to render Mermaid diagrams during documentation builds.

---

## 1. Topology

```text
┌──────────────────────────── Linux host ────────────────────────────┐
│                                                                    │
│  Airflow webserver :8081 ── Airflow scheduler                      │
│           │                       │                                │
│           └──────────┬────────────┘                                │
│                      ▼                                             │
│           financial_pipeline_dag  (0 18 * * 1-5 America/New_York)  │
│                      │                                             │
│                      ▼                                             │
│           pipeline.py task callables                               │
│             extract → validate → transform → load → quality_check  │
│                      │                                             │
│                      ▼                                             │
│           PostgreSQL 14.24 :5432  ── financial_db                  │
│                      │                                             │
│         ┌────────────┼─────────────┬──────────────┐                │
│         ▼            ▼             ▼              ▼                │
│      psql/SQL    Jupyter      live.server :8050  PDF report        │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
```

Ports: PostgreSQL `5432`, Airflow webserver `8081`, live dashboard `8050` (localhost by default).
The dashboard and notebook are read-only consumers; only `load_task` writes market data.

---

## 2. Host prerequisites

| Component | Minimum | Notes |
|---|---|---|
| OS | Linux (Ubuntu 22.04+) or macOS | Windows through WSL2 |
| Python | 3.10 | Airflow 2.8.1 supports 3.8–3.11 |
| PostgreSQL | 14.24 (verified) | Local or managed instance |
| RAM | 4 GB free | Airflow + pandas + PostgreSQL |
| Disk | 2 GB + data | The current dataset is ~2 MB in PostgreSQL |
| Network | Outbound HTTPS | Alpha Vantage or yfinance |

Create a dedicated service account for the deployment (example: `pipeline`). Do not run the
scheduler as `root`.

---

## 3. Install

```bash
sudo useradd --create-home --shell /bin/bash pipeline
sudo -iu pipeline

git clone https://github.com/ibrahimhamzza/financial-market-data-pipeline.git
cd financial-market-data-pipeline

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Create the runtime directories and restrict permissions:

```bash
mkdir -p logs raw_data
chmod 750 logs raw_data
```

---

## 4. Database deployment

### 4.1 Create the database and role

Use a dedicated application role rather than the PostgreSQL superuser:

```sql
CREATE ROLE pipeline_app LOGIN PASSWORD '<strong-password>';
CREATE DATABASE financial_db OWNER pipeline_app;
```

Then set `.env`:

```dotenv
DB_HOST=127.0.0.1
DB_PORT=5432
DB_NAME=financial_db
DB_USER=pipeline_app
DB_PASSWORD=<strong-password>
DATA_SOURCE=yfinance
```

For a remote database, restrict `pg_hba.conf` to the application host and require TLS if the
network is not trusted.

### 4.2 Apply schema and migrations

```bash
python -m database.init_db
```

This runs `database/migrations/*.sql`, `schema.sql`, and `views.sql` in one transaction. It is
idempotent; run it after every release that changes SQL.

### 4.3 Verify

```bash
python - <<'PY'
from database.db_connector import get_engine
from sqlalchemy import text
with get_engine().connect() as conn:
    print(conn.execute(text("SELECT current_database(), current_user")).one())
PY
```

---

## 5. Configuration and secrets

| Variable | Required | Production guidance |
|---|---|---|
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` | Yes | Store in `.env` with mode `600`, or inject from a secret manager |
| `DATA_SOURCE` | Yes | `alphavantage` for the official REST path; `yfinance` for development |
| `ALPHA_VANTAGE_API_KEY` | For Alpha Vantage | Never commit; rotate if exposed |
| `SYMBOLS` | Yes | Comma-separated list; defaults to the eight project tickers |
| `MAX_RETRIES`, `HTTP_TIMEOUT_SECONDS` | No | Defaults 3 and 30 seconds |
| `LIVE_HOST`, `LIVE_PORT`, `LIVE_POLL_SECONDS` | No | Keep `LIVE_HOST=127.0.0.1` unless behind a trusted proxy |

```bash
cp .env.example .env
chmod 600 .env
```

`.env` is gitignored. Verify no secret is tracked:

```bash
git check-ignore .env          # prints .env
git ls-files | grep -E '(^|/)\.env$'   # must print nothing
```

---

## 6. Airflow deployment

### 6.1 Metadata database

The local demo uses SQLite under `.airflow/`. For a shared or long-running deployment, point
Airflow at PostgreSQL so the webserver and scheduler can run as separate processes safely:

```bash
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg2://airflow_user:password@127.0.0.1:5432/airflow_metadata'
airflow db init
```

Keep the Airflow metadata database separate from `financial_db`.

### 6.2 Environment

Put these in the service environment (systemd `Environment=`, supervisor, or a sourced file):

```bash
export AIRFLOW_HOME=/opt/financial-market-data-pipeline/.airflow
export AIRFLOW__CORE__DAGS_FOLDER=/opt/financial-market-data-pipeline/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__WEBSERVER__EXPOSE_CONFIG=False
```

### 6.3 Start the services

```bash
airflow db init
airflow users create --username admin --firstname Admin --lastname User \
  --role Admin --email admin@example.com

airflow webserver --port 8081     # service 1
airflow scheduler                 # service 2
```

For process supervision, run each command under systemd or supervisor with the environment above.
Example unit for the scheduler:

```ini
[Unit]
Description=Airflow scheduler — financial pipeline
After=network.target postgresql.service

[Service]
User=pipeline
WorkingDirectory=/opt/financial-market-data-pipeline
EnvironmentFile=/opt/financial-market-data-pipeline/.env
Environment=AIRFLOW_HOME=/opt/financial-market-data-pipeline/.airflow
Environment=AIRFLOW__CORE__DAGS_FOLDER=/opt/financial-market-data-pipeline/dags
Environment=AIRFLOW__CORE__LOAD_EXAMPLES=False
ExecStart=/opt/financial-market-data-pipeline/.venv/bin/airflow scheduler
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Create a matching unit for `airflow webserver --port 8081`, then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now airflow-scheduler airflow-webserver
```

### 6.4 Unpause the DAG

```bash
airflow dags unpause financial_pipeline_dag
airflow dags trigger financial_pipeline_dag
```

The DAG fires weekdays at **18:00 America/New_York**. Confirm the timezone in the DAG's **Details**
panel; do not replace it with a bare UTC cron.

---

## 7. Optional dashboard deployment

```bash
python -m live.server --port 8050
```

Keep it bound to `127.0.0.1` and expose it through an SSH tunnel or an authenticated reverse proxy:

```bash
ssh -L 8050:127.0.0.1:8050 pipeline@server
```

The dashboard is read-only and has no built-in authentication. Do not expose port 8050 directly to
the public internet.

### 7.1 Public static snapshot (GitHub Pages)

The public demo is a static, interactive snapshot. GitHub Pages serves only HTML, CSS, JavaScript
and JSON; it does not run Flask, a database connection or Server-Sent Events.

**Verified public URL:** <https://ibrahimhamzza.github.io/financial-market-data-pipeline/>

**Demo video:** <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4>
— 1920×1080, 6:25, with narration; included in the `v1.0.0` release.

Generate the snapshot from the same read-only queries as the local dashboard:

```bash
python -m live.export_static
```

This writes:

```text
docs/app/index.html
docs/app/dashboard.css
docs/app/dashboard.js
docs/app/static-mode.js
docs/app/data/overview.json
docs/app/data/version.json
docs/app/data/series/<SYMBOL>.json   # 8 symbols, 3650 calendar days
```

`live/export_static.py` calls `LiveDashboard.overview()` and
`live.queries.symbol_series(symbol, 3650)` for every configured symbol. `static-mode.js` maps
`/api/overview`, `/api/version` and `/api/series` onto the exported JSON, filters each series to
the requested last N days, and removes `window.EventSource` so the dashboard uses its no-op
version poll instead of opening an SSE stream.

Publish the folder as its own branch and point Pages at it:

```bash
git push origin $(git subtree split --prefix docs/app):refs/heads/gh-pages

gh api --method POST repos/ibrahimhamzza/financial-market-data-pipeline/pages \
  -f 'source[branch]=gh-pages' -f 'source[path]=/'
```

If the Pages resource already exists, use `--method PUT`; a `409` response means it is already
configured. The equivalent UI path is **Settings → Pages → Source: Deploy from a branch →
Branch: `gh-pages` → Folder: `/ (root)`**.

Verify the published page in a browser, not only with `curl`:

```bash
curl -s -o /dev/null -w '%{http_code}\n' https://ibrahimhamzza.github.io/financial-market-data-pipeline/
# 200
```

Open the URL, switch between at least two symbols and the 1M/6M/All ranges, and confirm the KPI
tiles, charts, quality panel and run panel render without console errors. The page must show
**Snapshot**, not **Live**; the subtitle is “Public interactive snapshot generated from PostgreSQL
on 4 Dec 2026”.

---

## 8. Post-deployment verification

| Check | Command | Expected |
|---|---|---|
| Database schema | `python -m database.init_db` | All files applied, no error |
| Table counts | `SELECT COUNT(*) FROM transformed_market_data;` | 2,216 on the current snapshot |
| Freshness | `SELECT * FROM v_data_freshness;` | Latest date = last completed XNYS session |
| DAG structure | `airflow dags list \| grep financial_pipeline_dag` | DAG present |
| DAG run | Airflow UI → Grid | Five green tasks |
| Audit | `SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 1;` | `success`, sane duration |
| Dashboard | `curl -fsS http://127.0.0.1:8050/healthz` | HTTP 200 |
| Public snapshot | `curl -s -o /dev/null -w '%{http_code}' https://ibrahimhamzza.github.io/financial-market-data-pipeline/` | HTTP 200 |
| Public interactions | Browser: AAPL/TSLA, 1M/6M/All | Charts and tables update, no console errors |
| Tests | `python -m pytest -q` | 147 passed |
| Evidence | `python scripts/build_quality_report.py` | Markdown, PDF, seven charts |

Actual measured results on the verified host:

- Full backfill: **2,008 rows in 15.40 s**
- Incremental load: **208 rows in 12.49 s**
- No-new-data runs: **success, 0 rows, ~20 s including Airflow overhead**
- Test suite: **147 passed in 13.67 s**

---

## 9. Operations

### Backups

```bash
pg_dump -U pipeline_app -Fc financial_db > backups/financial_db_$(date +%F).dump
```

Restore into a fresh database:

```bash
createdb -U pipeline_app financial_db_restore
pg_restore -U pipeline_app -d financial_db_restore backups/financial_db_2026-12-04.dump
```

Back up the Airflow metadata database separately if it is not SQLite.

### Retention

The raw vendor JSON files are append-only under `raw_data/`. Add a retention policy if disk usage
matters; the database remains the system of record. Do not delete `_staging.csv` while a run is in
progress.

### Monitoring

- Airflow UI: failed tasks, retries, scheduler health.
- `pipeline_runs`: status, rows, duration, error message.
- `v_data_freshness`: staleness per symbol.
- `live.server /healthz`: database connectivity.
- `logs/pipeline.log`: task-level timings and exceptions.

A weekday with `sessions_behind > 0` after 18:30 New York time is an incident. Check the extract
task log and API quota first.

### Upgrade and rollback

```bash
git pull
source .venv/bin/activate
pip install -r requirements.txt
python -m database.init_db
python -m pytest -q
```

Airflow DAG changes are picked up by the scheduler; restart the webserver after dependency changes.
Database migrations are additive and idempotent. Take a `pg_dump` before a release so the previous
schema and data can be restored if needed.

### Security checklist

- `.env` mode `600`, owned by the service account.
- Dedicated PostgreSQL role, not the superuser.
- Airflow webserver behind authentication and, ideally, TLS.
- Dashboard bound to localhost or behind an authenticated proxy.
- No secrets in Git, logs, screenshots, or the notebook.
- Rotate the Alpha Vantage key if it is ever exposed.

---

## 10. Deployment acceptance

The deployment is accepted when all of the following are true:

1. `python -m database.init_db` completes on the target database.
2. `python pipeline.py` or an Airflow-triggered run reaches `quality_check` successfully.
3. The newest `pipeline_runs` row is `success` with a non-negative row count.
4. `v_data_freshness` shows the last completed XNYS session.
5. `python -m pytest -q` reports 147 passed.
6. `python scripts/build_quality_report.py` regenerates the report and PDF from that database.
7. The dashboard `/healthz` returns 200 and the page renders.
8. The public GitHub Pages snapshot returns 200, shows **Snapshot**, and remains interactive for
   symbols, ranges, quality and run history.
9. `python -m live.export_static` reproduces `docs/app/` from the verified database.

---

## 11. Final submission package (v1.0.0)

The final release is hosted at
<https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/v1.0.0>.
The demo video is hosted at
[demo.mp4](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4)
(1920×1080, 6:25).

| Deliverable | Release asset |
|---|---|
| Source code ZIP | [Financial_Market_Data_Pipeline_Source.zip](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Financial_Market_Data_Pipeline_Source.zip) |
| Final presentation | [PPTX](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Final.pptx) · [PDF](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/DEPI_Financial_Pipeline_Final.pdf) |
| Project description | [Project_Description.pdf](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Project_Description.pdf) |
| Project documentation | [Project_Documentation.pdf](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Project_Documentation.pdf) |
| Data-quality report | [Data_Quality_Report.pdf](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/Data_Quality_Report.pdf) |
| Diagrams | [ERD.png](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/ERD.png) · [system-architecture.png](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/system-architecture.png) |
| Demo video | [demo.mp4](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4) (6:25, 1920×1080) |
| Public dashboard (snapshot) | <https://ibrahimhamzza.github.io/financial-market-data-pipeline/> |

The local staging copy lives in `submission/` (gitignored). The only manual step is uploading the
same files to the DEPI portal; status is tracked in
[`Submission_Checklist.md`](./Submission_Checklist.md).
