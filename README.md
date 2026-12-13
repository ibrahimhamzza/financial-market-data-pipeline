# 📈 Financial Market Data Pipeline

**DEPI Graduation Project — Data Engineering Track**

An end-to-end batch ETL pipeline that extracts daily US equity OHLCV data from a financial
REST API, validates and cleans it, computes financial metrics, loads it into PostgreSQL, and
orchestrates the whole flow with Apache Airflow. The repository also ships a read-only local live
dashboard, a public static snapshot, executed Jupyter evidence, analytical SQL, and a data-quality
report generated from the real database.

---

## 👥 Team

| Member | Name | Student ID | Role |
|---|---|---|---|
| A (Leader) | Ibrahim Sayed Muhammed | 21118171 | Infrastructure & Airflow Engineer |
| B | Ali Khaled Fawzy Mansour | 21060005 | API & Data Ingestion Engineer |
| C | Bavly Osam Geedy Arean | 21076897 | Database & SQL Analytics Engineer |
| D | Emmanuel George Samy Riad | 21171868 | QA, Visualization & Documentation |

**Mentor/Supervisor:** Eng. Abdallah Mahmoud

---

## ✅ Verified snapshot (4 December 2026)

| Metric | Result |
|---|---|
| Symbols | 8: `AAPL`, `MSFT`, `GOOGL`, `AMZN`, `META`, `TSLA`, `NVDA`, `JPM` |
| Loaded period | 2025-10-28 → 2026-12-03 |
| XNYS sessions | 277 |
| Raw / transformed rows | 2,216 / 2,216 (1:1) |
| Per-symbol coverage | **100%** — 277 bars each, 0 missing sessions |
| Duplicate keys | **0** (raw and transformed) |
| OHLC / volume violations | **0** |
| Orphan transformed rows / close mismatches | **0 / 0** |
| Freshness | **0 trading sessions behind** the last completed XNYS session |
| Unexpected NULL metrics | **0** (remaining NULLs are moving-average warm-up only) |
| Pipeline runs | 6 — 5 success, 1 stale run closed as failed |
| Test suite | **147 passed, 0 failed, 0 skipped** |
| Analytical SQL | **10 queries**, all executed against the live DB |
| Notebook | `notebooks/01_data_quality_report.ipynb` — executed with outputs |

Evidence: [Data Quality Report](docs/Data_Quality_Report.md) ·
[Analytical SQL Results](docs/Analytical_SQL_Results.md) ·
[Testing & QA](docs/13_testing_and_qa.md) ·
[Notebook](notebooks/01_data_quality_report.ipynb).

---

## 🌐 Public demo

| Link | URL |
|---|---|
| **Interactive snapshot (public)** | **https://ibrahimhamzza.github.io/financial-market-data-pipeline/** |
| **Demo video (6:25, MP4)** | **https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4** |
| **Final release (all deliverables)** | **[v1.0.0](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/tag/v1.0.0)** |
| **Submission checklist** | **[docs/Submission_Checklist.md](docs/Submission_Checklist.md)** |
| **Full live SSE app (localhost)** | `python -m live.server` → <http://127.0.0.1:8050> |

The public page is a static, interactive snapshot generated from PostgreSQL on 4 December 2026.
GitHub Pages serves HTML/CSS/JS/JSON, so the public app needs no Python host, database or SSE
connection. Symbol buttons, the 1M/3M/6M/1Y/All ranges, KPI tiles, SVG price/volume/return charts,
the quality panel and the run audit all work in the browser. The full SSE dashboard remains the
local operator view and is documented below; the public page does not claim live streaming.

Regenerate and publish the snapshot after a new pipeline load:

```bash
python -m live.export_static
git push origin $(git subtree split --prefix docs/app):refs/heads/gh-pages
```

Deployment method and verification: [`docs/15_deployment.md`](docs/15_deployment.md).

The final **v1.0.0** GitHub release packages the source ZIP, presentation (PPTX/PDF), project
documentation, data-quality report, ERD and system architecture. The video is hosted on the
[demo.mp4](https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4)
at 6:25. The manual DEPI portal upload is tracked in
[`docs/Submission_Checklist.md`](docs/Submission_Checklist.md).

---

## 🏗️ Architecture

![System architecture](docs/diagrams/exports/system-architecture.png)

```
Financial API (Alpha Vantage / yfinance)
        │
        ▼
Extract ──► Validate ──► Transform ──► Load ──► Quality check
  │            │            │            │            │
  └─ raw_data/ └─ staging    └─ metrics   └─ PostgreSQL └─ pass/fail
     JSON         CSV           CSV         3 tables       gate
                                                   │
                              ┌────────────────────┴────────────────────┐
                              ▼                                         ▼
                     Airflow UI / audit log                 SQL · notebooks · live dashboard
```

- **Orchestration:** Airflow DAG `financial_pipeline_dag`, weekdays at **18:00 America/New_York**
  (`0 18 * * 1-5`), after the 16:00 market close. Three retries with a five-minute delay.
- **Idempotency:** `UNIQUE (symbol, trade_date)` plus `ON CONFLICT`; raw and transformed rows
  commit in one transaction.
- **Incremental loading:** each symbol resumes from its last loaded date; weekends and market
  holidays are gated by the XNYS calendar.
- **Audit:** every execution writes `pipeline_runs` (start, end, status, rows, duration, error);
  stale `running` rows are closed automatically.
- **Analytics:** SQL views, window functions, CTEs, Jupyter, and a dependency-free local live dashboard.

The complete design, DFDs, sequence diagram, state machine and ERD are in
[`docs/08_system_analysis_and_design.md`](docs/08_system_analysis_and_design.md).

---

## 🗂️ Repository structure

```text
financial-market-data-pipeline/
├── config/                    # Environment-driven settings and validation
├── dags/                      # Airflow DAG (5 tasks, 18:00 America/New_York)
├── database/                  # Schema, migrations, views, loader, analytics.sql
├── docs/                      # DEPI documentation, quality report, SQL results
│   ├── app/                   # Public GitHub Pages snapshot (HTML/CSS/JS/JSON)
│   ├── charts/quality/        # Report charts (PNG)
│   ├── diagrams/              # Mermaid sources + SVG/PNG exports
│   ├── results/sql/           # Full analytical query result sets (CSV)
│   └── screenshots/           # Real Airflow, dashboard and public-page captures
├── demo/                      # Demo script and 1080p video builder
├── ingestion/                 # API client, extractor, incremental watermark, XNYS gate
├── live/                      # Local SSE dashboard + static snapshot exporter
├── notebooks/                 # Executed data-quality notebook
├── scripts/                   # Evidence builders and Airflow task checks
├── tests/                     # Unit, PostgreSQL integration, DAG, and live-app tests
├── transform/                 # Cleaner, metrics calculator, quality checks
├── utils/                     # Logging
├── pipeline.py                # CLI + Airflow task callables
├── requirements.txt
├── .env.example               # Safe template; real .env is gitignored
└── README.md
```

---

## 🚀 Quick start

### Prerequisites

- Python **3.10**
- PostgreSQL **14+** (verified on 14.24)
- Apache Airflow **2.8.1** (only for the scheduled path; the pipeline also runs from the CLI)
- Linux/macOS, or Windows through WSL2

### 1. Clone and install

```bash
git clone https://github.com/ibrahimhamzza/financial-market-data-pipeline.git
cd financial-market-data-pipeline

python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env with your PostgreSQL password and, if used, ALPHA_VANTAGE_API_KEY.
```

`DB_USER` is `pipeline_app`, and `DB_PASSWORD` must be the same strong password used for that role
in step 3. `.env` is gitignored. `.env.example` contains safe example values only. Key settings:

| Variable | Default | Purpose |
|---|---|---|
| `DB_HOST` / `DB_PORT` | `localhost` / `5432` | PostgreSQL connection |
| `DB_NAME` / `DB_USER` / `DB_PASSWORD` | `financial_db` / `pipeline_app` / — | Database credentials |
| `DATA_SOURCE` | `yfinance` | `yfinance` (development) or `alphavantage` (official REST API) |
| `ALPHA_VANTAGE_API_KEY` | — | Required only for `DATA_SOURCE=alphavantage` |
| `SYMBOLS` | 8 tickers above | Comma-separated symbol list |
| `MAX_RETRIES` / `HTTP_TIMEOUT_SECONDS` | `3` / `30` | HTTP resilience |

### 3. Create the database and schema

```bash
sudo -u postgres psql -c "CREATE ROLE pipeline_app LOGIN PASSWORD 'change_me';"
sudo -u postgres psql -c "CREATE DATABASE financial_db OWNER pipeline_app;"
python -m database.init_db        # migrations → schema → views (idempotent)
```

Replace `change_me` with the same strong password as `.env`, and skip the two `CREATE` commands if
the role and database already exist. `sudo -u postgres` is required because Ubuntu's default `psql`
uses peer authentication, so `psql -U postgres` fails for a normal login.

### 4. Run the pipeline

```bash
python pipeline.py
```

The CLI path extracts, validates, transforms, loads, runs quality checks, and writes one
`pipeline_runs` row. A run with no new sessions is recorded as `success` with zero rows.

### 5. Start the local live dashboard

```bash
python -m live.server             # http://127.0.0.1:8050
```

Read-only; updates through Server-Sent Events whenever a run starts, finishes, or loads bars.
The public GitHub Pages page is the static interactive snapshot described in
[Public demo](#-public-demo).

### 6. Open the executed notebook

```bash
.venv/bin/jupyter lab notebooks/01_data_quality_report.ipynb
# or re-execute:
.venv/bin/jupyter nbconvert --execute --to notebook --inplace notebooks/01_data_quality_report.ipynb
```

### 7. Run the tests

```bash
.venv/bin/python -m pytest -q
# 147 passed, 0 failed, 0 skipped
```

DB integration tests create a throw-away PostgreSQL schema and skip only when PostgreSQL is
unreachable.

---

## 🕒 Airflow scheduling

Run these three exports in every terminal that runs an Airflow command.

```bash
export AIRFLOW_HOME=$(pwd)/.airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False

airflow db init
airflow users create --username admin --firstname Admin --lastname User \
  --role Admin --email admin@example.com
airflow webserver --port 8081       # terminal 1
airflow scheduler                   # terminal 2
```

Airflow prompts for a password; choose a strong one. Do not use admin/admin.

Open <http://localhost:8081>, unpause `financial_pipeline_dag`, and trigger it. The DAG is:

```text
extract >> validate >> transform >> load >> quality_check
```

| Setting | Value |
|---|---|
| Schedule | `0 18 * * 1-5` in `America/New_York` |
| Retries | 3, five-minute delay |
| Max active runs | 1 |
| Catch-up | disabled |
| Audit | `pipeline_runs` via XCom + failure/retry callbacks |

Real Airflow screenshots are in [`docs/screenshots/`](docs/screenshots/) and embedded below.

---

## 🗄️ Database schema

![ERD](docs/diagrams/exports/erd.png)

### `raw_market_data` — normalized vendor OHLCV

| Column | Type | Notes |
|---|---|---|
| `id` | `SERIAL` | Primary key |
| `symbol` | `VARCHAR(10)` | Ticker, upper-case |
| `trade_date` | `DATE` | XNYS session |
| `open_price` / `high_price` / `low_price` / `close_price` | `NUMERIC(12,4)` | Positive prices |
| `volume` | `BIGINT` | `CHECK (volume >= 0)` |
| `loaded_at` | `TIMESTAMP` | Insert time |

`UNIQUE (symbol, trade_date)` · `CHECK (high_price >= low_price)`.

### `transformed_market_data` — one row per raw bar

`close_price`, `daily_return`, `ma_7`, `ma_20`, `ma_50`, `avg_volume_7d`, `volume_ratio`,
`cumulative_return`, `volatility_20d`, `max_drawdown`, `loaded_at`.

`UNIQUE (symbol, trade_date)`.

### `pipeline_runs` — execution audit

| Column | Type | Notes |
|---|---|---|
| `id` | `SERIAL` | Primary key |
| `start_time` | `TIMESTAMP` | Run start |
| `end_time` | `TIMESTAMP` | NULL while running |
| `status` | `VARCHAR(20)` | `running` / `success` / `failed` |
| `symbols_processed` | `INTEGER` | Symbols in the loaded batch |
| `rows_inserted` | `INTEGER` | New raw rows |
| `duration_seconds` | `NUMERIC(12,3)` | Recorded runtime |
| `error_message` | `TEXT` | Failure detail |

**Views:** `v_latest_prices`, `v_top_gainers`, `v_volume_spikes`, `v_data_freshness` — defined in
[`database/views.sql`](database/views.sql), with indexes in [`database/schema.sql`](database/schema.sql).

### Financial metrics

| Metric | Definition |
|---|---|
| `daily_return` | `(close_t − close_t−1) / close_t−1` |
| `ma_7` / `ma_20` / `ma_50` | Simple moving average of close over 7/20/50 sessions |
| `avg_volume_7d` | Trailing seven-session average volume |
| `volume_ratio` | Volume ÷ `avg_volume_7d` |
| `cumulative_return` | Growth from the symbol's first close |
| `volatility_20d` | 20-session rolling standard deviation of daily returns |
| `max_drawdown` | Worst peak-to-trough decline up to each session |

---

## 📊 Evidence and results

### Data quality report

[`docs/Data_Quality_Report.md`](docs/Data_Quality_Report.md) · [PDF](docs/Data_Quality_Report.pdf)

Real database results: 2,216 bars, 277 sessions, 100% coverage, zero duplicate keys, zero OHLC
violations, zero null required prices, 26 statistical return outliers flagged for review, 141
volume observations ≥ 1.5×, and complete pipeline-run history. Seven charts are embedded in the
report and stored in [`docs/charts/quality/`](docs/charts/quality/).

### Analytical SQL

[`docs/Analytical_SQL_Results.md`](docs/Analytical_SQL_Results.md)

Ten queries in [`database/analytics.sql`](database/analytics.sql) use CTEs and window functions
(`RANK`, `LAG`, `LEAD`, `ROW_NUMBER`, `AVG() OVER`, `DENSE_RANK`, `PERCENT_RANK`). All ten were
executed against `financial_db`; full results are saved as CSV in
[`docs/results/sql/`](docs/results/sql/). Query 8 returns zero rows because there are no gaps
longer than four days — a passing completeness result.

### Executed notebook

[`notebooks/01_data_quality_report.ipynb`](notebooks/01_data_quality_report.ipynb) contains 25
cells (14 code) with embedded tables and five charts. It connects through a **read-only
transaction** and only executes `SELECT` statements.

### Screenshots

| Airflow DAG | Successful run |
|---|---|
| ![DAG list](docs/screenshots/airflow_dag_list.png) | ![Run success](docs/screenshots/airflow_run_success.png) |

| Graph | Task logs |
|---|---|
| ![Graph](docs/screenshots/airflow_graph.png) | ![Logs](docs/screenshots/airflow_task_logs.png) |

| Live dashboard | Mobile |
|---|---|
| ![Dashboard](docs/screenshots/live_dashboard.png) | ![Mobile](docs/screenshots/live_dashboard_mobile.png) |

| Public snapshot (GitHub Pages) | Local SSE app |
|---|---|
| ![Public snapshot](docs/screenshots/public_dashboard_live.png) | ![Local dashboard](docs/screenshots/live_dashboard.png) |

### Public demo and video

- **Public dashboard:** <https://ibrahimhamzza.github.io/financial-market-data-pipeline/>
- **Demo video (6:25, MP4):** <https://github.com/ibrahimhamzza/financial-market-data-pipeline/releases/download/v1.0.0/demo.mp4>
- **Deployment method:** GitHub Pages static interactive snapshot (`gh-pages` branch, `/` path);
  the full SSE app stays on `localhost:8050` and is documented in
  [`docs/10_live_dashboard.md`](docs/10_live_dashboard.md).

---

## 🧪 Testing

```bash
.venv/bin/python -m pytest -q
```

**147 passed, 0 failed, 0 skipped** (4 December 2026). The suite covers HTTP/payload validation,
retry/backoff, extraction failure policy, XNYS gating, cleaning, metrics, staged transforms,
incremental watermarks, database constraints, Airflow DAG structure, and the live dashboard
(offline + real PostgreSQL). Details: [`docs/13_testing_and_qa.md`](docs/13_testing_and_qa.md).

---

## 📚 Documentation

| Document | Contents |
|---|---|
| [00 Project description](docs/00_project_description.md) | One-page project overview |
| [01 Project proposal](docs/01_project_proposal.md) | Problem, objectives, scope, approach |
| [02 Project plan](docs/02_project_plan.md) | Milestones and schedule |
| [03 Roles](docs/03_task_assignment_and_roles.md) | Team ownership |
| [04 Risk assessment](docs/04_risk_assessment.md) | Risks and mitigations |
| [05 KPIs](docs/05_kpis.md) | Success measures |
| [06 Literature review](docs/06_literature_review.md) | Background and sources |
| [07 Requirements](docs/07_requirements_gathering.md) | Functional/non-functional requirements and traceability |
| [08 System analysis & design](docs/08_system_analysis_and_design.md) | Architecture, DFDs, ERD, failure policy |
| [09 API research](docs/09_api_research.md) | Alpha Vantage vs yfinance |
| [10 Live dashboard](docs/10_live_dashboard.md) | Dashboard design and endpoints |
| [11 Concept traceability](docs/11_concept_vs_code_gaps.md) | Requirement-to-code evidence |
| [13 Testing & QA](docs/13_testing_and_qa.md) | Strategy and exact results |
| [14 User manual](docs/14_user_manual.md) | Operator walkthrough |
| [15 Deployment](docs/15_deployment.md) | Local and scheduled deployment |
| [Data Quality Report](docs/Data_Quality_Report.md) | Real DB quality metrics + PDF |
| [Analytical SQL Results](docs/Analytical_SQL_Results.md) | Ten executed queries + CSV |
| [Diagrams](docs/diagrams/README.md) | Mermaid sources and exports |

---

## 🛠️ Technology stack

| Layer | Technology |
|---|---|
| Language | Python 3.10 |
| Data processing | pandas 2.1.4, NumPy 1.26.2 |
| Financial APIs | Alpha Vantage REST (`requests`), yfinance |
| Database | PostgreSQL 14.24, SQLAlchemy 1.4.52, psycopg2 |
| Orchestration | Apache Airflow 2.8.1 |
| Calendar | exchange_calendars 4.10.1 (XNYS) |
| Visualization | Matplotlib 3.8.2, Jupyter, browser-native SVG |
| Testing | pytest 7.4.3 |
| Diagrams | Mermaid CLI (Docker image `minlag/mermaid-cli`) |

---

## 📄 License and acknowledgement

Developed as a graduation project for the **Digital Egypt Pioneers Initiative (DEPI)** — Data
Engineering Track. Thanks to Alpha Vantage and Apache Airflow for their public documentation and
APIs.
