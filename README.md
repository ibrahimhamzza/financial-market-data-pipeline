# 📈 Financial Market Data Pipeline

> **DEPI Graduation Project — Data Engineering Track**
> An automated, end-to-end pipeline that collects historical and live stock market data from a financial REST API, validates and transforms it, stores it in PostgreSQL, and schedules everything with Apache Airflow.

---

## 👥 Team

| Member | Name | Role
|--------|------|------
| A (Leader) | Ibrahim Sayed Muhammed | Infrastructure & Airflow Engineer
| B | Ali Khaled Fawzy Mansour | API & Data Ingestion Engineer
| C | Bavly Osam Geedy Arean | Database & SQL Analytics Engineer
| D | Emmanuel George Samy Riad | QA, Visualization & Documentation

---

## 🗂️ Project Structure

```
financial-market-data-pipeline/
│
├── ingestion/                   # Data extraction from API
│   ├── __init__.py
│   ├── api_client.py            # HTTP requests, validation, retry logic
│   ├── extractor.py             # Loops over stock symbols, calls api_client
│   └── incremental.py          # Tracks last loaded date per symbol
│
├── transform/                   # Data cleaning & financial calculations
│   ├── __init__.py
│   ├── cleaner.py               # Null handling, deduplication, type casting
│   └── calculator.py           # Daily returns, moving averages, volume stats
│
├── database/                    # PostgreSQL interaction
│   ├── __init__.py
│   ├── db_connector.py         # SQLAlchemy engine (reads from .env)
│   ├── loader.py               # Inserts DataFrames into DB tables
│   ├── schema.sql              # CREATE TABLE scripts (run once)
│   ├── analytics.sql           # 9 commented analytical queries (window functions & CTEs)
│   ├── views.sql               # CREATE VIEW scripts (the only place views are defined)
│   ├── init_db.py              # `python -m database.init_db`: migrations + schema + views
│   └── migrations/             # one-off upgrades for databases created with an older schema.sql
│
├── dags/                        # Apache Airflow DAG definition
│   └── financial_pipeline_dag.py
│
├── live/                        # Bonus read-only live dashboard (stdlib HTTP + SSE)
│   ├── server.py
│   ├── queries.py
│   └── static/                  # dashboard.html, dashboard.js, dashboard.css
│
├── scripts/                     # Operational helpers
│   └── airflow_task_tests.sh
│
├── tests/                       # pytest suite (unit + PostgreSQL + DAG structure)
│   ├── __init__.py
│   ├── test_api_client.py
│   ├── test_airflow_dag.py
│   ├── test_calculator.py
│   ├── test_cleaner.py
│   ├── test_config_validation.py
│   ├── test_db_hardening.py
│   ├── test_extraction_pipeline_failure.py
│   ├── test_extractor_calendar.py
│   ├── test_incremental.py
│   ├── test_live_app.py
│   ├── test_market_calendar.py
│   └── test_staged_metrics.py
│
├── utils/                       # Shared utilities
│   ├── __init__.py
│   └── logger.py               # Centralized logging setup
│
├── config/                      # Configuration
│   ├── __init__.py
│   └── settings.py             # Loads environment variables
│
├── raw_data/                    # Raw JSON files saved per API call
│   └── .gitkeep
│
├── docs/                        # DEPI documentation (upload to GitHub)
│   ├── README.md                # Index + official due dates
│   ├── 01_project_proposal.md
│   ├── 02_project_plan.md
│   ├── 03_task_assignment_and_roles.md
│   ├── 04_risk_assessment.md
│   ├── 05_kpis.md
│   ├── 06_literature_review.md
│   ├── 07_requirements_gathering.md
│   ├── 08_system_analysis_and_design.md
│   ├── 09_api_research.md
│   ├── 10_live_dashboard.md
│   ├── 11_concept_vs_code_gaps.md
│   ├── diagrams/               # Mermaid sources for the architecture and ERD
│   └── screenshots/            # Real Airflow and live-dashboard captures
│
├── .env.example                 # Template for environment variables (safe to commit)
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 🏗️ Architecture

```
                        ┌─────────────────────────────────────┐
                        │         Apache Airflow DAG           │
                        │  (Scheduled: weekdays after market   │
                        │   close — 0 18 * * 1-5)             │
                        └──────────────┬──────────────────────┘
                                       │ orchestrates
         ┌─────────────────────────────▼──────────────────────────────┐
         │                                                              │
  ┌──────▼──────┐   ┌────────────┐   ┌──────────────┐   ┌──────────┐ │
  │  Extract    │──▶│  Validate  │──▶│  Transform   │──▶│   Load   │ │
  │ (API call)  │   │ (HTTP +    │   │ (clean +     │   │ (to DB)  │ │
  │             │   │  payload)  │   │  calculate)  │   │          │ │
  └──────┬──────┘   └────────────┘   └──────────────┘   └────┬─────┘ │
         │                                                     │       │
         └──────────────────────────────────────────────────  │       │
                                                               │       │
         ▼                           ┌─────────────────────────▼──────┘
  ┌─────────────┐                   │
  │  raw_data/  │             ┌─────▼──────────────────────────────┐
  │  (JSON files│             │          PostgreSQL Database         │
  │  on disk)   │             │                                     │
  └─────────────┘             │  raw_market_data     (raw OHLCV)   │
                              │  transformed_market_data (metrics) │
                              │  pipeline_runs       (audit log)   │
                              └─────────────────────────────────────┘
                                              │
                              ┌───────────────▼──────────────────────┐
                              │     Analytics Layer                   │
                              │  SQL Views · Window Functions · CTEs  │
                              │  Jupyter Notebooks · Visualizations   │
                              └──────────────────────────────────────┘
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.10+ |
| Data Processing | Pandas, NumPy |
| Financial API | Alpha Vantage REST API + yfinance |
| Database | PostgreSQL 15 + SQLAlchemy + psycopg2 |
| Orchestration | Apache Airflow 2.x |
| Visualization | Matplotlib, Plotly |
| Testing | pytest |
| Version Control | Git + GitHub |
| Optional | Docker, Docker Compose, MongoDB |

---

## 📦 Installation & Setup

### 1. Clone the repository
```bash
git clone https://github.com/YOUR_USERNAME/financial-market-data-pipeline.git
cd financial-market-data-pipeline
```

### 2. Create a virtual environment
```bash
python -m venv venv
source venv/bin/activate        # Linux / macOS
venv\Scripts\activate           # Windows
```

### 3. Install dependencies
```bash
pip install -r requirements.txt
```

### 4. Configure environment variables
```bash
cp .env.example .env
# Open .env and fill in your values
```

### 5. Set up the PostgreSQL database
```bash
# Make sure PostgreSQL is running, then:
psql -U postgres -c "CREATE DATABASE financial_db;"
# One command: applies migrations -> schema.sql -> views.sql (idempotent, safe to re-run)
python -m database.init_db
```
(`psql -f` on the individual files also works, but on a database created with an older
`schema.sql` run `database/migrations/*.sql` first.)

### 6. Initialize Airflow
> **Airflow does not run on native Windows.** On Windows use **WSL2 (Ubuntu 22.04)** — see
> [Running Airflow on Windows](#running-airflow-on-windows-wsl2) below. On Linux/macOS use the
> commands as written.

```bash
export AIRFLOW_HOME=$(pwd)/.airflow               # isolated, gitignored metadata
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags     # without this Airflow looks in .airflow/dags and finds NO dag
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db init
airflow users create \
    --username admin --password admin \
    --firstname Admin --lastname User \
    --role Admin --email admin@example.com
python -m database.init_db
```

### 7. Start Airflow
Use the SAME `export` lines in each terminal (or put them in your shell profile).
```bash
airflow webserver --port 8081      # terminal 1
airflow scheduler                  # terminal 2
# Open http://localhost:8081 — login: admin / admin
# (8080 is used by the separate generic Docker Airflow instance.)
```

---

## ▶️ Running the Pipeline Manually

```bash
# Run the full pipeline once (without Airflow)
python pipeline.py
```

Or trigger it from the Airflow UI under DAGs → `financial_pipeline_dag` → Trigger DAG ▶

---

## 📊 Tracked Stock Symbols

The pipeline collects data for the following symbols (configurable in `config/settings.py`):

```python
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA", "NVDA", "JPM"]
```

---

## 📐 Database Schema

### `raw_market_data`
| Column | Type | Description |
|--------|------|-------------|
| id | SERIAL PK | Auto-increment |
| symbol | VARCHAR(10) | Stock ticker (e.g. AAPL) |
| trade_date | DATE | Trading date |
| open_price | NUMERIC(12,4) | Opening price |
| high_price | NUMERIC(12,4) | Daily high |
| low_price | NUMERIC(12,4) | Daily low |
| close_price | NUMERIC(12,4) | Closing price |
| volume | BIGINT | Trading volume |
| loaded_at | TIMESTAMP | When this row was inserted |

### `transformed_market_data`
| Column | Type | Description |
|--------|------|-------------|
| id | SERIAL PK | Auto-increment |
| symbol | VARCHAR(10) | Stock ticker |
| trade_date | DATE | Trading date |
| close_price | NUMERIC(12,4) | Closing price |
| daily_return | NUMERIC(10,6) | % change from previous close |
| ma_7 | NUMERIC(12,4) | 7-day moving average |
| ma_20 | NUMERIC(12,4) | 20-day moving average |
| ma_50 | NUMERIC(12,4) | 50-day moving average |
| avg_volume_7d | NUMERIC(20,2) | 7-day average volume |
| volume_ratio | NUMERIC(10,4) | Today's volume / 7d avg |
| cumulative_return | NUMERIC(10,6) | Total return from first date |
| volatility_20d | NUMERIC(10,6) | 20-day rolling std of returns |
| max_drawdown | NUMERIC(10,6) | Worst drawdown from a prior peak, up to each date |

### `pipeline_runs`
| Column | Type | Description |
|--------|------|-------------|
| id | SERIAL PK | Auto-increment |
| start_time | TIMESTAMP | When the pipeline started |
| end_time | TIMESTAMP | When it finished (NULL while running) |
| status | VARCHAR(20) | 'running' / 'success' / 'failed' |
| symbols_processed | INTEGER | Distinct symbols in the batch this run loaded (0 for a no-new-data run) |
| rows_inserted | INTEGER | NEW raw rows inserted (0 when a re-run finds nothing new) |
| duration_seconds | NUMERIC | Total pipeline runtime |
| error_message | TEXT | Error detail if status = failed |

---

## 🧮 Financial Metrics Calculated

| Metric | Formula | Pandas Code |
|--------|---------|-------------|
| Daily Return | (close_t − close_t-1) / close_t-1 | `df['close'].pct_change()` |
| 7-day SMA | Mean of last 7 closes | `df['close'].rolling(7).mean()` |
| 20-day SMA | Mean of last 20 closes | `df['close'].rolling(20).mean()` |
| 50-day SMA | Mean of last 50 closes | `df['close'].rolling(50).mean()` |
| 20-day Volatility | Std dev of daily returns (20d) | `df['daily_return'].rolling(20).std()` |
| Max Drawdown | Worst decline from the running peak | `wealth = (1 + daily_return.fillna(0)).cumprod(); (wealth / wealth.cummax() - 1).cummin()` |
| Volume Ratio | Volume / 7-day avg volume | `df['volume'] / df['volume'].rolling(7).mean()` |

---

## 🔬 Sample SQL Analytics Query

```sql
-- Top 3 best-performing days per symbol (using window function)
WITH ranked AS (
  SELECT
    symbol,
    trade_date,
    daily_return,
    close_price,
    RANK() OVER (PARTITION BY symbol ORDER BY daily_return DESC) AS return_rank
  FROM transformed_market_data
  WHERE trade_date >= CURRENT_DATE - INTERVAL '90 days'
)
SELECT symbol, trade_date, ROUND(daily_return * 100, 2) AS return_pct, close_price
FROM ranked
WHERE return_rank <= 3
ORDER BY symbol, return_rank;
```

---

## ✅ Running Tests

```bash
pytest tests/ -v
```

---

## 📁 Data Sources

| Source | Cost | API Key | Best For |
|--------|------|---------|---------|
| **yfinance** | Free, unlimited | ❌ Not needed | Development & testing |
| **Alpha Vantage** | Free (25 req/day) | ✅ Required | Official API requirement |
| **Polygon.io** | Free (5 req/min) | ✅ Required | Alternative to Alpha Vantage |

Get your free Alpha Vantage key at: https://www.alphavantage.co/support/#api-key

---

## 📚 Project documentation (DEPI)

Planning, literature review, and requirements are in [`docs/`](./docs/README.md). These files must stay on the **same** GitHub repository (the link cannot change).

| Document | File |
|----------|------|
| Proposal | [docs/01_project_proposal.md](./docs/01_project_proposal.md) |
| Plan / Gantt | [docs/02_project_plan.md](./docs/02_project_plan.md) |
| Roles | [docs/03_task_assignment_and_roles.md](./docs/03_task_assignment_and_roles.md) |
| Risks | [docs/04_risk_assessment.md](./docs/04_risk_assessment.md) |
| KPIs | [docs/05_kpis.md](./docs/05_kpis.md) |
| Literature review | [docs/06_literature_review.md](./docs/06_literature_review.md) |
| Requirements | [docs/07_requirements_gathering.md](./docs/07_requirements_gathering.md) |
| System analysis & design | [docs/08_system_analysis_and_design.md](./docs/08_system_analysis_and_design.md) |
| API research | [docs/09_api_research.md](./docs/09_api_research.md) |

---

## 📷 Screenshots

Real captures from the project Airflow 2.8.1 instance (port 8081) and the live dashboard against
`financial_db` on 4 Dec 2026.

![Airflow DAG list](./docs/screenshots/airflow_dag_list.png)

| Airflow | |
|---|---|
| [DAG list](./docs/screenshots/airflow_dag_list.png) | [Grid with a successful run](./docs/screenshots/airflow_grid.png) |
| [Graph — all five tasks successful](./docs/screenshots/airflow_graph.png) | [DAG runs — both runs successful](./docs/screenshots/airflow_run_success.png) |
| [Task log](./docs/screenshots/airflow_task_logs.png) | [Live dashboard](./docs/screenshots/live_dashboard.png) |

---

## 📄 License

This project is developed as a graduation project for the **Digital Egypt Pioneers Initiative (DEPI)** — Data Engineering Track.

---

## 🙏 Acknowledgements

- [Alpha Vantage](https://www.alphavantage.co/) for the financial data API
- [Apache Airflow](https://airflow.apache.org/) documentation
- [DEPI Program](https://depi.gov.eg/) for project guidance and mentorship

---

## ⏱️ Airflow DAG (Weeks 9-10)

`dags/financial_pipeline_dag.py` — `extract >> validate >> transform >> load >> quality_check`

| Requirement | Where |
|---|---|
| Schedule `0 18 * * 1-5` (weekdays 6 PM, after the 4 PM close) | `schedule="0 18 * * 1-5"` evaluated in **America/New_York**, so it is 6 PM Eastern all year (a bare UTC 18:00 would fire *before* the close). `schedule_interval` is the pre-2.4 name for the same argument. |
| `retries=3`, `retry_delay=timedelta(minutes=5)` on all tasks | `default_args` |
| Callables compatible with `PythonOperator` | `extract_task … quality_check_task` in `pipeline.py` (take `**context`, return JSON-serialisable values for XCom) |
| Execution logging | `@instrumented` logs `[task] START at <UTC>`, `[task] END … duration=… rows=…`, or `[task] FAILED …` + traceback; visible in each task's log in the Airflow UI |
| Run audit | each execution writes `pipeline_runs` (start/end time, status, symbols, rows, error). A retried `extract` attempt is its own row; `v_data_freshness` / the `pipeline_runs` table show history |

### Test each task in isolation, then the full DAG
```bash
airflow tasks test financial_pipeline_dag extract       2026-11-27
airflow tasks test financial_pipeline_dag validate      2026-11-27
airflow tasks test financial_pipeline_dag transform     2026-11-27
airflow tasks test financial_pipeline_dag load          2026-11-27
airflow tasks test financial_pipeline_dag quality_check 2026-11-27
airflow dags test  financial_pipeline_dag 2026-11-27     # all 5 tasks in order
# or everything at once:
bash scripts/airflow_task_tests.sh
```
`airflow tasks test` does not save XCom or task state, so the `pipeline_runs` row opened by an isolated `extract`
stays `running` (it is closed as `failed` automatically after 60 minutes). Full DAG runs close it properly.

Real run (what the screenshots show): `airflow dags unpause financial_pipeline_dag` then
`airflow dags trigger financial_pipeline_dag` (or the ▶ button in the UI).

### Running Airflow on Windows (WSL2)
1. PowerShell (admin): `wsl --install -d Ubuntu-22.04`, reboot, create the Linux user.
   *(Use 22.04: Airflow 2.8.1 supports Python 3.8–3.11; Ubuntu 24.04 ships 3.12.)*
2. In Ubuntu: `sudo apt update && sudo apt install -y python3-venv python3-pip postgresql-client`
3. Copy the project into the Linux home (much faster than `/mnt/d`): `cp -r /mnt/d/depi/<project-folder> ~/pipeline && cd ~/pipeline`
4. `python3 -m venv venv && source venv/bin/activate`
5. `pip install "apache-airflow==2.8.1" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.10.txt`
   then `pip install -r requirements.txt && pip install -U psycopg2-binary`
6. Create `.env` in this folder (same values as on Windows). Make PostgreSQL reachable as `localhost` from WSL — pick one:
   * **A (Windows 11):** add `[wsl2]` / `networkingMode=mirrored` to `C:\Users\<you>\.wslconfig`, run `wsl --shutdown`, reopen Ubuntu. `DB_HOST=localhost` then reaches your Windows PostgreSQL.
   * **B (any Windows):** install PostgreSQL inside WSL: `sudo apt install -y postgresql`, `sudo service postgresql start`,
     `sudo -u postgres psql -c "ALTER USER postgres PASSWORD '<pw>';" -c "CREATE DATABASE financial_db;"`. This is a separate database; the first run reloads the history.
7. Continue with steps 6-7 above. Browse to `http://localhost:8081` from Windows.

---

## 🟢 Bonus: Live dashboard

A read-only web app over `financial_db` that **updates itself** whenever the pipeline starts a run,
finishes one, or loads new bars. It needs no extra packages: it uses the standard-library HTTP server and
the project's own SQLAlchemy engine.

```bash
python -m live.server                  # then open http://127.0.0.1:8050
python -m live.server --port 9000 --poll 2
```

It shows close + MA 7/20/50, volume and daily return per symbol (1M–All); latest-session movers
(`v_top_gainers`); the `pipeline_runs` audit log; data freshness (`v_data_freshness`); volume spikes
(`v_volume_spikes`); and the same quality checks the DAG runs (`transform/quality.py`). Browsers
receive updates through Server-Sent Events (`/api/events`). If PostgreSQL goes away, the page shows a
banner and recovers by itself.

Settings: `LIVE_HOST` (default `127.0.0.1`), `LIVE_PORT` (`8050`), `LIVE_POLL_SECONDS` (`5`).
Details, endpoints and design decisions: [docs/10_live_dashboard.md](./docs/10_live_dashboard.md).
Review notes on where the concept PDF and the code differ: [docs/11_concept_vs_code_gaps.md](./docs/11_concept_vs_code_gaps.md).

![Live dashboard](./docs/screenshots/live_dashboard.png)
