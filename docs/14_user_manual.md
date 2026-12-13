# User Manual

**Audience:** operator, analyst, or teammate running the pipeline on a workstation.  
**Verified environment:** Linux, Python 3.10, PostgreSQL 14.24 (14+ supported), Apache Airflow 2.8.1, 4 December 2026.

---

## 1. What you can do

| Task | Command / entry point |
|---|---|
| Run the pipeline once | `python pipeline.py` |
| Run the scheduled DAG | Airflow UI at `http://localhost:8081` |
| Inspect prices and runs | `python -m live.server` → `http://127.0.0.1:8050` |
| Re-run quality evidence | `python scripts/build_quality_report.py` |
| Run analytical SQL | `python scripts/run_analytics.py` |
| Open the notebook | `jupyter lab notebooks/01_data_quality_report.ipynb` |
| Run all tests | `python -m pytest -q` |

All commands below assume the virtual environment is active and the terminal is in the repository
root:

```bash
cd ~/Projects/financial-market-data-pipeline
source .venv/bin/activate
```

---

## 2. First-time setup

### 2.1 Check the prerequisites

```bash
python --version                 # 3.10.x
psql --version   # PostgreSQL 14+ (verified on 14.24)
pg_isready                       # "accepting connections"
```

### 2.2 Install dependencies

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2.3 Create `.env`

```bash
cp .env.example .env
```

Edit `.env`:

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=financial_db
DB_USER=pipeline_app
DB_PASSWORD=<your strong password>
DATA_SOURCE=yfinance
SYMBOLS=AAPL,MSFT,GOOGL,AMZN,META,TSLA,NVDA,JPM
```

Use `DATA_SOURCE=alphavantage` and set `ALPHA_VANTAGE_API_KEY` to exercise the official REST path.
Never commit `.env`; the repository ignores it.

### 2.4 Create the database

```bash
sudo -u postgres psql -c "CREATE ROLE pipeline_app LOGIN PASSWORD '<your strong password>';"
sudo -u postgres psql -c "CREATE DATABASE financial_db OWNER pipeline_app;"
python -m database.init_db
```

Use the same password as `.env`, and skip the `CREATE` commands if the role and database already
exist. `sudo -u postgres` is needed because Ubuntu's default `psql` uses peer authentication, so
`psql -U postgres` fails for a normal login.

`init_db` applies `database/migrations/*.sql`, then `schema.sql`, then `views.sql`, in one
transaction. It is safe to re-run after pulling changes.

### 2.5 First run

```bash
python pipeline.py
```

On an empty database this backfills the available history for all eight symbols. Expect a log
summary such as `Pipeline complete in 15.4s` and a new `pipeline_runs` row with `status=success`.

> A second run on the same day normally returns `NO_NEW_DATA`; this is recorded as a successful run
> with zero inserted rows. It is not an error.

---

## 3. Running from Airflow

Use three terminals with the same environment:

```bash
export AIRFLOW_HOME=$(pwd)/.airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
```

Terminal 1:

```bash
airflow webserver --port 8081
```

Terminal 2:

```bash
airflow scheduler
```

Terminal 3 (first time only):

```bash
airflow db init
airflow users create \
  --username admin --firstname Admin --lastname User \
  --role Admin --email admin@example.com
```

Open <http://localhost:8081>, log in, unpause **financial_pipeline_dag**, and press **Trigger DAG**.
The graph runs:

```text
extract → validate → transform → load → quality_check
```

The schedule is `0 18 * * 1-5` in **America/New_York**: every weekday at 6 PM Eastern, after the
4 PM close. The DAG is configured with three retries and a five-minute retry delay.

### Run one task in isolation

```bash
airflow tasks test financial_pipeline_dag extract 2026-12-03
airflow tasks test financial_pipeline_dag validate 2026-12-03
airflow tasks test financial_pipeline_dag transform 2026-12-03
airflow tasks test financial_pipeline_dag load 2026-12-03
airflow tasks test financial_pipeline_dag quality_check 2026-12-03
```

Or run the helper: `bash scripts/airflow_task_tests.sh`.

---

## 4. Daily operating procedure

1. **Check the DAG run.** Airflow UI → DAG → Grid. Green means all five tasks succeeded.
2. **Check freshness.** Query `v_data_freshness` or open the dashboard; the latest date should equal
   the last completed XNYS session.
3. **Check the audit row.** The newest `pipeline_runs` row should show `success`, the expected
   `rows_inserted`, and a duration of tens of seconds.
4. **Check quality.** `quality_check` fails the task if duplicates, null closes, invalid OHLC,
   orphan rows, or close mismatches are found. A failed task is visible in the Airflow UI and in
   `pipeline_runs.error_message`.
5. **If a run fails,** read the task log first. API/network errors are retried automatically; a
   persistent failure leaves the watermark unchanged, so the next run re-fetches the same window.

Useful SQL:

```sql
-- Freshness per symbol
SELECT * FROM v_data_freshness ORDER BY symbol;

-- Latest runs
SELECT id, start_time, end_time, status, rows_inserted, duration_seconds, error_message
FROM pipeline_runs ORDER BY start_time DESC LIMIT 10;

-- Latest prices
SELECT * FROM v_latest_prices ORDER BY symbol;
```

---

## 5. Using the live dashboard

```bash
python -m live.server
```

Open <http://127.0.0.1:8050>. The page is read-only and refreshes through Server-Sent Events.

| Panel | What it tells you |
|---|---|
| Summary tiles | Symbols, bar count, latest session, last run, quality status |
| Price + MA | Close with 7/20/50-session averages for one symbol |
| Volume | Volume bars and the trailing seven-session average |
| Daily return | Session return around a zero line |
| Movers | Latest-session ranking from `v_top_gainers` |
| Freshness | Days behind per symbol, flagged above three |
| Pipeline runs | Status, rows, duration, and error text |
| Volume spikes | Observations at or above 1.5× the seven-session average |

Options:

```bash
python -m live.server --port 9000 --poll 2
LIVE_HOST=0.0.0.0 python -m live.server      # trusted network only
```

The dashboard never writes to the database.

---

## 6. Reproducing the analysis

### Notebook

```bash
.venv/bin/jupyter lab notebooks/01_data_quality_report.ipynb
```

To re-execute headlessly:

```bash
.venv/bin/jupyter nbconvert --execute --to notebook --inplace notebooks/01_data_quality_report.ipynb
```

The notebook uses a read-only transaction; it displays coverage, integrity, NULL warm-up,
freshness, outliers, spikes, drawdowns, runs, and five charts.

### Quality report

```bash
.venv/bin/python scripts/build_quality_report.py
```

Outputs:

- `docs/Data_Quality_Report.md`
- `docs/Data_Quality_Report.pdf`
- `docs/charts/quality/*.png`
- `docs/results/quality_metrics.json`

### Analytical SQL

```bash
.venv/bin/python scripts/run_analytics.py
```

Outputs `docs/Analytical_SQL_Results.md` and one CSV per query under `docs/results/sql/`.

---

## 7. Interpreting the data

- **`daily_return`** is `(close_t − close_t−1) / close_t−1`. The first bar of each symbol is NULL.
- **Moving averages** use complete windows: `ma_7` starts on bar 7, `ma_20` on bar 20, `ma_50` on
  bar 50. Early NULLs are expected.
- **`volatility_20d`** needs 20 returns, so it starts on bar 21.
- **`volume_ratio`** above 1.5 is a volume spike; above 2.0 is a strong spike.
- **`max_drawdown`** is the worst peak-to-trough decline observed up to that session.
- **`NO_NEW_DATA`** means the watermark already covers the latest session; zero rows is a valid
  successful outcome.

---

## 8. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Missing required environment variable` | `.env` not loaded or key absent | Copy `.env.example`, fill values, rerun from the repo root |
| `could not connect to server` | PostgreSQL stopped or wrong `DB_*` | Start PostgreSQL, check `pg_isready`, verify `.env` |
| `Unsupported DATA_SOURCE` | Typo in `DATA_SOURCE` | Use `yfinance` or `alphavantage` |
| `column "end_time" does not exist` | Database created from an old schema | `python -m database.init_db` |
| Airflow shows no DAG | `AIRFLOW__CORE__DAGS_FOLDER` not exported | Export it as shown in §3, restart the scheduler |
| Dashboard shows 503 | Database unreachable | Start PostgreSQL; the page recovers automatically |
| `pipeline_runs` row stays `running` | Process killed | `mark_stale_runs()` closes it after 60 minutes, or start a new run |
| No new rows on a weekday | Data already current, holiday, or API empty | Check `MAX(trade_date)` and the extract task log |
| Notebook import error | Kernel launched outside `.venv` | Select the project `.venv` kernel or run through `nbconvert` |

Logs are written to `logs/pipeline.log` and to each Airflow task log. The logger redacts secrets;
never paste `.env` contents into an issue.
