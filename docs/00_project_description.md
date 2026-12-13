# Project Description

**Project:** Automated Financial Market Data Pipeline  
**Program:** Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track  
**Team:** Ibrahim Sayed Muhammed (leader) · Ali Khaled Fawzy Mansour · Bavly Osam Geedy Arean · Emmanuel George Samy Riad

---

## 1. The problem

Financial analysts need a reliable daily history of Open, High, Low, Close, and Volume (OHLCV)
for a fixed group of stocks. Vendor APIs return JSON with inconsistent types, duplicate bars,
missing values, rate limits, and occasional failures. Repeating the download → clean → calculate
→ load cycle by hand is slow, error-prone, and impossible to audit.

## 2. The solution

An automated ETL pipeline for eight US equities:

`AAPL`, `MSFT`, `GOOGL`, `AMZN`, `META`, `TSLA`, `NVDA`, `JPM`

1. **Extract** daily OHLCV from Alpha Vantage's `TIME_SERIES_DAILY` REST endpoint or yfinance,
   with HTTP validation, payload validation, retries, exponential backoff, and a per-symbol
   incremental watermark.
2. **Validate** the staging batch: required columns, symbols, dates, and OHLCV fields.
3. **Transform** with pandas: type normalization, invalid-row removal, deduplication, daily
   returns, 7/20/50-session moving averages, volume statistics, cumulative return, 20-session
   volatility, and maximum drawdown.
4. **Load** raw and transformed rows into PostgreSQL in one transaction with idempotent
   `UNIQUE (symbol, trade_date)` keys.
5. **Check quality** after every load: duplicate keys, null closes, invalid OHLC, orphan
   transformed rows, and close-price mismatches fail the run.
6. **Orchestrate** the five tasks with Airflow on weekdays at **18:00 America/New_York**, after
   the US market close, with three retries.
7. **Analyse** the result through SQL views, ten CTE/window-function queries, an executed
   Jupyter notebook, a data-quality report, a read-only local live dashboard, and a public static snapshot.

```
API → extract → validate → transform → load → quality_check → PostgreSQL
                                                               │
                                      SQL · notebook · dashboard · PDF report
```

## 3. Data and results

The verified database snapshot contains **2,216 raw and 2,216 transformed bars** for the eight
symbols from **2025-10-28 to 2026-12-03** — **277 XNYS sessions**, **100% coverage**, zero
duplicate keys, zero OHLC violations, zero null required prices, and zero orphan or mismatched
rows. The latest completed session is loaded, and the incremental job correctly records
no-new-data runs. Full evidence: [Data Quality Report](./Data_Quality_Report.md) and
[Analytical SQL Results](./Analytical_SQL_Results.md).

## 4. Technology

Python 3.10 · pandas · NumPy · PostgreSQL 14.24 · SQLAlchemy · Apache Airflow 2.8.1 ·
exchange_calendars (XNYS) · Matplotlib · Jupyter · pytest · Mermaid.

## 5. Deliverables

| Area | Artifact |
|---|---|
| Pipeline | `pipeline.py`, `ingestion/`, `transform/`, `database/`, `dags/` |
| Database | `database/schema.sql`, `views.sql`, `analytics.sql`, migrations |
| Orchestration | `dags/financial_pipeline_dag.py` + real Airflow screenshots |
| Quality | [Data Quality Report](./Data_Quality_Report.md) (Markdown + PDF + 7 charts) |
| Analysis | Executed notebook + 10 SQL queries with CSV results |
| Product | Read-only local live dashboard (`live/`) + public snapshot (`docs/app/`) |
| Documentation | This pack, README, ERD, architecture, user manual, deployment guide |
| QA | 147 passing tests, 0 failed, 0 skipped |

Start with the top-level [README](../README.md) for setup, or the
[User Manual](./14_user_manual.md) for day-to-day operation.
