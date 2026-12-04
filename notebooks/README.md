# Notebooks

This folder contains the executed evidence notebook for the pipeline. It is part of the
submission pack, not a scratch workspace.

## `01_data_quality_report.ipynb`

**Purpose:** reproduce the data-quality evidence directly from PostgreSQL `financial_db`
without editing any values by hand.

**Connection:** read-only. The first code cell opens a SQLAlchemy connection and executes
`SET TRANSACTION READ ONLY`; every later query is a `SELECT`. The notebook cannot modify
market data or audit rows.

**Current execution:** 25 cells, 14 code cells, 5 embedded Matplotlib charts, 0 errors.
Outputs are stored in the notebook, so it can be read without re-running it.

**What it covers:**

1. Scope and snapshot (2,216 bars, 8 symbols, 2025-10-28 → 2026-12-03).
2. Per-symbol coverage against the XNYS calendar (277 sessions, 100%).
3. Integrity checks: duplicate keys, OHLC validity, null required prices, orphans, and
   close-price mismatches.
4. NULL metrics and the documented warm-up windows.
5. Freshness versus the last completed session.
6. Return outliers (3σ per symbol).
7. Volume spikes and the 7-session average.
8. Drawdowns and cumulative performance.
9. Pipeline-run history.
10. Five charts: price + moving averages, returns, volume, drawdown, and run timeline.

The same evidence is exported to [`docs/Data_Quality_Report.md`](../docs/Data_Quality_Report.md)
and [`docs/Data_Quality_Report.pdf`](../docs/Data_Quality_Report.pdf).

## Run it

From the repository root, with `.env` configured and PostgreSQL running:

```bash
.venv/bin/jupyter lab notebooks/01_data_quality_report.ipynb
```

Re-execute headlessly and store fresh outputs:

```bash
.venv/bin/jupyter nbconvert --execute --to notebook --inplace \
  notebooks/01_data_quality_report.ipynb
```

The command takes about 10–20 seconds on the verified host. It requires the project
dependencies (`pandas`, `matplotlib`, `exchange_calendars`, `sqlalchemy`, `psycopg2`) and a
populated `financial_db`.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `ModuleNotFoundError: database` | Start the kernel from the repository root, or use the nbconvert command above. |
| Connection refused | Start PostgreSQL and check `DB_*` in `.env`. |
| Empty tables | Run `python pipeline.py` or restore the verified database dump first. |
| Charts missing after a manual run | Use **Run All**; the chart cells are near the end of the notebook. |
