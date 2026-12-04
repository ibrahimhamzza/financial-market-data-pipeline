# Data Quality Report — Financial Market Data Pipeline

**Project:** Automated Financial Market Data Pipeline (DEPI Data Engineering Track)  
**Report date:** 2026-12-04  
**Data snapshot:** 2025-10-28 to 2026-12-03 · **8 symbols** · 2,216 daily bars  
**Database:** PostgreSQL `financial_db` (`raw_market_data`, `transformed_market_data`, `pipeline_runs`)  
**Author:** Team A–D (see [03_task_assignment_and_roles.md](./03_task_assignment_and_roles.md))

---

## Executive summary

The pipeline holds **2,216 raw and 2,216 transformed daily bars** for eight US equities over **277 XNYS sessions** (2025-10-28 → 2026-12-03). Coverage is **100%** for every symbol, with **0 duplicate keys, 0 OHLC violations, 0 null required prices, 0 orphan rows and 0 close-price mismatches**. Data is **0 trading sessions behind** the last completed XNYS session (2026-12-03); the only calendar-day difference is the current session, which has not yet closed.

The audit log contains **6 runs: 5 successful and 1 failed**. The failed row is the stale 28 October run that was deliberately closed during audit repair; it does not represent a failed data load. The two data-bearing runs loaded **2,216** rows in total. The other three runs (one CLI and two Airflow-triggered) correctly recorded *no new data*.

One legacy gap was found and repaired before this report: eight rows dated 2026-10-27 had NULL metrics because that one-day incremental batch was transformed without its preceding history. All 2,216 metric rows were recomputed from raw history on 4 December; remaining NULLs are the expected moving-average/volatility warm-up only.

---

## 1. Scope and data profile

| Item | Value |
|---|---|
| Symbols | AAPL, MSFT, GOOGL, AMZN, META, TSLA, NVDA, JPM |
| Frequency | One daily OHLCV bar per symbol per XNYS session |
| Loaded period | 2025-10-28 → 2026-12-03 |
| XNYS sessions in period | 277 |
| Raw rows | 2,216 |
| Transformed rows | 2,216 |
| Expected rows (8 × 277) | 2,216 |
| Raw completeness | 100.00% |
| Latest load timestamp | 2026-12-04 11:03:18 |

The raw layer is the vendor response normalised to one row per `(symbol, trade_date)`. The transformed layer is a strict 1:1 projection: every transformed row has a raw row and carries the same close price.

### Per-symbol coverage

| Symbol | Bars | XNYS sessions | Coverage | First date | Last date | Missing sessions |
|---|---:|---:|---:|---|---|---:|
| AAPL | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| MSFT | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| GOOGL | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| AMZN | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| META | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| TSLA | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| NVDA | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |
| JPM | 277 | 277 | 100.0% | 2025-10-28 | 2026-12-03 | 0 |

**Interpretation:** all symbols have the full 277-session history. There are no missing weekdays, long-weekend gaps, or symbol-specific holes.

![Per-symbol coverage](charts/quality/coverage.png)

---

## 2. Methodology

**Source of truth.** Every number in this report is computed by SQL against the live `financial_db`; no value is hand-entered. The reproducible builder is `scripts/build_quality_report.py`, and the read-only analysis is mirrored in `notebooks/01_data_quality_report.ipynb`.

**Calendar.** Expected sessions come from the official XNYS calendar (`exchange_calendars`), not from a count of weekdays. This correctly excludes US market holidays and does not penalise the pipeline for weekends.

**Definitions.**

| Check | Definition |
|---|---|
| Duplicate key | More than one row for the same `(symbol, trade_date)` in a table |
| OHLC violation | `high < low`, open/close outside `[low, high]`, non-positive price, or negative volume |
| Null required field | NULL in `symbol`, `trade_date`, OHLC, or volume |
| Freshness | Calendar days and XNYS sessions between `MAX(trade_date)` and the last completed session |
| Return outlier | Daily return more than 3 standard deviations from that symbol's own mean |
| Volume spike | `volume_ratio ≥ 1.5` (volume divided by its trailing 7-session average) |
| Max drawdown | Worst peak-to-trough decline in the symbol's loaded history |

**Expected NULLs.** Moving averages and volatility use complete windows (`min_periods` equal to the window). The first 1/6/19/49/20 rows per symbol are therefore NULL by design; these are isolated from genuine gaps in §4.

**Freshness reference.** The report was generated at 2026-12-04T11:32:30 before the 4 December US close. The last completed XNYS session is therefore 2026-12-03, which matches `MAX(trade_date)`.

---

## 3. Integrity checks

| Check | Result | Status |
|---|---:|---|
| Raw duplicate rows | 0 | PASS |
| Transformed duplicate rows | 0 | PASS |
| Raw duplicate business keys | 0 | PASS |
| Transformed duplicate business keys | 0 | PASS |
| OHLC / volume violations | 0 | PASS |
| Zero-volume rows | 0 | PASS |
| Raw NULLs in required columns | 0 | PASS |
| Transformed close ≠ raw close | 0 | PASS |
| Transformed rows without a raw row | 0 | PASS |

The database enforces the same rules independently: `UNIQUE (symbol, trade_date)` on both tables, `CHECK (volume >= 0)`, `CHECK (high_price >= low_price)`, and `CHECK (end_time IS NULL OR end_time >= start_time)`. The nightly `quality_check` task re-runs the duplicate/null/orphan/mismatch checks and fails the DAG if any count is non-zero.

---

## 4. Derived-metric completeness

| Column | NULL rows | NULL rate | Expected warm-up | Unexpected NULLs |
|---|---:|---:|---:|---:|
| `daily_return` | 8 | 0.36% | 8 | 0 |
| `ma_7` | 48 | 2.17% | 48 | 0 |
| `ma_20` | 152 | 6.86% | 152 | 0 |
| `ma_50` | 392 | 17.69% | 392 | 0 |
| `avg_volume_7d` | 48 | 2.17% | 48 | 0 |
| `volume_ratio` | 48 | 2.17% | 48 | 0 |
| `cumulative_return` | 0 | 0.00% | 0 | 0 |
| `volatility_20d` | 160 | 7.22% | 160 | 0 |
| `max_drawdown` | 0 | 0.00% | 0 | 0 |

All NULLs are structural warm-up values; there are **no unexpected gaps** after the 27 October repair. `cumulative_return` and `max_drawdown` are complete for all 2,216 rows because both are defined from the first observation.

---

## 5. Freshness

| Metric | Value |
|---|---|
| Latest trade date | 2026-12-03 |
| Last completed XNYS session | 2026-12-03 |
| Calendar days behind | 1 |
| XNYS sessions behind | 0 |
| Latest load timestamp | 2026-12-04 11:03:18 |
| Last pipeline run | 2026-12-04 10:02:18 |

**Result: PASS.** The database is current through the last completed session. The one-day difference is today's open session (2026-12-04), which the DAG will load after the 18:00 America/New_York close.

### Price and moving averages

![Close price with MA 7/20/50](charts/quality/price_ma.png)

Each panel shows one symbol's close with its 7-, 20- and 50-session moving averages. The warm-up
gaps at the start of each series are the expected NULLs documented in §4; the lines are continuous
from bar 50 onward.

---

## 6. Return outliers

Using a per-symbol 3σ rule, **26 of 2,208 returns (1.18%)** are statistical outliers. These are review candidates, not automatically errors: genuine earnings gaps, guidance changes, and corporate actions can produce large moves. No outlier is removed by the pipeline; OHLC validity is checked separately.

| Symbol | Date | Daily return | z-score | Volume ratio |
|---|---|---:|---:|---:|
| NVDA | 2026-11-23 | 31.48% | +9.74 | 1.71x |
| MSFT | 2026-07-30 | 15.51% | +7.43 | 2.54x |
| AMZN | 2026-07-31 | 15.32% | +6.79 | 2.06x |
| TSLA | 2026-07-23 | -14.52% | -4.85 | 2.65x |
| NVDA | 2026-11-20 | -14.01% | -4.31 | 1.40x |
| GOOGL | 2026-10-29 | -12.64% | -5.80 | 2.97x |
| TSLA | 2026-11-23 | 11.46% | +3.82 | 1.42x |
| META | 2026-09-21 | 11.34% | +4.20 | 2.06x |
| META | 2025-10-30 | -11.33% | -4.18 | — |
| TSLA | 2026-11-05 | -10.77% | -3.60 | 1.87x |

The full return distribution has mean **0.019%**, standard deviation **2.379%**, minimum **-14.52%** and maximum **31.48%**. The box plot shows no symbol with a systematically different median.

![Return distribution](charts/quality/returns.png)

---

## 7. Volume spikes

`volume_ratio` compares each session's volume with the trailing seven-session average. **141 sessions (6.36% of all rows)** exceed 1.5×, **34** exceed 2×, and **0** exceed 3×. The maximum is **2.97×** (GOOGL on 2026-10-29).

| Symbol | Date | Close | 7-day avg volume | Ratio |
|---|---|---:|---:|---:|
| GOOGL | 2026-10-29 | $283.82 | 47,121,397 | 2.97x |
| META | 2026-04-30 | $611.91 | 18,479,343 | 2.86x |
| AAPL | 2026-06-26 | $283.78 | 92,495,600 | 2.83x |
| MSFT | 2026-01-29 | $433.50 | 46,509,414 | 2.77x |
| AMZN | 2026-06-26 | $232.69 | 92,230,729 | 2.69x |
| MSFT | 2026-06-26 | $372.97 | 69,201,600 | 2.69x |
| TSLA | 2026-07-23 | $319.69 | 43,586,114 | 2.65x |
| MSFT | 2026-07-30 | $451.10 | 43,392,443 | 2.54x |
| AAPL | 2025-12-19 | $273.67 | 58,177,143 | 2.49x |
| META | 2025-12-19 | $658.77 | 20,395,386 | 2.45x |

Spikes cluster on event dates (for example 2026-06-26 for AAPL/AMZN/MSFT and 2026-07-23 for TSLA). The `v_volume_spikes` view exposes every observation at or above 1.5× for analyst review.

![Volume spikes](charts/quality/volume.png)

---

## 8. Drawdown and volatility

| Symbol | Latest close | Max drawdown |
|---|---:|---:|
| NVDA | $150.57 | -47.53% |
| TSLA | $424.76 | -39.10% |
| MSFT | $467.11 | -34.91% |
| GOOGL | $291.71 | -34.11% |
| META | $627.51 | -30.06% |
| AMZN | $258.78 | -21.74% |
| JPM | $320.91 | -15.47% |
| AAPL | $346.85 | -13.82% |

The deepest drawdown in the loaded window is **-47.53%**; the median latest drawdown is **-32.08%**. Twenty-day volatility ranges from **0.60%** to **8.75%** (median **1.98%**), with NVDA the highest-volatility name on the latest session.

![Max drawdown](charts/quality/drawdown.png)

![Normalised performance](charts/quality/performance.png)

---

## 9. Pipeline run history

| ID | Start | Status | Symbols | Rows inserted | Duration (s) | Error |
|---:|---|---|---:|---:|---:|---|
| 1 | 2026-10-28 13:28:13 | failed | 0 | 0 | — | Marked stale: run never finished |
| 2 | 2026-10-28 13:31:37 | success | 8 | 2,008 | 15.40 | — |
| 3 | 2026-10-28 13:33:43 | success | 8 | 0 | 24.91 | — |
| 4 | 2026-12-04 09:53:51 | success | 8 | 208 | 12.49 | — |
| 5 | 2026-12-04 10:01:52 | success | 0 | 0 | 20.23 | — |
| 6 | 2026-12-04 10:02:18 | success | 0 | 0 | 19.48 | — |

| Run metric | Value |
|---|---:|
| Total runs | 6 |
| Successful | 5 |
| Failed | 1 |
| Still running | 0 |
| Rows inserted (all successful runs) | 2,216 |
| Median successful duration | 19.48 s |
| Fastest / slowest success | 12.49 s / 24.91 s |

Run **#2** performed the 2,008-row backfill (8 symbols × 251 sessions) in 15.40 s. Run **#4** loaded the remaining 208 rows (26 sessions × 8 symbols) through 2026-12-03 in 12.49 s. Runs **#3**, **#5** and **#6** correctly inserted zero rows because the watermark was already current. Run **#1** is the stale 28 October row closed by `mark_stale_runs()`; its `failed` status is audit hygiene, not a data loss event.

The 12.49-second incremental run is far inside the 10-minute NFR target. The two Airflow-triggered runs (20.23 s and 19.48 s) include DAG task overhead; both finished successfully.

![Pipeline runs](charts/quality/runs.png)

---

## 10. Findings

| # | Severity | Finding | Evidence | Remediation |
|---:|---|---|---|---|
| F1 | Resolved | Eight 2026-10-27 rows had NULL metrics after a one-day incremental batch | `daily_return` NULL on 2026-10-27 for all symbols | Recompute all metrics from raw history; verified 0 unexpected NULLs |
| F2 | Info | 26 statistical return outliers (1.18%) | NVDA +31.48% on 2026-11-23 is the largest | Flagged for analyst review; not deleted, because large moves may be genuine |
| F3 | Info | 140 volume observations at or above 1.5× | Max 2.97× (GOOGL, 2026-10-29) | Exposed through `v_volume_spikes`; no action required |
| F4 | Resolved | Run #1 was left `running` on 28 October | `end_time` was NULL until 4 December | `mark_stale_runs()` closed it as `failed` with an explicit message |
| F5 | Pass | No duplicate keys, OHLC violations, null prices, orphan rows or close mismatches | Integrity table in §3 | Constraints and nightly quality gate remain in place |

No data-quality check failed on the current snapshot. The only anomaly found in this review was F1, and it was repaired before publication.

---

## 11. Controls and remediation

1. **Database constraints** prevent duplicate business keys, negative volume, inverted high/low, and impossible run timestamps.
2. **One transaction per load** inserts raw and transformed rows together, so the incremental watermark cannot advance without metrics.
3. **Nightly `quality_check`** fails the DAG on duplicates, null closes, invalid prices, orphan rows, or close mismatches.
4. **Audit log** records start/end, status, rows, duration and error for every CLI or Airflow execution; stale `running` rows are closed automatically after 60 minutes.
5. **Freshness view** (`v_data_freshness`) and the live dashboard expose staleness without querying production tables by hand.
6. **Metric repair** was performed once from immutable raw history; the script and this report make the correction reproducible.

---

## 12. Reproducibility

```bash
# 1. Read-only quality report (Markdown + charts + JSON + PDF)
.venv/bin/python scripts/build_quality_report.py

# 2. Executed notebook with the same checks
.venv/bin/jupyter nbconvert --execute --to notebook --inplace notebooks/01_data_quality_report.ipynb

# 3. Analytical SQL evidence
.venv/bin/python scripts/run_analytics.py
```

Artifacts: this report, `docs/Data_Quality_Report.pdf`, `docs/charts/quality/*.png`, `docs/results/quality_metrics.json`, `docs/Analytical_SQL_Results.md`, and `notebooks/01_data_quality_report.ipynb`.

---

*Prepared from PostgreSQL `financial_db` on 2026-12-04T11:32:30.*
