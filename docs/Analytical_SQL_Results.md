# Analytical SQL Results

**Database:** PostgreSQL `financial_db`  
**Snapshot:** 2025-10-28 to 2026-12-03 · 2,216 transformed rows  
**Source:** [`database/analytics.sql`](../database/analytics.sql) — 10 queries using CTEs and window functions  
**Execution:** read-only `SELECT` statements via `scripts/run_analytics.py`  
**Result date:** 2026-12-04

Every query below was executed against the live database. Full result sets are linked as CSV;
the tables show the first rows so the report stays readable.

## Summary

| Query | Business question | Rows returned | CSV |
|---|---|---:|---|
| Q1 | Top 3 best-performing days per symbol (last 90 days) | 24 | [q1.csv](./results/sql/q1.csv) |
| Q2 | Day-over-day change recomputed with LAG | 2,216 | [q2.csv](./results/sql/q2.csv) |
| Q3 | What happens after a drop of 3% or more? | 159 | [q3.csv](./results/sql/q3.csv) |
| Q4 | Close versus its own 20-day average | 2,064 | [q4.csv](./results/sql/q4.csv) |
| Q5 | Latest-month performance leaderboard | 8 | [q5.csv](./results/sql/q5.csv) |
| Q6 | Bar sequence number in each symbol's history | 2,216 | [q6.csv](./results/sql/q6.csv) |
| Q7 | Pipeline run health | 6 | [q7.csv](./results/sql/q7.csv) |
| Q8 | Gaps in the loaded history | 0 | [q8.csv](./results/sql/q8.csv) |
| Q9 | Risk ranking on the latest session | 8 | [q9.csv](./results/sql/q9.csv) |
| Q10 | Worst drawdown by symbol | 8 | [q10.csv](./results/sql/q10.csv) |

## Query details

### Q1 — Top 3 best-performing days per symbol (last 90 days)

**Purpose.** Business meaning: which sessions produced the biggest one-day gains, so analysts can look for the news/events behind them. Uses: CTE + RANK() OVER (PARTITION BY symbol)

<details><summary>SQL</summary>

```sql
WITH ranked AS (
    SELECT
        symbol,
        trade_date,
        daily_return,
        close_price,
        RANK() OVER (
            PARTITION BY symbol
            ORDER BY daily_return DESC NULLS LAST
        ) AS return_rank
    FROM transformed_market_data
    WHERE trade_date >= (SELECT MAX(trade_date) FROM transformed_market_data) - INTERVAL '90 days'
)
SELECT
    symbol,
    trade_date,
    ROUND(daily_return * 100, 2) AS return_pct,
    close_price,
    return_rank
FROM ranked
WHERE return_rank <= 3
ORDER BY symbol, return_rank, trade_date;
```

</details>

**Rows returned:** 24  
**Full result:** [`q1.csv`](./results/sql/q1.csv)

| symbol | trade_date | return_pct | close_price | return_rank |
|---|---|---|---|---|
| AAPL | 2026-11-04 | 5.31 | 349.51 | 1 |
| AAPL | 2026-09-10 | 3.56 | 326.57 | 2 |
| AAPL | 2026-11-09 | 2.43 | 350.69 | 3 |
| AMZN | 2026-11-04 | 6.12 | 266.03 | 1 |
| AMZN | 2026-10-19 | 4.98 | 262.45 | 2 |
| AMZN | 2026-11-27 | 3.96 | 254.12 | 3 |
| GOOGL | 2026-11-30 | 7.35 | 295.16 | 1 |
| GOOGL | 2026-11-23 | 6.34 | 282.1 | 2 |

**Reading the result.** The 90-day window is measured from `MAX(trade_date)`, so the result stays populated even when the query is run on a weekend or holiday. Rank 1 is the best session for each symbol in that window; ties would share a rank.

---

### Q2 — Day-over-day change recomputed with LAG

**Purpose.** Business meaning: independent cross-check of the Python daily_return, plus the previous close next to today's close for quick eyeballing. Uses: CTE + LAG() OVER (PARTITION BY symbol ORDER BY trade_date)

<details><summary>SQL</summary>

```sql
WITH with_prev AS (
    SELECT
        symbol,
        trade_date,
        close_price,
        LAG(close_price) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_close
    FROM transformed_market_data
)
SELECT
    symbol,
    trade_date,
    close_price,
    prev_close,
    ROUND((close_price - prev_close) / NULLIF(prev_close, 0) * 100, 2) AS sql_daily_return_pct
FROM with_prev
ORDER BY symbol, trade_date;
```

</details>

**Rows returned:** 2,216  
**Full result:** [`q2.csv`](./results/sql/q2.csv)

| symbol | trade_date | close_price | prev_close | sql_daily_return_pct |
|---|---|---|---|---|
| AAPL | 2025-10-28 | 269 |  |  |
| AAPL | 2025-10-29 | 269.7 | 269 | 0.26 |
| AAPL | 2025-10-30 | 271.4 | 269.7 | 0.63 |
| AAPL | 2025-10-31 | 270.37 | 271.4 | -0.38 |
| AAPL | 2025-11-03 | 269.05 | 270.37 | -0.49 |
| AAPL | 2025-11-04 | 270.04 | 269.05 | 0.37 |
| AAPL | 2025-11-05 | 270.14 | 270.04 | 0.04 |
| AAPL | 2025-11-06 | 269.77 | 270.14 | -0.14 |

**Reading the result.** 2,216 rows: one per bar, including the first bar of each symbol where `prev_close` is NULL. Of the 2,208 comparable returns, 2,202 match the Python `daily_return` exactly at two decimals; the other 6 differ by 0.01 percentage point because close prices are stored with four decimals.

---

### Q3 — What happens after a drop of 3% or more?

**Purpose.** Business meaning: tests the "dip then bounce" idea — do large one-day drops tend to reverse the next session or keep falling? Uses: CTE + LEAD() OVER (PARTITION BY symbol ORDER BY trade_date)

<details><summary>SQL</summary>

```sql
WITH with_neighbors AS (
    SELECT
        symbol,
        trade_date,
        daily_return,
        LEAD(daily_return) OVER (PARTITION BY symbol ORDER BY trade_date) AS next_return
    FROM transformed_market_data
)
SELECT
    symbol,
    trade_date,
    ROUND(daily_return * 100, 2) AS drop_pct,
    ROUND(next_return * 100, 2)  AS next_day_pct,
    CASE
        WHEN next_return IS NULL THEN 'no next session yet'
        WHEN next_return > 0     THEN 'rebound'
        ELSE 'continued down'
    END AS next_day_outcome
FROM with_neighbors
WHERE daily_return <= -0.03
ORDER BY trade_date DESC, daily_return;
```

</details>

**Rows returned:** 159  
**Full result:** [`q3.csv`](./results/sql/q3.csv)

| symbol | trade_date | drop_pct | next_day_pct | next_day_outcome |
|---|---|---|---|---|
| NVDA | 2026-12-02 | -3.16 | -0.76 | continued down |
| NVDA | 2026-11-25 | -3.91 | 0.8 | rebound |
| AMZN | 2026-11-25 | -3.12 | 3.96 | rebound |
| NVDA | 2026-11-24 | -5.86 | -3.91 | continued down |
| NVDA | 2026-11-20 | -14.01 | 31.48 | rebound |
| TSLA | 2026-11-20 | -7.64 | 11.46 | rebound |
| META | 2026-11-20 | -5.93 | 6.55 | rebound |
| AMZN | 2026-11-20 | -4.1 | 3.47 | rebound |

**Reading the result.** Every session with a daily loss of at least 3%. The `next_day_outcome` column separates rebounds from continued declines and flags the most recent session when no next bar exists.

---

### Q4 — Close versus its own 20-day average

**Purpose.** Business meaning: a close far ABOVE its 20-day average = stretched uptrend; far BELOW = oversold. Only complete 20-bar windows are shown, because an average over 3 or 7 bars (the first rows of a symbol) is not a 20-day MA. Uses: AVG() OVER with ROWS frame, COUNT() OVER, named WINDOW clause

<details><summary>SQL</summary>

```sql
WITH ma AS (
    SELECT
        symbol,
        trade_date,
        close_price,
        COUNT(*)         OVER w AS bars_in_window,
        AVG(close_price) OVER w AS ma_20_sql
    FROM transformed_market_data
    WINDOW w AS (
        PARTITION BY symbol
        ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    )
)
SELECT
    symbol,
    trade_date,
    close_price,
    ROUND(ma_20_sql, 4)                                         AS ma_20_sql,
    ROUND(close_price - ma_20_sql, 4)                           AS distance_from_ma20,
    ROUND((close_price - ma_20_sql) / NULLIF(ma_20_sql, 0) * 100, 2) AS distance_pct
FROM ma
WHERE bars_in_window = 20
ORDER BY symbol, trade_date DESC;
```

</details>

**Rows returned:** 2,064  
**Full result:** [`q4.csv`](./results/sql/q4.csv)

| symbol | trade_date | close_price | ma_20_sql | distance_from_ma20 | distance_pct |
|---|---|---|---|---|---|
| AAPL | 2026-12-03 | 346.85 | 351.0845 | -4.2345 | -1.21 |
| AAPL | 2026-12-02 | 350.95 | 351.2175 | -0.2675 | -0.08 |
| AAPL | 2026-12-01 | 351.19 | 350.265 | 0.925 | 0.26 |
| AAPL | 2026-11-30 | 354 | 349.6215 | 4.3785 | 1.25 |
| AAPL | 2026-11-27 | 358.54 | 349.153 | 9.387 | 2.69 |
| AAPL | 2026-11-25 | 355.58 | 348.6715 | 6.9085 | 1.98 |
| AAPL | 2026-11-24 | 354.07 | 348.084 | 5.986 | 1.72 |
| AAPL | 2026-11-23 | 349.08 | 347.7355 | 1.3445 | 0.39 |

**Reading the result.** Only complete 20-bar windows are returned (`bars_in_window = 20`), so early history is excluded. A positive distance means the close is above its 20-day average.

---

### Q5 — Latest-month performance leaderboard

**Purpose.** Business meaning: month-to-date leaderboard (first close of the month vs the most recent close), the kind of table a portfolio review opens with. Uses: multi-step CTEs + RANK() OVER (ORDER BY ...)

<details><summary>SQL</summary>

```sql
WITH latest_month AS (
    SELECT DATE_TRUNC('month', MAX(trade_date))::date AS month_start
    FROM transformed_market_data
),
month_bounds AS (
    SELECT
        t.symbol,
        MIN(t.trade_date) AS first_day,
        MAX(t.trade_date) AS last_day
    FROM transformed_market_data t
    CROSS JOIN latest_month lm
    WHERE t.trade_date >= lm.month_start
    GROUP BY t.symbol
),
month_prices AS (
    SELECT
        b.symbol,
        f.close_price AS start_close,
        l.close_price AS end_close
    FROM month_bounds b
    JOIN transformed_market_data f ON f.symbol = b.symbol AND f.trade_date = b.first_day
    JOIN transformed_market_data l ON l.symbol = b.symbol AND l.trade_date = b.last_day
)
SELECT
    symbol,
    start_close,
    end_close,
    ROUND((end_close - start_close) / NULLIF(start_close, 0) * 100, 2) AS month_return_pct,
    RANK() OVER (ORDER BY (end_close - start_close) / NULLIF(start_close, 0) DESC) AS month_rank
FROM month_prices
ORDER BY month_rank;
```

</details>

**Rows returned:** 8  
**Full result:** [`q5.csv`](./results/sql/q5.csv)

| symbol | start_close | end_close | month_return_pct | month_rank |
|---|---|---|---|---|
| TSLA | 424.46 | 424.76 | 0.07 | 1 |
| JPM | 324.11 | 320.91 | -0.99 | 2 |
| AAPL | 351.19 | 346.85 | -1.24 | 3 |
| AMZN | 262.48 | 258.78 | -1.41 | 4 |
| MSFT | 475.46 | 467.11 | -1.76 | 5 |
| GOOGL | 299.975 | 291.71 | -2.76 | 6 |
| META | 647.97 | 627.51 | -3.16 | 7 |
| NVDA | 156.67 | 150.57 | -3.89 | 8 |

**Reading the result.** Month-to-date performance for the latest month in the data. `month_rank = 1` is the strongest symbol; the return is measured from the first close of the month to the latest close.

---

### Q6 — Bar sequence number in each symbol's history

**Purpose.** Business meaning: data-completeness check / pagination helper — the highest bar_number per symbol is how many trading days we hold for it. Uses: ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date)

<details><summary>SQL</summary>

```sql
SELECT
    symbol,
    trade_date,
    close_price,
    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date) AS bar_number
FROM raw_market_data
ORDER BY symbol, trade_date;
```

</details>

**Rows returned:** 2,216  
**Full result:** [`q6.csv`](./results/sql/q6.csv)

| symbol | trade_date | close_price | bar_number |
|---|---|---|---|
| AAPL | 2025-10-28 | 269 | 1 |
| AAPL | 2025-10-29 | 269.7 | 2 |
| AAPL | 2025-10-30 | 271.4 | 3 |
| AAPL | 2025-10-31 | 270.37 | 4 |
| AAPL | 2025-11-03 | 269.05 | 5 |
| AAPL | 2025-11-04 | 270.04 | 6 |
| AAPL | 2025-11-05 | 270.14 | 7 |
| AAPL | 2025-11-06 | 269.77 | 8 |

**Reading the result.** One row per raw bar with a `ROW_NUMBER` per symbol. The maximum `bar_number` per symbol is the number of sessions held; all eight symbols reach 277.

---

### Q7 — Pipeline run health

**Purpose.** Business meaning: is the nightly job healthy? Shows each run's duration, rows loaded versus the average of the last 5 runs, and whether the previous run failed. An incremental run that loads 0 rows is normal on weekends. Uses: LAG() and AVG() OVER on pipeline_runs

<details><summary>SQL</summary>

```sql
SELECT
    id,
    start_time,
    end_time,
    status,
    rows_inserted,
    ROUND(duration_seconds::numeric, 2) AS duration_s,
    ROUND(AVG(rows_inserted) OVER (
        ORDER BY start_time
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ), 1) AS avg_rows_last_5_runs,
    LAG(status) OVER (ORDER BY start_time) AS previous_run_status
FROM pipeline_runs
ORDER BY start_time DESC;
```

</details>

**Rows returned:** 6  
**Full result:** [`q7.csv`](./results/sql/q7.csv)

| id | start_time | end_time | status | rows_inserted | duration_s | avg_rows_last_5_runs | previous_run_status |
|---|---|---|---|---|---|---|---|
| 6 | 2026-12-04 | 2026-12-04 | success | 0 | 19.48 | 443.2 | success |
| 5 | 2026-12-04 | 2026-12-04 | success | 0 | 20.23 | 443.2 | success |
| 4 | 2026-12-04 | 2026-12-04 | success | 208 | 12.49 | 554 | success |
| 3 | 2026-10-28 | 2026-10-28 | success | 0 | 24.91 | 669.3 | success |
| 2 | 2026-10-28 | 2026-10-28 | success | 2008 | 15.4 | 1,004 | failed |
| 1 | 2026-10-28 | 2026-12-04 | failed | 0 |  | 0 | None |

**Reading the result.** Run-level health with a five-run moving average and the previous run's status. The stale run #1 is visible as `failed`; no-new-data runs show zero rows, which is expected.

---

### Q8 — Gaps in the loaded history

**Purpose.** Business meaning: data-quality check tied to incremental loading. A gap of more than 4 calendar days (a long weekend is at most 4) means sessions were skipped, e.g. a failed run or API outage that the watermark stepped over. Uses: LAG(trade_date) to measure the distance between consecutive bars

<details><summary>SQL</summary>

```sql
WITH spaced AS (
    SELECT
        symbol,
        trade_date,
        LAG(trade_date) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_date
    FROM raw_market_data
)
SELECT
    symbol,
    prev_date                  AS gap_starts_after,
    trade_date                 AS gap_ends_on,
    (trade_date - prev_date)   AS calendar_days_between
FROM spaced
WHERE prev_date IS NOT NULL
  AND (trade_date - prev_date) > 4
ORDER BY calendar_days_between DESC, symbol;
```

</details>

**Rows returned:** 0  
**Full result:** [`q8.csv`](./results/sql/q8.csv)

_No rows returned._

**Reading the result.** No rows means there are no calendar gaps longer than four days between consecutive bars. Long weekends (up to four days) are therefore not false positives.

---

### Q9 — Risk ranking on the latest session

**Purpose.** Business meaning: which stocks are the most volatile right now, relative to the other symbols we track? Uses: DENSE_RANK() and PERCENT_RANK() over the latest trade_date

<details><summary>SQL</summary>

```sql
SELECT
    symbol,
    trade_date,
    ROUND(volatility_20d * 100, 2)                                   AS volatility_20d_pct,
    DENSE_RANK() OVER (ORDER BY volatility_20d DESC)                 AS risk_rank,
    ROUND(PERCENT_RANK() OVER (ORDER BY volatility_20d)::numeric, 2) AS risk_percentile
FROM transformed_market_data
WHERE trade_date = (SELECT MAX(trade_date) FROM transformed_market_data)
  AND volatility_20d IS NOT NULL
ORDER BY risk_rank;
```

</details>

**Rows returned:** 8  
**Full result:** [`q9.csv`](./results/sql/q9.csv)

| symbol | trade_date | volatility_20d_pct | risk_rank | risk_percentile |
|---|---|---|---|---|
| NVDA | 2026-12-03 | 8.71 | 1 | 1 |
| TSLA | 2026-12-03 | 4.72 | 2 | 0.86 |
| META | 2026-12-03 | 3.15 | 3 | 0.71 |
| GOOGL | 2026-12-03 | 2.94 | 4 | 0.57 |
| AMZN | 2026-12-03 | 2.54 | 5 | 0.43 |
| JPM | 2026-12-03 | 1.71 | 6 | 0.29 |
| MSFT | 2026-12-03 | 1.64 | 7 | 0.14 |
| AAPL | 2026-12-03 | 1.23 | 8 | 0 |

**Reading the result.** Risk ranking on 2026-12-03: `risk_rank = 1` is the highest 20-day volatility. `PERCENT_RANK` places each symbol relative to the other seven.

---

### Q10 — Worst drawdown by symbol

**Purpose.** Business meaning: risk screen — how far below its prior peak has each stock fallen at its worst point, and how does that compare with the latest close? Uses: persisted max_drawdown metric + DISTINCT ON (latest row per symbol)

<details><summary>SQL</summary>

```sql
WITH latest AS (
    SELECT DISTINCT ON (symbol)
        symbol,
        trade_date,
        close_price,
        max_drawdown
    FROM transformed_market_data
    ORDER BY symbol, trade_date DESC
)
SELECT
    symbol,
    trade_date AS latest_trade_date,
    close_price,
    ROUND(max_drawdown * 100, 2) AS max_drawdown_pct,
    RANK() OVER (ORDER BY max_drawdown ASC NULLS LAST) AS drawdown_rank
FROM latest
ORDER BY drawdown_rank, symbol;
```

</details>

**Rows returned:** 8  
**Full result:** [`q10.csv`](./results/sql/q10.csv)

| symbol | latest_trade_date | close_price | max_drawdown_pct | drawdown_rank |
|---|---|---|---|---|
| NVDA | 2026-12-03 | 150.57 | -47.53 | 1 |
| TSLA | 2026-12-03 | 424.76 | -39.1 | 2 |
| MSFT | 2026-12-03 | 467.11 | -34.91 | 3 |
| GOOGL | 2026-12-03 | 291.71 | -34.11 | 4 |
| META | 2026-12-03 | 627.51 | -30.06 | 5 |
| AMZN | 2026-12-03 | 258.78 | -21.74 | 6 |
| JPM | 2026-12-03 | 320.91 | -15.47 | 7 |
| AAPL | 2026-12-03 | 346.85 | -13.82 | 8 |

**Reading the result.** Worst peak-to-trough decline observed anywhere in each symbol's loaded history. `drawdown_rank = 1` is the deepest drawdown (most negative).

---

## Views and indexes

`database/views.sql` defines the reusable analyst views. They were verified against the same snapshot:

- `v_latest_prices`: 8 rows
- `v_top_gainers`: 2,208 rows
- `v_volume_spikes`: 141 rows
- `v_data_freshness`: 8 rows

| View | Rows |
|---|---:|
| `v_latest_prices` | 8 |
| `v_top_gainers` | 2,208 |
| `v_volume_spikes` | 141 |
| `v_data_freshness` | 8 |

**Indexes present:** `idx_pipeline_runs_date`, `idx_raw_symbol_date`, `idx_raw_symbol_date_close`, `idx_transformed_symbol_date`, `idx_transformed_symbol_date_close`, `pipeline_runs_pkey`, `raw_market_data_pkey`, `transformed_market_data_pkey`, `uq_raw_symbol_date`, `uq_transformed_symbol_date`.

## Verification

```bash
.venv/bin/python scripts/run_analytics.py
```

The script fails if `analytics.sql` no longer contains between 8 and 12 queries, if any
statement errors, or if a query returns no rows unexpectedly. All ten queries completed
successfully on the snapshot above.
