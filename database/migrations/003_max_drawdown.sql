-- Migration 003: persist max_drawdown in transformed_market_data.
-- Why: transform/calculator.py already computes the worst drawdown observed up
-- to each date, but the loader and schema dropped it. Keeping the metric in the
-- warehouse makes risk screening and the live dashboard independent of Python.
-- Nullable by design: rows in a metric warm-up window may not have a drawdown
-- yet (and an older database may contain rows loaded before this migration).
-- Idempotent: adds the column only when missing, and backfills only NULL values.
--   psql -U postgres -d financial_db -f database/migrations/003_max_drawdown.sql

DO $$
BEGIN
    IF to_regclass('transformed_market_data') IS NOT NULL THEN
        ALTER TABLE transformed_market_data
            ADD COLUMN IF NOT EXISTS max_drawdown NUMERIC(10, 6);

        -- Backfill existing history from cumulative_return, which is the wealth
        -- index relative to the symbol's first close. drawdown = wealth - peak
        -- wealth; max_drawdown is the running minimum of that drawdown.
        WITH running_peak AS (
            SELECT
                id,
                symbol,
                trade_date,
                cumulative_return,
                MAX(cumulative_return) OVER (
                    PARTITION BY symbol
                    ORDER BY trade_date, id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS peak_return
            FROM transformed_market_data
            WHERE cumulative_return IS NOT NULL
        ),
        drawdowns AS (
            SELECT
                id,
                symbol,
                trade_date,
                cumulative_return - peak_return AS drawdown
            FROM running_peak
        ),
        worst AS (
            SELECT
                id,
                MIN(drawdown) OVER (
                    PARTITION BY symbol
                    ORDER BY trade_date, id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS max_drawdown
            FROM drawdowns
        )
        UPDATE transformed_market_data AS t
        SET max_drawdown = w.max_drawdown
        FROM worst AS w
        WHERE t.id = w.id
          AND t.max_drawdown IS NULL;
    END IF;
END $$;
