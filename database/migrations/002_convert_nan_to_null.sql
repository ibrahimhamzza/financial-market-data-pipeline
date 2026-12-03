-- Migration 002: turn stored 'NaN' metric values into NULL.
-- Why: an earlier loader wrote Python NaN straight into NUMERIC columns, and
-- PostgreSQL accepts 'NaN' and sorts it ABOVE every number. Rows from a
-- warm-up window (e.g. the first 49 days of ma_50) then ranked first in
-- v_top_gainers and passed `volume_ratio >= 1.5` in v_volume_spikes.
-- The loader now writes NULL; this repairs rows that were loaded before the fix.
-- Idempotent: after one run there is nothing left to update.
--   psql -U postgres -d financial_db -f database/migrations/002_convert_nan_to_null.sql

DO $$
BEGIN
    IF to_regclass('transformed_market_data') IS NOT NULL THEN
        UPDATE transformed_market_data
        SET daily_return      = NULLIF(daily_return,      'NaN'),
            ma_7              = NULLIF(ma_7,              'NaN'),
            ma_20             = NULLIF(ma_20,             'NaN'),
            ma_50             = NULLIF(ma_50,             'NaN'),
            avg_volume_7d     = NULLIF(avg_volume_7d,     'NaN'),
            volume_ratio      = NULLIF(volume_ratio,      'NaN'),
            cumulative_return = NULLIF(cumulative_return, 'NaN'),
            volatility_20d    = NULLIF(volatility_20d,    'NaN')
        WHERE daily_return      = 'NaN' OR ma_7          = 'NaN' OR ma_20             = 'NaN'
           OR ma_50             = 'NaN' OR avg_volume_7d = 'NaN' OR volume_ratio      = 'NaN'
           OR cumulative_return = 'NaN' OR volatility_20d = 'NaN';
    END IF;
END $$;
