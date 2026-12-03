-- Migration 001: pipeline_runs gets explicit start_time / end_time.
-- Only does anything on databases created with the OLD schema.sql (column run_date).
-- Safe on a fresh database (no table yet -> no-op) and safe to run repeatedly.
-- database/init_db.py runs this BEFORE schema.sql, so the new index in schema.sql
-- always finds the start_time column.
--   psql -U postgres -d financial_db -f database/migrations/001_pipeline_runs_start_end_time.sql

DO $$
BEGIN
    IF to_regclass('pipeline_runs') IS NOT NULL THEN

        IF EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema = current_schema()
                     AND table_name = 'pipeline_runs' AND column_name = 'run_date') THEN
            ALTER TABLE pipeline_runs RENAME COLUMN run_date TO start_time;
        END IF;

        ALTER TABLE pipeline_runs ADD COLUMN IF NOT EXISTS end_time TIMESTAMP;

        -- Backfill finished runs from the stored duration.
        UPDATE pipeline_runs
        SET end_time = start_time + (duration_seconds * INTERVAL '1 second')
        WHERE end_time IS NULL
          AND status <> 'running'
          AND duration_seconds IS NOT NULL;

        IF NOT EXISTS (SELECT 1 FROM pg_constraint
                       WHERE conname = 'chk_run_times'
                         AND conrelid = 'pipeline_runs'::regclass) THEN
            ALTER TABLE pipeline_runs
                ADD CONSTRAINT chk_run_times CHECK (end_time IS NULL OR end_time >= start_time);
        END IF;

        DROP INDEX IF EXISTS idx_pipeline_runs_date;
    END IF;
END $$;
