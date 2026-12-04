"""Regression tests for the Weeks 7-8 hardening.

* Unit tests (no database): NaN -> NULL conversion, fail-fast watermark lookup,
  audit-write failures never masking the real error.
* Integration tests: need PostgreSQL (same rules as tests/test_incremental.py:
  throw-away schema, skipped automatically when the database is unreachable).
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

import ingestion.extractor as extractor
import pipeline
from database import loader
from database.init_db import init_db
from transform.staged_metrics import compute_metrics_for_staging

DB_DIR = Path(__file__).resolve().parent.parent / "database"


def _bars(symbol="AAA", n=70, start="2026-06-01", seed=1) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    close = 100 * np.cumprod(1 + rng.normal(0, 0.01, n))
    return pd.DataFrame(
        {
            "symbol": symbol,
            "trade_date": pd.bdate_range(start, periods=n),
            "open_price": close,
            "high_price": close * 1.01,
            "low_price": close * 0.99,
            "close_price": close,
            "volume": rng.integers(1_000_000, 2_000_000, n),
        }
    )


# ---------------------------------------------------------------- unit tests


def test_records_turn_nan_and_inf_into_none():
    df = pd.DataFrame(
        {
            "symbol": ["A", "A"],
            "trade_date": ["2026-01-02", "2026-01-05"],
            "close_price": [1.0, 2.0],
            "daily_return": [np.nan, np.inf],
            "ma_7": [0.5, -np.inf],
        }
    )
    rows = loader._records(df, ["symbol", "trade_date", "close_price", "daily_return", "ma_7"])
    assert rows[0]["daily_return"] is None
    assert rows[1]["daily_return"] is None and rows[1]["ma_7"] is None
    assert rows[0]["close_price"] == 1.0


def test_records_reject_invalid_trade_date():
    df = pd.DataFrame({"symbol": ["A"], "trade_date": ["not-a-date"], "close_price": [1.0]})
    with pytest.raises(ValueError, match="trade_date"):
        loader._records(df, ["symbol", "trade_date", "close_price"])


def test_database_failure_in_watermark_lookup_fails_fast(monkeypatch):
    """No silent 'full history' fallback: the provider must never be called."""

    def boom(symbols, **_kw):
        raise ConnectionError("db down")

    def provider(*_a, **_k):
        raise AssertionError("provider must not be called when the DB is unreachable")

    monkeypatch.setattr(extractor, "resolve_start_dates", boom)
    monkeypatch.setattr(extractor, "fetch_daily", provider)
    with pytest.raises(RuntimeError, match="watermarks"):
        extractor.run_extraction(symbols=["AAPL", "MSFT"], incremental=True)


def test_up_to_date_symbols_are_not_fetched(monkeypatch):
    fetched = []

    def fake_fetch(symbol, start=None, end=None, source=None):
        fetched.append(symbol)
        return pd.DataFrame()

    monkeypatch.setattr(extractor, "resolve_start_dates", lambda symbols, **k: {})
    monkeypatch.setattr(extractor, "fetch_daily", fake_fetch)
    result = extractor.run_extraction(symbols=["AAPL"], incremental=True)
    assert fetched == [] and result.attrs["no_new_data"] is True


def test_unexpected_provider_exception_is_reported_per_symbol(monkeypatch):
    def fake_fetch(symbol, start=None, end=None, source=None):
        raise KeyError("Time Series (Daily)")  # not an APIClientError

    monkeypatch.setattr(extractor, "fetch_daily", fake_fetch)
    with pytest.raises(extractor.ExtractionError) as exc:
        extractor.run_extraction(symbols=["AAPL"], incremental=False)
    assert "AAPL" in exc.value.errors


def test_audit_write_failure_does_not_mask_the_real_error(monkeypatch):
    class Original(Exception):
        pass

    def extract_fails(**_):
        raise Original("provider exploded")

    def finish_fails(*_a, **_k):
        raise RuntimeError("audit table unreachable")

    monkeypatch.setattr(pipeline, "mark_stale_runs", lambda *a, **k: 0)
    monkeypatch.setattr(pipeline, "start_pipeline_run", lambda: 7)
    monkeypatch.setattr(pipeline, "finish_pipeline_run", finish_fails)
    monkeypatch.setattr(pipeline, "extract_task", extract_fails)
    with pytest.raises(Original):
        pipeline.run_pipeline(record_run=True)


# ---------------------------------------------------------- integration tests


@pytest.fixture()
def empty_schema_engine():
    from config.settings import database_url

    url = os.getenv("TEST_DATABASE_URL") or database_url()
    schema = f"t_{uuid.uuid4().hex[:8]}"
    try:
        admin = create_engine(url, future=True)
        with admin.begin() as conn:
            conn.execute(text(f"CREATE SCHEMA {schema}"))
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"PostgreSQL not available: {exc}")
    engine = create_engine(url, future=True, connect_args={"options": f"-csearch_path={schema}"})
    yield engine
    engine.dispose()
    with admin.begin() as conn:
        conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))
    admin.dispose()


@pytest.fixture()
def pg(empty_schema_engine):
    init_db(empty_schema_engine)
    return empty_schema_engine


def _scalar(engine, sql):
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar_one()


def test_real_metrics_store_null_not_nan(pg):
    raw = _bars()
    metrics = compute_metrics_for_staging(raw, None)
    assert metrics["ma_50"].isna().sum() > 0  # first 49 rows have no 50-day average
    loader.load_batch(raw, metrics, engine=pg)

    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data WHERE ma_50 IS NULL") > 0
    for col in ("ma_50", "daily_return", "volume_ratio", "volatility_20d", "ma_20",
                "max_drawdown"):
        assert _scalar(pg, f"SELECT COUNT(*) FROM transformed_market_data WHERE {col} = 'NaN'") == 0
    # Drawdown is defined from the first bar, so every loaded row has a value.
    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data WHERE max_drawdown IS NOT NULL") == len(raw)
    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data WHERE max_drawdown > 0") == 0


def test_views_are_not_polluted_by_missing_metrics(pg):
    raw = _bars()
    loader.load_batch(raw, compute_metrics_for_staging(raw, None), engine=pg)
    # a NaN would rank first / pass the >= 1.5 filter
    assert _scalar(pg, "SELECT COUNT(*) FROM v_top_gainers WHERE daily_return = 'NaN'") == 0
    assert _scalar(pg, "SELECT COUNT(*) FROM v_volume_spikes WHERE volume_ratio = 'NaN'") == 0
    assert _scalar(pg, "SELECT COUNT(*) FROM v_top_gainers WHERE gainer_rank = 1") >= 1
    assert _scalar(pg, "SELECT COUNT(*) FROM v_latest_prices WHERE max_drawdown IS NULL") == 0


def test_init_db_is_idempotent(pg):
    init_db(pg)
    init_db(pg)
    views = _scalar(
        pg,
        "SELECT COUNT(*) FROM pg_views WHERE schemaname = current_schema() "
        "AND viewname IN ('v_latest_prices','v_top_gainers','v_volume_spikes','v_data_freshness')",
    )
    assert views == 4
    assert _scalar(
        pg,
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'transformed_market_data' "
        "AND column_name = 'max_drawdown'",
    ) == 1


def test_init_db_upgrades_a_database_with_the_old_pipeline_runs_table(empty_schema_engine):
    with empty_schema_engine.begin() as conn:
        conn.execute(
            text(
                """CREATE TABLE pipeline_runs (
                    id SERIAL PRIMARY KEY, run_date TIMESTAMP NOT NULL DEFAULT NOW(),
                    status VARCHAR(20) NOT NULL CHECK (status IN ('success','failed','running')),
                    symbols_processed INTEGER, rows_inserted INTEGER,
                    duration_seconds NUMERIC(12,3), error_message TEXT)"""
            )
        )
        conn.execute(
            text(
                "INSERT INTO pipeline_runs (run_date, status, duration_seconds) "
                "VALUES ('2026-11-20 22:00', 'success', 12.5)"
            )
        )
    init_db(empty_schema_engine)  # must not fail on the missing start_time column
    with empty_schema_engine.connect() as conn:
        row = conn.execute(text("SELECT start_time, end_time FROM pipeline_runs")).one()
    assert str(row.start_time) == "2026-11-20 22:00:00"
    assert str(row.end_time) == "2026-11-20 22:00:12.500000"


def _analytics_statements() -> list[str]:
    script = (DB_DIR / "analytics.sql").read_text(encoding="utf-8")
    script = "\n".join(l for l in script.splitlines() if not l.strip().startswith("--"))
    return [q.strip() for q in script.split(";") if q.strip()]


def test_every_analytics_statement_runs_after_init_db(pg):
    raw = pd.concat([_bars("AAA", 90, seed=1), _bars("BBB", 90, seed=2)])
    loader.load_batch(raw, compute_metrics_for_staging(raw, None), engine=pg)
    loader.finish_pipeline_run(loader.start_pipeline_run(engine=pg), "success", 2, 180, 1.0, engine=pg)

    queries = _analytics_statements()
    assert len(queries) >= 9
    with pg.connect() as conn:
        for q in queries:
            conn.exec_driver_sql(q).fetchall()  # raises on any SQL error


def test_analytics_does_not_redefine_views_or_indexes():
    code = " ".join(_analytics_statements()).upper()  # comments already stripped
    assert "CREATE OR REPLACE VIEW" not in code and "CREATE INDEX" not in code


def test_gap_query_flags_a_missing_week(pg):
    df = _bars(n=30, start="2026-09-01")
    loader.load_batch(df.drop(df.index[10:15]), None, engine=pg)
    q8 = next(q for q in _analytics_statements() if "gap_starts_after" in q)
    with pg.connect() as conn:
        rows = conn.exec_driver_sql(q8).fetchall()
    assert len(rows) == 1 and rows[0].calendar_days_between >= 7


def test_init_db_repairs_nan_values_left_by_the_old_loader(pg):
    """Databases loaded before the fix hold 'NaN' in NUMERIC columns."""
    with pg.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO transformed_market_data "
                "(symbol, trade_date, close_price, daily_return, ma_50, volume_ratio) "
                "VALUES ('AAA', '2026-01-02', 10, 'NaN', 'NaN', 'NaN'), "
                "       ('AAA', '2026-01-05', 11, 0.1,   'NaN', 2.0)"
            )
        )
    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data WHERE ma_50 = 'NaN'") == 2

    init_db(pg)
    init_db(pg)  # idempotent

    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data WHERE ma_50 = 'NaN'") == 0
    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data") == 2  # nothing deleted
    assert _scalar(pg, "SELECT COUNT(*) FROM transformed_market_data WHERE ma_50 IS NULL") == 2
    assert float(_scalar(pg, "SELECT volume_ratio FROM transformed_market_data WHERE close_price = 11")) == 2.0
