"""Read-only queries behind the live dashboard.

Every statement here is a SELECT against objects the batch pipeline already owns
(``database/schema.sql`` and ``database/views.sql``). Nothing in this module writes:
``load_task()`` remains the only writer of raw_market_data / transformed_market_data,
so running the dashboard next to Airflow cannot change what the pipeline produces.

"Latest" always means the latest date present in the data, never CURRENT_DATE
(same rule as ``database/analytics.sql``), so the page is never empty on weekends,
holidays or when the provider is a few days behind.

All functions take an optional ``engine`` like the rest of the database layer
(``database/loader.py``, ``ingestion/incremental.py``) and return plain JSON-safe
Python values (Decimal -> float, date/datetime -> ISO string).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.db_connector import get_engine
from utils.logger import get_logger

logger = get_logger("live.queries")

MAX_SERIES_DAYS = 3650
MAX_RUNS = 200


# --------------------------------------------------------------------------- helpers
def jsonable(value: Any) -> Any:
    """Convert one database value into something ``json.dumps`` accepts.

    NUMERIC columns come back as Decimal; dates and timestamps as date/datetime.
    The loader writes NULL (never 'NaN') since migration 002, but a NaN that slipped
    through is still mapped to None so the browser never receives invalid JSON.
    """
    if value is None:
        return None
    if isinstance(value, Decimal):
        return None if value.is_nan() else float(value)
    if isinstance(value, float):
        return None if value != value else value  # NaN check without numpy
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    return value


def _rows(engine: Engine, sql: str, params: Optional[dict] = None) -> list[dict]:
    with engine.connect() as conn:
        result = conn.execute(text(sql), params or {})
        return [{key: jsonable(val) for key, val in row._mapping.items()} for row in result]


# --------------------------------------------------------------------------- change detection
_VERSION_SQL = """
    SELECT
        (SELECT COUNT(*)        FROM transformed_market_data)              AS transformed_rows,
        (SELECT MAX(trade_date) FROM transformed_market_data)              AS last_trade_date,
        (SELECT MAX(loaded_at)  FROM transformed_market_data)              AS last_loaded_at,
        (SELECT id         FROM pipeline_runs ORDER BY id DESC LIMIT 1)    AS last_run_id,
        (SELECT status     FROM pipeline_runs ORDER BY id DESC LIMIT 1)    AS last_run_status,
        (SELECT end_time   FROM pipeline_runs ORDER BY id DESC LIMIT 1)    AS last_run_end
"""


def data_version(engine: Optional[Engine] = None) -> dict:
    """Cheap fingerprint of the database state (one round trip).

    The ``token`` changes when new bars are loaded, when metrics are re-upserted
    (``loaded_at`` moves) and when a pipeline run starts or finishes. The server
    polls this and pushes an update to every open browser when it changes.
    """
    engine = engine or get_engine()
    row = _rows(engine, _VERSION_SQL)[0]
    row["token"] = "|".join(
        str(row[key])
        for key in (
            "transformed_rows",
            "last_trade_date",
            "last_loaded_at",
            "last_run_id",
            "last_run_status",
            "last_run_end",
        )
    )
    return row


# --------------------------------------------------------------------------- panels
def latest_prices(engine: Optional[Engine] = None) -> list[dict]:
    """Latest bar + metrics per symbol (view ``v_latest_prices``)."""
    engine = engine or get_engine()
    return _rows(engine, "SELECT * FROM v_latest_prices ORDER BY symbol")


def freshness(engine: Optional[Engine] = None) -> list[dict]:
    """Coverage and lag per symbol (view ``v_data_freshness``)."""
    engine = engine or get_engine()
    return _rows(engine, "SELECT * FROM v_data_freshness ORDER BY symbol")


def latest_movers(engine: Optional[Engine] = None) -> list[dict]:
    """All symbols ranked by daily return on the latest session (view ``v_top_gainers``)."""
    engine = engine or get_engine()
    return _rows(
        engine,
        """
        SELECT symbol, trade_date, close_price, daily_return, gainer_rank
        FROM v_top_gainers
        WHERE trade_date = (SELECT MAX(trade_date) FROM v_top_gainers)
        ORDER BY gainer_rank, symbol
        """,
    )


def volume_spikes(limit: int = 8, engine: Optional[Engine] = None) -> list[dict]:
    """Most recent sessions traded at >= 1.5x the 7-day average (view ``v_volume_spikes``)."""
    engine = engine or get_engine()
    return _rows(
        engine,
        """
        SELECT symbol, trade_date, close_price, avg_volume_7d, volume_ratio
        FROM v_volume_spikes
        ORDER BY trade_date DESC, volume_ratio DESC
        LIMIT :limit
        """,
        {"limit": max(1, min(int(limit), MAX_RUNS))},
    )


def recent_runs(limit: int = 15, engine: Optional[Engine] = None) -> list[dict]:
    """Newest rows of the ``pipeline_runs`` audit log (written by CLI and Airflow runs)."""
    engine = engine or get_engine()
    return _rows(
        engine,
        """
        SELECT id, start_time, end_time, status, symbols_processed, rows_inserted,
               duration_seconds, error_message
        FROM pipeline_runs
        ORDER BY id DESC
        LIMIT :limit
        """,
        {"limit": max(1, min(int(limit), MAX_RUNS))},
    )


def symbol_series(symbol: str, days: int = 180, engine: Optional[Engine] = None) -> list[dict]:
    """Daily OHLCV + metrics for one symbol over the last ``days`` calendar days of its data.

    Metrics come from transformed_market_data; open/high/low/volume are joined from
    raw_market_data (the transformed table only keeps close_price).
    """
    engine = engine or get_engine()
    days = max(1, min(int(days), MAX_SERIES_DAYS))
    return _rows(
        engine,
        """
        SELECT
            t.trade_date,
            r.open_price, r.high_price, r.low_price,
            t.close_price,
            r.volume,
            t.daily_return, t.ma_7, t.ma_20, t.ma_50,
            t.avg_volume_7d, t.volume_ratio, t.cumulative_return, t.volatility_20d,
            t.max_drawdown
        FROM transformed_market_data t
        LEFT JOIN raw_market_data r
               ON r.symbol = t.symbol
              AND r.trade_date = t.trade_date
        WHERE t.symbol = :symbol
          AND t.trade_date >= (
                SELECT MAX(trade_date) FROM transformed_market_data WHERE symbol = :symbol
              ) - (:days * INTERVAL '1 day')
        ORDER BY t.trade_date
        """,
        {"symbol": symbol.upper().strip(), "days": days},
    )


def quality_snapshot() -> dict:
    """Run the pipeline's own post-load checks and report the outcome instead of raising.

    Reuses ``transform.quality.run_quality_checks`` (the exact checks the DAG's
    quality_check task runs) rather than re-implementing them, so the dashboard and
    the pipeline can never disagree about what "passed" means.
    """
    from transform.quality import run_quality_checks

    try:
        checks = run_quality_checks()
    except ValueError as exc:  # the checks ran and found problems
        return {"status": "failed", "checks": None, "detail": str(exc)}
    except Exception as exc:  # noqa: BLE001 — database unreachable, missing table, ...
        logger.warning("Quality snapshot unavailable: %s", exc)
        return {"status": "unavailable", "checks": None, "detail": _short(exc)}
    return {
        "status": "passed",
        "checks": {key: jsonable(value) for key, value in checks.items()},
        "detail": None,
    }


def _short(exc: BaseException, limit: int = 200) -> str:
    """First line of an exception message, trimmed (no stack traces to the browser)."""
    message = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
    return message[:limit]
