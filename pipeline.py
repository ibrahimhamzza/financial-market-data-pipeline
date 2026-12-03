"""End-to-end pipeline used by the CLI and the Airflow DAG."""

from __future__ import annotations

import functools
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import pandas as pd

from config.settings import RAW_DATA_DIR
from database.loader import (
    fetch_raw_for_symbols,
    finish_pipeline_run,
    load_batch,
    mark_stale_runs,
    start_pipeline_run,
)
from ingestion.extractor import run_extraction
from transform.quality import run_quality_checks
from transform.staged_metrics import compute_metrics_for_staging
from utils.logger import get_logger

logger = get_logger("pipeline")

STAGING_PATH = RAW_DATA_DIR / "_staging.csv"
METRICS_PATH = RAW_DATA_DIR / "_metrics.csv"
NO_NEW_DATA = "NO_NEW_DATA"


# --------------------------------------------------------------------------- logging
def _summarize(result: Any) -> str:
    """Short, log-friendly description of a task's return value (row counts etc.)."""
    if isinstance(result, bool) or result is None:
        return f"result={result}"
    if isinstance(result, (int, float)):
        return f"rows={result}"
    if isinstance(result, dict):
        keys = ("raw_rows", "transformed_rows", "symbol_count", "status")
        picked = {k: result[k] for k in keys if k in result}
        return f"result={picked or '{...}'}"
    return f"result={result}"


def instrumented(func: Callable) -> Callable:
    """Execution logging for every Airflow/CLI task.

    Logs the start timestamp, the end timestamp with duration and a row-count
    summary, or the error (with traceback) before re-raising so that Airflow
    still applies its retry policy.
    """
    name = func.__name__.removesuffix("_task")

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        started = time.perf_counter()
        logger.info("[%s] START at %s", name, datetime.now(timezone.utc).isoformat(timespec="seconds"))
        try:
            result = func(*args, **kwargs)
        except Exception as exc:
            logger.exception(
                "[%s] FAILED after %.2fs at %s: %s",
                name, time.perf_counter() - started,
                datetime.now(timezone.utc).isoformat(timespec="seconds"), exc,
            )
            raise
        logger.info(
            "[%s] END at %s duration=%.2fs %s",
            name, datetime.now(timezone.utc).isoformat(timespec="seconds"),
            time.perf_counter() - started, _summarize(result),
        )
        return result

    return wrapper


# ----------------------------------------------------- pipeline_runs audit under Airflow
# Under Airflow each task is its own process, so the audit row is shared through XCom:
#   extract       creates the row and pushes pipeline_run_id + start time
#                 (Airflow clears a task's XComs on every retry, so each extract ATTEMPT
#                 gets its own row; failed attempts are closed by the retry callback)
#   quality_check (last task) closes it as 'success'
#   on_failure / on_retry callbacks close it as 'failed'
# The CLI (run_pipeline) writes its own row, so every helper is a no-op without a
# task instance in the context.
RUN_ID_KEY = "pipeline_run_id"
STARTED_KEY = "pipeline_started_epoch"


def _task_instance(context: dict):
    return context.get("ti") or context.get("task_instance")


def _audit_start(context: dict) -> None:
    ti = _task_instance(context)
    if ti is None:
        return
    try:
        mark_stale_runs()
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not clean up stale pipeline_runs: %s", exc)
    try:
        run_id = start_pipeline_run()
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not write pipeline_runs start: %s", exc)
        return
    ti.xcom_push(key=RUN_ID_KEY, value=run_id)
    ti.xcom_push(key=STARTED_KEY, value=time.time())


def _audit_ids(context: dict) -> tuple[Optional[int], Optional[float]]:
    ti = _task_instance(context)
    if ti is None:
        return None, None
    run_id = ti.xcom_pull(task_ids="extract", key=RUN_ID_KEY)
    started = ti.xcom_pull(task_ids="extract", key=STARTED_KEY)
    return run_id, started


def _audit_finish_success(context: dict) -> None:
    run_id, started = _audit_ids(context)
    if run_id is None:
        return
    ti = _task_instance(context)
    inserted = ti.xcom_pull(task_ids="load") or 0
    symbols = 0
    if STAGING_PATH.exists():
        symbols = int(pd.read_csv(STAGING_PATH, usecols=["symbol"])["symbol"].nunique())
    _record_finish(
        run_id,
        status="success",
        symbols_processed=symbols,
        rows_inserted=int(inserted),
        duration_seconds=(time.time() - started) if started else 0.0,
    )


def _attempt_number(ti) -> int:
    """1-based number of the attempt that just ended (try_number is already bumped in callbacks)."""
    return int(getattr(ti, "prev_attempted_tries", None) or max(ti.try_number - 1, 1))


def _audit_finish_failed(context: dict, note: str) -> None:
    run_id, started = _audit_ids(context)
    if run_id is None:
        return
    ti = _task_instance(context)
    _record_finish(
        run_id,
        status="failed",
        symbols_processed=0,
        rows_inserted=0,
        duration_seconds=(time.time() - started) if started else 0.0,
        error_message=(
            f"{note} [task={ti.task_id}, attempt {_attempt_number(ti)}/{ti.max_tries + 1}]: "
            f"{context.get('exception')}"
        ),
    )


def airflow_on_failure(context: dict) -> None:
    """Task failed for good (all retries used): close the pipeline_runs row as failed."""
    _audit_finish_failed(context, "task failed")


def airflow_on_retry(context: dict) -> None:
    """A failed extract attempt is logged as its own failed row (the retry opens a new one)."""
    ti = _task_instance(context)
    if ti is not None and ti.task_id == "extract":
        _audit_finish_failed(context, "attempt failed, will retry")


# --------------------------------------------------------------------------- tasks

@instrumented
def extract_task(**context) -> str:
    _audit_start(context)
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    raw = run_extraction(incremental=True)
    if raw.attrs.get("no_new_data"):
        # Never leave a previous run's files behind: they would be loaded as if new.
        for path in (STAGING_PATH, METRICS_PATH):
            path.unlink(missing_ok=True)
        logger.info("extract_task: no new data; removed stale staging/metrics files")
        return NO_NEW_DATA
    raw.to_csv(STAGING_PATH, index=False)
    logger.info("extract_task wrote %s rows to %s", len(raw), STAGING_PATH.name)
    return str(STAGING_PATH)


@instrumented
def validate_task(**_context) -> str:
    if not STAGING_PATH.exists():
        logger.info("validate_task: no staging file (no new data); skipping")
        return "SKIP_NO_NEW_DATA"
    raw = pd.read_csv(STAGING_PATH)
    required = {
        "symbol",
        "trade_date",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume",
    }
    if raw.empty:
        logger.warning("validate_task: no new rows (incremental may already be up to date)")
        return str(STAGING_PATH)
    missing = required - set(raw.columns)
    if missing:
        raise ValueError(f"Staging file missing columns: {missing}")
    if raw["symbol"].isna().any() or raw["trade_date"].isna().any():
        raise ValueError("Staging file has null symbol or trade_date")
    logger.info("validate_task passed for %s rows", len(raw))
    return str(STAGING_PATH)


@instrumented
def transform_task(**_context) -> str:
    if not STAGING_PATH.exists():
        logger.info("transform_task: no staging file (no new data); skipping")
        return "SKIP_NO_NEW_DATA"
    staging = pd.read_csv(STAGING_PATH) if STAGING_PATH.exists() else pd.DataFrame()
    history = pd.DataFrame()
    if not staging.empty and "symbol" in staging.columns:
        history = fetch_raw_for_symbols(staging["symbol"].dropna().unique().tolist())
    metrics = compute_metrics_for_staging(staging, history)
    metrics.to_csv(METRICS_PATH, index=False)
    logger.info("transform_task wrote %s metric rows", len(metrics))
    return str(METRICS_PATH)


@instrumented
def load_task(**_context) -> int:
    if not STAGING_PATH.exists():
        logger.info("load_task: no staging file (no new data); nothing to load")
        return 0
    raw = pd.read_csv(STAGING_PATH) if STAGING_PATH.exists() else pd.DataFrame()
    metrics = pd.read_csv(METRICS_PATH) if METRICS_PATH.exists() else pd.DataFrame()
    # Single transaction: raw + metrics advance together (keeps the watermark honest).
    inserted_raw = load_batch(raw, metrics)["raw"]
    logger.info("load_task inserted %s new raw rows", inserted_raw)
    return inserted_raw


@instrumented
def quality_check_task(**context) -> dict:
    if not STAGING_PATH.exists():
        result = {"status": "skipped_no_new_data"}
    else:
        result = run_quality_checks()
    _audit_finish_success(context)
    return result


def _record_finish(run_id: Optional[int], **fields) -> None:
    """Write the audit row's final state without ever masking the real outcome.

    If the database is the thing that failed, a second exception raised here would
    replace the original error (and hide the root cause), so it is only logged.
    """
    if run_id is None:
        return
    try:
        finish_pipeline_run(run_id, **fields)
    except Exception:  # noqa: BLE001
        logger.warning("Could not write pipeline_runs finish state for run %s", run_id)


def run_pipeline(record_run: bool = True) -> dict:
    """Run extract → validate → transform → load → quality_check once."""
    started = time.perf_counter()
    run_id: Optional[int] = None
    if record_run:
        try:
            mark_stale_runs()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not clean up stale pipeline_runs: %s", exc)
        try:
            run_id = start_pipeline_run()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not write pipeline_runs start: %s", exc)

    try:
        if extract_task() == NO_NEW_DATA:
            duration = time.perf_counter() - started
            _record_finish(
                run_id,
                status="success",
                symbols_processed=0,
                rows_inserted=0,
                duration_seconds=duration,
            )
            logger.info("Pipeline complete (no new data) in %.2fs", duration)
            return {"status": "success", "no_new_data": True, "duration_seconds": duration}
        validate_task()
        transform_task()
        inserted = load_task()
        checks = quality_check_task()
        duration = time.perf_counter() - started
        # Symbols in THIS batch; checks["symbol_count"] counts every symbol in the DB.
        batch_symbols = (
            int(pd.read_csv(STAGING_PATH, usecols=["symbol"])["symbol"].nunique())
            if STAGING_PATH.exists()
            else 0
        )
        _record_finish(
            run_id,
            status="success",
            symbols_processed=batch_symbols,
            rows_inserted=int(inserted),
            duration_seconds=duration,
        )
        logger.info("Pipeline complete in %.2fs", duration)
        return {"status": "success", "quality": checks, "duration_seconds": duration}
    except Exception as exc:
        duration = time.perf_counter() - started
        _record_finish(
            run_id,
            status="failed",
            symbols_processed=0,
            rows_inserted=0,
            duration_seconds=duration,
            error_message=str(exc),
        )
        logger.exception("Pipeline failed")
        raise


if __name__ == "__main__":
    result = run_pipeline()
    print("Pipeline complete.", result)
