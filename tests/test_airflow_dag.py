"""Weeks 9-10: DAG definition, task callables in isolation, execution logging, audit.

* DAG-structure tests need Apache Airflow importable (Linux / macOS / WSL / Docker);
  they are skipped automatically where it is not (e.g. native Windows).
* Everything else is plain Python and needs neither Airflow nor a database.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pytest

import pipeline

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"


# ------------------------------------------------------------------ DAG structure


@pytest.fixture(scope="module")
def dag():
    try:
        from airflow.models import DagBag
    except Exception as exc:  # noqa: BLE001  (Airflow cannot be imported on native Windows)
        pytest.skip(f"Airflow not available here: {exc}")
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    # Read the parsed DAG directly: get_dag() needs the Airflow metadata DB,
    # but these tests only verify the DAG definition. This keeps them runnable
    # before `airflow db init` and independent of the developer's AIRFLOW_HOME.
    assert "financial_pipeline_dag" in bag.dags
    return bag.dags["financial_pipeline_dag"]


def test_dag_has_the_five_tasks_in_order(dag):
    assert [t.task_id for t in dag.topological_sort()] == [
        "extract", "validate", "transform", "load", "quality_check",
    ]
    chain = ["extract", "validate", "transform", "load", "quality_check"]
    for upstream, downstream in zip(chain, chain[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
    assert dag.get_task("extract").upstream_task_ids == set()
    assert dag.get_task("quality_check").downstream_task_ids == set()


def test_schedule_is_weekdays_at_6pm_new_york(dag):
    assert dag.schedule_interval == "0 18 * * 1-5"
    assert dag.timezone.name == "America/New_York"
    assert dag.catchup is False and dag.max_active_runs == 1


def test_every_task_retries_three_times_every_five_minutes(dag):
    for task in dag.tasks:
        assert task.retries == 3, task.task_id
        assert task.retry_delay == timedelta(minutes=5), task.task_id
        assert task.on_failure_callback is pipeline.airflow_on_failure
        assert task.on_retry_callback is pipeline.airflow_on_retry


def test_operators_call_the_pipeline_functions(dag):
    expected = {
        "extract": pipeline.extract_task, "validate": pipeline.validate_task,
        "transform": pipeline.transform_task, "load": pipeline.load_task,
        "quality_check": pipeline.quality_check_task,
    }
    for task_id, func in expected.items():
        assert dag.get_task(task_id).python_callable is func


# --------------------------------------------------------- tasks in isolation (no DB)


@pytest.fixture()
def staging(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "STAGING_PATH", tmp_path / "_staging.csv")
    monkeypatch.setattr(pipeline, "METRICS_PATH", tmp_path / "_metrics.csv")
    return tmp_path / "_staging.csv"


def _good_staging(path):
    pd.DataFrame(
        {"symbol": ["AAPL", "MSFT"], "trade_date": ["2026-11-25"] * 2, "open_price": [1, 1],
         "high_price": [2, 2], "low_price": [0.5, 0.5], "close_price": [1.5, 1.5], "volume": [10, 10]}
    ).to_csv(path, index=False)


def test_validate_task_runs_alone_and_passes_good_data(staging):
    _good_staging(staging)
    assert pipeline.validate_task() == str(staging)


def test_validate_task_rejects_missing_columns(staging):
    pd.DataFrame({"symbol": ["AAPL"], "trade_date": ["2026-11-25"]}).to_csv(staging, index=False)
    with pytest.raises(ValueError, match="missing columns"):
        pipeline.validate_task()


def test_tasks_skip_cleanly_when_there_is_no_staging_file(staging):
    assert not staging.exists()
    assert pipeline.validate_task() == "SKIP_NO_NEW_DATA"
    assert pipeline.transform_task() == "SKIP_NO_NEW_DATA"
    assert pipeline.load_task() == 0
    assert pipeline.quality_check_task() == {"status": "skipped_no_new_data"}


def test_load_task_returns_new_row_count(staging, monkeypatch):
    _good_staging(staging)
    calls = []
    monkeypatch.setattr(pipeline, "load_batch", lambda raw, metrics: calls.append(len(raw)) or {"raw": 2})
    assert pipeline.load_task() == 2 and calls == [2]


def test_task_return_values_are_json_serialisable_for_xcom(staging, monkeypatch):
    import json
    _good_staging(staging)
    monkeypatch.setattr(pipeline, "load_batch", lambda raw, metrics: {"raw": 2})
    monkeypatch.setattr(pipeline, "run_quality_checks", lambda: {"raw_rows": 2, "symbol_count": 2})
    for result in (pipeline.validate_task(), pipeline.load_task(), pipeline.quality_check_task()):
        json.dumps(result)


# --------------------------------------------------------------- execution logging


def test_instrumented_logs_start_end_duration_and_row_count(staging, monkeypatch, caplog):
    _good_staging(staging)
    monkeypatch.setattr(pipeline, "load_batch", lambda raw, metrics: {"raw": 2})
    with caplog.at_level(logging.INFO, logger="financial_pipeline"):
        pipeline.load_task()
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "[load] START at" in text
    assert "[load] END at" in text and "duration=" in text and "rows=2" in text


def test_instrumented_logs_the_error_and_reraises(staging, monkeypatch, caplog):
    _good_staging(staging)

    def boom(raw, metrics):
        raise RuntimeError("db exploded")

    monkeypatch.setattr(pipeline, "load_batch", boom)
    with caplog.at_level(logging.INFO, logger="financial_pipeline"):
        with pytest.raises(RuntimeError, match="db exploded"):
            pipeline.load_task()  # re-raised, so Airflow still applies retries
    failed = [r for r in caplog.records if "[load] FAILED" in r.getMessage()]
    assert failed and "db exploded" in failed[0].getMessage() and failed[0].exc_info


# ---------------------------------------------------- pipeline_runs audit under Airflow


class FakeTI:
    """Minimal substitute for an Airflow TaskInstance with an in-memory XCom."""

    def __init__(self, task_id, store=None, try_number=1, max_tries=3):
        self.task_id, self.store = task_id, store if store is not None else {}
        self.try_number, self.prev_attempted_tries, self.max_tries = try_number + 1, try_number, max_tries

    def xcom_push(self, key, value):
        self.store[(self.task_id, key)] = value

    def xcom_pull(self, task_ids, key="return_value"):
        return self.store.get((task_ids, key))


@pytest.fixture()
def audit(monkeypatch):
    log = {"started": 0, "finished": []}

    def start():
        log["started"] += 1
        return 41 + log["started"]

    monkeypatch.setattr(pipeline, "mark_stale_runs", lambda *a, **k: 0)
    monkeypatch.setattr(pipeline, "start_pipeline_run", start)
    monkeypatch.setattr(pipeline, "finish_pipeline_run", lambda run_id, **kw: log["finished"].append((run_id, kw)))
    return log


def test_extract_opens_an_audit_row_and_shares_its_id(audit, staging, monkeypatch):
    monkeypatch.setattr(pipeline, "run_extraction", lambda incremental=True: pd.DataFrame(
        {"symbol": ["A"], "trade_date": ["2026-11-25"], "open_price": [1], "high_price": [1],
         "low_price": [1], "close_price": [1], "volume": [1]}))
    store = {}
    pipeline.extract_task(ti=FakeTI("extract", store))
    assert audit["started"] == 1 and store[("extract", "pipeline_run_id")] == 42


def test_cli_run_without_airflow_context_writes_no_extra_audit_row(audit, staging, monkeypatch):
    monkeypatch.setattr(pipeline, "run_extraction", lambda incremental=True: pd.DataFrame(
        {"symbol": ["A"], "trade_date": ["2026-11-25"], "open_price": [1], "high_price": [1],
         "low_price": [1], "close_price": [1], "volume": [1]}))
    pipeline.extract_task()  # no `ti` -> CLI path; run_pipeline owns the row
    assert audit["started"] == 0


def test_quality_check_closes_the_row_as_success_with_row_count(audit, staging, monkeypatch):
    _good_staging(staging)
    monkeypatch.setattr(pipeline, "run_quality_checks", lambda: {"raw_rows": 2})
    store = {("extract", "pipeline_run_id"): 42, ("extract", "pipeline_started_epoch"): 0.0, ("load", "return_value"): 2}
    pipeline.quality_check_task(ti=FakeTI("quality_check", store))
    (run_id, kw), = audit["finished"]
    assert run_id == 42 and kw["status"] == "success"
    assert kw["rows_inserted"] == 2 and kw["symbols_processed"] == 2


def test_no_new_data_run_is_recorded_as_success_with_zero_rows(audit, staging):
    store = {("extract", "pipeline_run_id"): 7, ("extract", "pipeline_started_epoch"): 0.0}
    pipeline.quality_check_task(ti=FakeTI("quality_check", store))
    (run_id, kw), = audit["finished"]
    assert kw["status"] == "success" and kw["rows_inserted"] == 0 and kw["symbols_processed"] == 0


def test_final_failure_closes_the_row_as_failed_with_the_error(audit):
    store = {("extract", "pipeline_run_id"): 9, ("extract", "pipeline_started_epoch"): 0.0}
    pipeline.airflow_on_failure({"ti": FakeTI("load", store, try_number=4), "exception": RuntimeError("db down")})
    (run_id, kw), = audit["finished"]
    assert run_id == 9 and kw["status"] == "failed"
    assert "db down" in kw["error_message"] and "attempt 4/4" in kw["error_message"]


def test_only_a_failed_extract_attempt_is_closed_on_retry(audit):
    store = {("extract", "pipeline_run_id"): 9}
    pipeline.airflow_on_retry({"ti": FakeTI("load", store), "exception": RuntimeError("x")})
    assert audit["finished"] == []  # later tasks keep the same row open across retries
    pipeline.airflow_on_retry({"ti": FakeTI("extract", store), "exception": RuntimeError("x")})
    assert len(audit["finished"]) == 1 and audit["finished"][0][1]["status"] == "failed"


def test_audit_write_problems_never_break_the_task(monkeypatch, staging):
    monkeypatch.setattr(pipeline, "mark_stale_runs", lambda *a, **k: 0)
    monkeypatch.setattr(pipeline, "finish_pipeline_run", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("audit down")))
    store = {("extract", "pipeline_run_id"): 5, ("extract", "pipeline_started_epoch"): 0.0}
    assert pipeline.quality_check_task(ti=FakeTI("quality_check", store)) == {"status": "skipped_no_new_data"}
