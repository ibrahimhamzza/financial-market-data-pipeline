"""Airflow DAG: daily equity OHLCV pipeline, weekdays at 6 PM New York time.

    extract >> validate >> transform >> load >> quality_check

Schedule
    Cron ``0 18 * * 1-5`` evaluated in the America/New_York time zone, so the run
    always starts at 6 PM Eastern (US markets close at 4 PM Eastern), in winter and
    summer alike. A bare ``0 18`` in UTC would fire at 1-2 PM Eastern, BEFORE the
    close. The extractor also has its own market-calendar gate as a second guard.

Reliability
    ``retries=3`` and ``retry_delay=5 minutes`` apply to every task (default_args).
    Loading is idempotent (UNIQUE (symbol, trade_date) + ON CONFLICT DO NOTHING) and
    raw + transformed rows commit in one transaction, so a retried or re-triggered
    run can never duplicate or half-load data.

Audit
    Each pipeline execution writes one row to ``pipeline_runs`` (start_time, end_time,
    status, symbols_processed, rows_inserted, error_message). A retried extract is a new
    execution, so a failed attempt shows as its own 'failed' row. See pipeline.py.
"""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

import pendulum

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG
from airflow.operators.python import PythonOperator

from pipeline import (
    airflow_on_failure,
    airflow_on_retry,
    extract_task,
    load_task,
    quality_check_task,
    transform_task,
    validate_task,
)

MARKET_TZ = pendulum.timezone("America/New_York")

default_args = {
    "owner": "depi-financial-pipeline",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "on_failure_callback": airflow_on_failure,
    "on_retry_callback": airflow_on_retry,
}

with DAG(
    dag_id="financial_pipeline_dag",
    description="Extract, validate, transform, and load daily equity OHLCV data",
    doc_md=__doc__,
    default_args=default_args,
    start_date=pendulum.datetime(2026, 10, 26, tz=MARKET_TZ),
    # Same meaning as the older `schedule_interval='0 18 * * 1-5'` argument
    # (`schedule_interval` is deprecated since Airflow 2.4 and removed in 3.0).
    schedule="0 18 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["depi", "finance", "etl"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=extract_task)
    validate = PythonOperator(task_id="validate", python_callable=validate_task)
    transform = PythonOperator(task_id="transform", python_callable=transform_task)
    load = PythonOperator(task_id="load", python_callable=load_task)
    quality_check = PythonOperator(task_id="quality_check", python_callable=quality_check_task)

    extract >> validate >> transform >> load >> quality_check
