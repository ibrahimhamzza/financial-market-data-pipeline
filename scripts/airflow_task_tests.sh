#!/usr/bin/env bash
# Weeks 9-10 (Member B): run every Airflow task IN ISOLATION, then the whole DAG once.
# Run from the project root inside the activated venv, on Linux / WSL / macOS / Docker.
#   bash scripts/airflow_task_tests.sh
set -euo pipefail

export AIRFLOW_HOME="${AIRFLOW_HOME:-$(pwd)/airflow_home}"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
DAG=financial_pipeline_dag
DATE=$(date +%F)

airflow db init >/dev/null 2>&1
python -m database.init_db

echo "=== 0. DAG file imports cleanly ==="
airflow dags list-import-errors
airflow dags list | grep "$DAG"

echo "=== 1. Each task on its own (no dependencies, no state saved) ==="
for task in extract validate transform load quality_check; do
  echo "--- airflow tasks test $DAG $task $DATE"
  airflow tasks test "$DAG" "$task" "$DATE" 2>&1 | grep -E "\] (START|END|FAILED)|Marking task as" || true
done

echo "=== 2. Full DAG run (all 5 tasks in order) ==="
airflow dags test "$DAG" "$DATE" 2>&1 | grep -E "DagRun Finished|Marking task as" || true

echo "=== 3. Audit trail ==="
echo "Run in psql:  SELECT id,status,symbols_processed,rows_inserted,start_time,end_time FROM pipeline_runs ORDER BY id;"
