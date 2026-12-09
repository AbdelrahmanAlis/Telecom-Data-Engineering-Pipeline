"""
Daily Network KPI Pipeline DAG (Airflow 3.x).

Runs the clean scenario end-to-end:
    ingest_inventory -> ingest_counters -> dbt_build

Configuration is supplied via environment variables in docker-compose.yml
(WAREHOUSE_*, DATA_DIR, PYTHONPATH, DBT_PROFILES_DIR, DBT_TARGET_PATH, DBT_LOG_PATH).
No secrets or heavy imports live in this file.

Known limitation:
    If any file fails file-level validation (e.g. missing/extra columns),
    `python -m ingestion.run` exits with code 1 and fails the task.
"""
from datetime import datetime, timedelta
import os

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

DBT_BIN = os.environ.get("DBT_BIN", "/home/airflow/dbt_venv/bin/dbt")
DBT_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="network_kpi_daily",
    description="Daily ingestion (inventory + counters) and dbt build (excluding eval).",
    start_date=datetime(2026, 8, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["network_kpi", "daily"],
) as dag:
    ingest_inventory = BashOperator(
        task_id="ingest_inventory",
        bash_command="python -m ingestion.run --kind inventory",
    )

    ingest_counters = BashOperator(
        task_id="ingest_counters",
        bash_command="python -m ingestion.run --kind counters",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT_BIN} build "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_DIR} "
            "--exclude models/eval ground_truth"
        ),
    )

    ingest_inventory >> ingest_counters >> dbt_build
