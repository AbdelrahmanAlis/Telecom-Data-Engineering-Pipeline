"""
Daily Network KPI Pipeline DAG (Airflow 3.x).

Flow:
    check_files -> ingest_inventory -> ingest_counters -> should_run_dbt -> dbt_build

Configuration is supplied via environment variables in docker-compose.yml
(WAREHOUSE_*, DATA_DIR, BRONZE_SCHEMA, OPS_SCHEMA, PYTHONPATH, DBT_PROFILES_DIR).
No secrets, DB connections, or heavy imports live at module level.

Known limitations:
  - If any file fails file-level validation (e.g. missing/extra columns),
    `python -m ingestion.run` exits with code 1 and fails the task.
  - Because ingest tasks pass `--day <event_day>`, older late-arriving files
    from previous days are not picked up automatically by later daily runs.
"""
from datetime import datetime, timedelta
import os

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, Param, task

DBT_BIN = os.environ.get("DBT_BIN", "/home/airflow/dbt_venv/bin/dbt")
DBT_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
_BRONZE = os.environ.get("BRONZE_SCHEMA", "bronze")
_SUFFIX = os.environ.get("SCHEMA_SUFFIX", "")
_DBT_VARS = (
    f'--vars "{{bronze_schema: {_BRONZE}, schema_suffix: {_SUFFIX}}}" '
    if (_BRONZE != "bronze" or _SUFFIX)
    else ""
)

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _should_run_dbt(ti) -> bool:
    chk = ti.xcom_pull(task_ids="check_files")
    return bool(chk and chk.get("run_dbt"))


with DAG(
    dag_id="network_kpi_daily",
    description="Daily missing-file check, ingestion (inventory + counters), and dbt build.",
    start_date=datetime(2026, 8, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "run_date": Param(
            "",
            type="string",
            description="Override event day (YYYY-MM-DD). Leave blank to use the run's logical date.",
        )
    },
    tags=["network_kpi", "daily"],
) as dag:

    # @task(task_id="check_files")
    # def check_files(params=None, ds=None) -> dict:
    #     from ingestion.check_files import check_landing_files, record_missing_files
    #     from ingestion.config import load_config
    #     from ingestion.db import ensure_tables, make_engine

    #     override = ((params or {}).get("run_date") or "").strip()
    #     event_day = override or ds
    #     run_day = ds

    #     cfg = load_config()
    #     result = check_landing_files(cfg.data_dir, event_day=event_day, run_day=run_day)

    #     engine = make_engine(cfg)
    #     try:
    #         ensure_tables(engine, schemas={"bronze": cfg.bronze_schema, "ops": cfg.ops_schema})
    #         recorded = record_missing_files(engine, result, ops_schema=cfg.ops_schema)
    #     finally:
    #         engine.dispose()

    #     print(
    #         f"check_files event_day={event_day} run_day={run_day} "
    #         f"inv_found={len(result['inventory']['found'])}/1 "
    #         f"cnt_found={len(result['counters']['found'])}/24 "
    #         f"missing_audited={recorded} run_dbt={result['run_dbt']}"
    #     )
    #     return result


    @task(task_id="check_files")
    def check_files(params=None, ds=None) -> dict:
        from ingestion.check_files import (
            check_landing_files,
            record_missing_files,
            has_prior_inventory,
        )
        from ingestion.config import load_config
        from ingestion.db import ensure_tables, make_engine

        override = ((params or {}).get("run_date") or "").strip()
        event_day = override or ds
        run_day = ds

        cfg = load_config()

        result = check_landing_files(
            cfg.data_dir,
            event_day=event_day,
            run_day=run_day,
        )

        engine = make_engine(cfg)

        try:
            ensure_tables(
                engine,
                schemas={
                    "bronze": cfg.bronze_schema,
                    "ops": cfg.ops_schema,
                },
            )

            recorded = record_missing_files(
                engine,
                result,
                ops_schema=cfg.ops_schema,
            )

            # Check whether previous inventory data exists in Bronze.
            prior_inventory = has_prior_inventory(
                engine,
                bronze_schema=cfg.bronze_schema,
            )

            # Decide whether dbt should run.
            result["has_prior_inventory"] = prior_inventory

            result["run_dbt"] = (
                result["run_inventory"]
                or (
                    result["run_counters"]
                    and prior_inventory
                )
            )

        finally:
            engine.dispose()

        print(
            f"check_files event_day={event_day} run_day={run_day} "
            f"inv_found={len(result['inventory']['found'])}/1 "
            f"cnt_found={len(result['counters']['found'])}/24 "
            f"prior_inventory={result['has_prior_inventory']} "
            f"run_dbt={result['run_dbt']} "
            f"missing_audited={recorded}"
        )

        return result

    check_task = check_files()

    ingest_inventory = BashOperator(
        task_id="ingest_inventory",
        bash_command=(
            "{% set chk = ti.xcom_pull(task_ids='check_files') %}"
            "{% if chk.run_inventory %}"
            "python -m ingestion.run --kind inventory --day {{ chk.event_day }}"
            "{% else %}"
            "echo 'skipped: {{ chk.inventory.found | length }}/{{ chk.inventory.expected | length }} "
            "inventory file present for {{ chk.event_day }}'"
            "{% endif %}"
        ),
    )

    ingest_counters = BashOperator(
        task_id="ingest_counters",
        bash_command=(
            "{% set chk = ti.xcom_pull(task_ids='check_files') %}"
            "{% if chk.run_counters %}"
            "python -m ingestion.run --kind counters --day {{ chk.event_day }}"
            "{% else %}"
            "echo 'skipped: {{ chk.counters.found | length }}/{{ chk.counters.expected | length }} "
            "counter files present for {{ chk.event_day }}'"
            "{% endif %}"
        ),
    )

    should_run_dbt = ShortCircuitOperator(
        task_id="should_run_dbt",
        python_callable=_should_run_dbt,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT_BIN} build "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_DIR} "
            f"{_DBT_VARS}"
            "--exclude models/eval ground_truth"
        ),
    )

    check_task >> ingest_inventory >> ingest_counters >> should_run_dbt >> dbt_build
