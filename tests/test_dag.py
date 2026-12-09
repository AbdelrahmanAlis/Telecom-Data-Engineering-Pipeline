"""
Tests for airflow/dags/network_kpi_daily.py.
Requires Airflow 3.x (skipped automatically when run in containers without Airflow).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

airflow_sdk = pytest.importorskip("airflow.sdk")

DAG_PATH = Path(__file__).resolve().parent.parent / "airflow" / "dags" / "network_kpi_daily.py"
if not DAG_PATH.exists():
    # Inside Airflow container, dags live at /opt/airflow/dags
    DAG_PATH = Path("/opt/airflow/dags/network_kpi_daily.py")


def _load_dag():
    spec = importlib.util.spec_from_file_location("network_kpi_daily", DAG_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_dag_imports_and_has_expected_tasks():
    dag = _load_dag()
    assert dag.dag_id == "network_kpi_daily"
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert set(dag.task_ids) == {"ingest_inventory", "ingest_counters", "dbt_build"}


def test_dag_task_dependencies():
    dag = _load_dag()
    t_inv = dag.get_task("ingest_inventory")
    t_cnt = dag.get_task("ingest_counters")
    t_dbt = dag.get_task("dbt_build")

    assert t_inv.downstream_task_ids == {"ingest_counters"}
    assert t_cnt.downstream_task_ids == {"dbt_build"}
    assert t_dbt.downstream_task_ids == set()
