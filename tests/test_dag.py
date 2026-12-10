"""
Tests for airflow/dags/network_kpi_daily.py.
Requires Airflow 3.x (skipped automatically when run in containers without Airflow).
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import pytest

airflow_sdk = pytest.importorskip("airflow.sdk")

DAG_PATH = Path(__file__).resolve().parent.parent / "airflow" / "dags" / "network_kpi_daily.py"
if not DAG_PATH.exists():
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
    assert "run_date" in dag.params
    assert set(dag.task_ids) == {
        "check_files",
        "ingest_inventory",
        "ingest_counters",
        "should_run_dbt",
        "dbt_build",
    }


def test_dag_task_dependencies():
    dag = _load_dag()
    assert dag.get_task("check_files").downstream_task_ids == {"ingest_inventory"}
    assert dag.get_task("ingest_inventory").downstream_task_ids == {"ingest_counters"}
    assert dag.get_task("ingest_counters").downstream_task_ids == {"should_run_dbt"}
    assert dag.get_task("should_run_dbt").downstream_task_ids == {"dbt_build"}
    assert dag.get_task("dbt_build").downstream_task_ids == set()


def test_no_heavy_imports_at_module_level():
    tree = ast.parse(DAG_PATH.read_text(encoding="utf-8"))
    top_imports: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                top_imports.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            top_imports.add(node.module.split(".")[0])

    forbidden = {"pandas", "numpy", "sqlalchemy", "psycopg2", "ingestion"}
    assert top_imports.isdisjoint(forbidden), f"Heavy module-level imports found: {top_imports & forbidden}"
