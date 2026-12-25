"""
Pure unit tests for ingestion.check_files (tmp_path only, no Docker/DB).
"""
from __future__ import annotations

from pathlib import Path

from ingestion.check_files import (
    check_landing_files,
    expected_files_for_day,
    extract_event_day,
)


def _touch_expected(root: Path, day: str, skip_inv: bool = False, skip_hours: set[int] | None = None) -> None:
    exp = expected_files_for_day(day)
    skip_hours = skip_hours or set()
    if not skip_inv:
        p = root / exp["inventory"][0]
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("cell_key\n", encoding="utf-8")
    for hh, rel in enumerate(exp["counters"]):
        if hh in skip_hours:
            continue
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("cell_key\n", encoding="utf-8")


def test_all_present(tmp_path):
    _touch_expected(tmp_path, "2026-08-01")
    res = check_landing_files(tmp_path, "2026-08-01")
    assert res["inventory"]["missing"] == []
    assert res["counters"]["missing"] == []
    assert len(res["counters"]["found"]) == 24
    assert res["run_inventory"] is True
    assert res["run_counters"] is True
    assert res["run_dbt"] is True


def test_inventory_missing(tmp_path):
    _touch_expected(tmp_path, "2026-08-01", skip_inv=True)
    res = check_landing_files(tmp_path, "2026-08-01", has_prior_inventory=True)
    assert len(res["inventory"]["missing"]) == 1
    assert res["counters"]["missing"] == []
    assert res["run_inventory"] is False
    assert res["run_counters"] is True
    assert res["has_prior_inventory"] is True
    assert res["run_dbt"] is True


def test_inventory_missing_no_prior_inventory_skips_dbt(tmp_path):
    _touch_expected(tmp_path, "2026-08-01", skip_inv=True)
    res = check_landing_files(tmp_path, "2026-08-01", has_prior_inventory=False)
    assert res["run_inventory"] is False
    assert res["run_counters"] is True
    assert res["has_prior_inventory"] is False
    assert res["run_dbt"] is False


def test_all_24_counters_missing(tmp_path):
    _touch_expected(tmp_path, "2026-08-01", skip_hours=set(range(24)))
    res = check_landing_files(tmp_path, "2026-08-01")
    assert res["inventory"]["missing"] == []
    assert len(res["counters"]["missing"]) == 24
    assert res["run_inventory"] is True
    assert res["run_counters"] is False
    assert res["run_dbt"] is True


def test_some_counters_missing_hours_03_and_17(tmp_path):
    _touch_expected(tmp_path, "2026-08-01", skip_hours={3, 17})
    res = check_landing_files(tmp_path, "2026-08-01")
    assert len(res["counters"]["found"]) == 22
    assert res["counters"]["missing"] == [
        "landing/counters/dt=2026-08-01/counters_20260801_03.csv",
        "landing/counters/dt=2026-08-01/counters_20260801_17.csv",
    ]
    assert res["run_inventory"] is True
    assert res["run_counters"] is True
    assert res["run_dbt"] is True


def test_both_categories_missing_skips_dbt(tmp_path):
    res = check_landing_files(tmp_path, "2026-08-01")
    assert len(res["inventory"]["missing"]) == 1
    assert len(res["counters"]["missing"]) == 24
    assert res["run_inventory"] is False
    assert res["run_counters"] is False
    assert res["run_dbt"] is False


def test_extract_event_day():
    assert extract_event_day(Path("landing/inventory/cell_inventory_2026-09-04.csv"), "inventory") == "2026-09-04"
    assert extract_event_day(Path("landing/counters/dt=2026-09-04/counters_20260904_04.csv"), "counters") == "2026-09-04"
    assert extract_event_day(Path("602.csv"), "opencellid") is None
