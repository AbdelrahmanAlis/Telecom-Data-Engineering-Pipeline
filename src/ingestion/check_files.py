"""
Expected-file checks and missing-file auditing for a given event day.

Pure functions (expected_files_for_day, extract_event_day, check_landing_files)
have zero DB/Airflow dependencies so they can be unit-tested with tmp_path.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re

from sqlalchemy import text
from sqlalchemy.engine import Engine

_INV_DAY_RE = re.compile(r"cell_inventory_(\d{4}-\d{2}-\d{2})\.csv$")
_CNT_DIR_RE = re.compile(r"dt=(\d{4}-\d{2}-\d{2})")
_CNT_FILE_RE = re.compile(r"counters_(\d{4})(\d{2})(\d{2})_\d{2}")



def has_prior_inventory(
    engine: Engine,
    bronze_schema: str,
) -> bool:
    # Schema names cannot be passed as SQL bind parameters.
    # Validate before interpolating the identifier.
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", bronze_schema):
        raise ValueError(f"Invalid schema name: {bronze_schema}")

    query = text(f"""
        SELECT EXISTS (
            SELECT 1
            FROM {bronze_schema}.cell_inventory_raw
            LIMIT 1
        )
    """)

    with engine.connect() as conn:
        return bool(conn.execute(query).scalar_one())


def expected_files_for_day(event_day: str) -> dict[str, list[str]]:
    """
    Build expected relative paths (from DATA_DIR) for `event_day` (YYYY-MM-DD):
      - 1 inventory file: landing/inventory/cell_inventory_YYYY-MM-DD.csv
      - 24 counter files: landing/counters/dt=YYYY-MM-DD/counters_YYYYMMDD_HH.csv (00..23)
    """
    dt = datetime.strptime(event_day, "%Y-%m-%d")
    ymd = dt.strftime("%Y%m%d")
    return {
        "inventory": [f"landing/inventory/cell_inventory_{event_day}.csv"],
        "counters": [
            f"landing/counters/dt={event_day}/counters_{ymd}_{hh:02d}.csv"
            for hh in range(24)
        ],
    }


def extract_event_day(path: Path, kind: str) -> str | None:
    """Parse YYYY-MM-DD event day from a landing file path/name."""
    if kind == "inventory":
        m = _INV_DAY_RE.search(path.name)
        return m.group(1) if m else None
    if kind == "counters":
        m_dir = _CNT_DIR_RE.search(path.as_posix())
        if m_dir:
            return m_dir.group(1)
        m_file = _CNT_FILE_RE.search(path.name)
        if m_file:
            return f"{m_file.group(1)}-{m_file.group(2)}-{m_file.group(3)}"
        return None
    return None


def check_landing_files(
    data_dir: Path,
    event_day: str,
    run_day: str | None = None,
    has_prior_inventory: bool = True,
) -> dict:
    """
    Compare expected files for `event_day` against `data_dir`.
    Returns an XCom-serializable dict with expected/found/missing lists and run flags.

    Option 2 rule: `run_dbt` is True when today's inventory is present, OR when
    counters are present AND `bronze.cell_inventory_raw` already has prior rows
    (so `dim_cell` is non-empty and the `fact -> dim_cell` test can pass).
    """
    expected = expected_files_for_day(event_day)
    result: dict = {
        "event_day": event_day,
        "run_day": run_day or event_day,
    }

    for kind in ("inventory", "counters"):
        exp_list = expected[kind]
        found = [rel for rel in exp_list if (data_dir / rel).is_file()]
        missing = [rel for rel in exp_list if rel not in found]
        result[kind] = {
            "expected": exp_list,
            "found": found,
            "missing": missing,
        }

    run_inventory = len(result["inventory"]["missing"]) == 0
    run_counters = len(result["counters"]["found"]) > 0
    result["run_inventory"] = run_inventory
    result["run_counters"] = run_counters
    result["has_prior_inventory"] = has_prior_inventory
    result["run_dbt"] = run_inventory or (run_counters and has_prior_inventory)
    return result


def has_prior_inventory(engine: Engine, bronze_schema: str = "bronze") -> bool:
    """Return True if {bronze_schema}.cell_inventory_raw already has at least 1 row."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT 1 FROM {bronze_schema}.cell_inventory_raw LIMIT 1")
        ).fetchone()
    return row is not None


def record_missing_files(
    engine: Engine,
    check_result: dict,
    ops_schema: str = "ops",
) -> int:
    """
    Upsert one 'missing' row per missing file into {ops_schema}.file_audit
    keyed on (file_name, run_day).  Never overwrites an existing 'success' row.
    Returns the number of missing files recorded.
    """
    now = datetime.now(tz=timezone.utc)
    event_day = check_result["event_day"]
    run_day = check_result.get("run_day") or event_day

    records: list[dict] = []
    for kind in ("inventory", "counters"):
        for rel in check_result[kind]["missing"]:
            records.append({
                "fn": Path(rel).name,
                "kind": kind,
                "event_day": event_day,
                "run_day": run_day,
                "now": now,
            })

    if not records:
        return 0

    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                INSERT INTO {ops_schema}.file_audit (
                    file_name, kind, event_day, run_day,
                    checksum, status, started_at, finished_at, detected_at, error
                ) VALUES (
                    :fn, :kind, :event_day, :run_day,
                    '', 'missing', :now, :now, :now, 'file missing from landing'
                )
                ON CONFLICT (file_name, run_day) DO UPDATE
                    SET kind        = EXCLUDED.kind,
                        event_day   = EXCLUDED.event_day,
                        status      = CASE
                                        WHEN {ops_schema}.file_audit.status = 'success'
                                        THEN 'success'
                                        ELSE 'missing'
                                      END,
                        detected_at = EXCLUDED.detected_at,
                        finished_at = CASE
                                        WHEN {ops_schema}.file_audit.status = 'success'
                                        THEN {ops_schema}.file_audit.finished_at
                                        ELSE EXCLUDED.finished_at
                                      END,
                        error       = CASE
                                        WHEN {ops_schema}.file_audit.status = 'success'
                                        THEN {ops_schema}.file_audit.error
                                        ELSE EXCLUDED.error
                                      END
                """
            ),
            records,
        )
    return len(records)
