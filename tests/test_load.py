"""
Integration tests for ingestion.load.

All tests use the test-schema fixtures from conftest.py.
Real bronze/ops schemas are NEVER touched.
"""
from __future__ import annotations

import csv
from pathlib import Path

import pytest
from sqlalchemy import text

from ingestion.load import ingest_directory, ingest_file
from tests.constants import TEST_BRONZE, TEST_OPS


# ---------------------------------------------------------------------------
# Helpers — write small CSV files into tmp_path
# ---------------------------------------------------------------------------

COUNTER_COLS = [
    "cell_key", "ts_hour",
    "erab_setup_attempts", "erab_setup_success",
    "erab_releases_total", "erab_abnormal_releases",
    "dl_volume_mb", "ul_volume_mb",
    "prb_dl_used", "prb_dl_available",
    "active_users_avg",
]

INVENTORY_COLS = [
    "cell_key", "region", "vendor", "software_version", "bandwidth_mhz",
]


def write_counters(path: Path, rows: list[dict]) -> Path:
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COUNTER_COLS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def write_inventory(path: Path, rows: list[dict]) -> Path:
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=INVENTORY_COLS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def good_counter(cell_key: str = "A-1-2-3", ts: str = "2026-08-01 00:00:00") -> dict:
    return {
        "cell_key": cell_key, "ts_hour": ts,
        "erab_setup_attempts": 100, "erab_setup_success": 99,
        "erab_releases_total": 98,  "erab_abnormal_releases": 1,
        "dl_volume_mb": 1024.5,     "ul_volume_mb": 256.1,
        "prb_dl_used": 40,          "prb_dl_available": 50,
        "active_users_avg": 12.3,
    }


def count_rows(engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()


def _ingest(engine, path: Path, kind: str = "counters") -> dict:
    return ingest_file(
        engine, path, kind,
        bronze_schema=TEST_BRONZE, ops_schema=TEST_OPS,
    )


def _ingest_dir(engine, root: Path, kind: str = "counters", limit=None) -> list[dict]:
    return ingest_directory(
        engine, root, kind, limit,
        bronze_schema=TEST_BRONZE, ops_schema=TEST_OPS,
    )


# ===========================================================================
# Idempotency
# ===========================================================================

class TestIdempotency:
    def test_second_run_skips_all_files(self, clean_db, tmp_path):
        """
        Run ingestion on 3 files twice.
        First run → all 'success'.
        Second run → all 'skipped', zero new bronze rows.
        """
        engine = clean_db
        landing = tmp_path / "landing" / "counters" / "dt=2026-08-01"
        landing.mkdir(parents=True)
        for h in range(3):
            write_counters(
                landing / f"counters_20260801_0{h}.csv",
                [good_counter(ts=f"2026-08-01 0{h}:00:00")],
            )

        # First run
        r1 = _ingest_dir(engine, tmp_path)
        count_after_first = count_rows(engine, f"{TEST_BRONZE}.counters_raw")
        assert len(r1) == 3
        assert all(r["status"] == "success" for r in r1), r1

        # Second run
        r2 = _ingest_dir(engine, tmp_path)
        count_after_second = count_rows(engine, f"{TEST_BRONZE}.counters_raw")

        assert all(r["status"] == "skipped" for r in r2), r2
        assert sum(r["rows_loaded"] for r in r2) == 0
        assert count_after_first == count_after_second   # no new rows


# ===========================================================================
# Reconciliation
# ===========================================================================

class TestReconciliation:
    def test_rows_read_equals_loaded_plus_rejected(self, clean_db, tmp_path):
        """rows_read == rows_loaded + rows_rejected for every audit entry."""
        engine = clean_db
        f = tmp_path / "counters_recon_00.csv"
        rows = [
            good_counter(cell_key="A-1-2-3", ts="2026-08-01 00:00:00"),
            good_counter(cell_key="A-1-2-4", ts="2026-08-01 01:00:00"),
            # bad row: success > attempts
            {**good_counter(cell_key="A-1-2-5", ts="2026-08-01 02:00:00"),
             "erab_setup_success": 999, "erab_setup_attempts": 1},
        ]
        write_counters(f, rows)

        result = _ingest(engine, f)

        assert result["rows_read"]     == 3
        assert result["rows_loaded"]   == 2
        assert result["rows_rejected"] == 1
        assert result["rows_read"] == result["rows_loaded"] + result["rows_rejected"]

        # Verify the audit row in the DB matches
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    f"SELECT rows_read, rows_loaded, rows_rejected "
                    f"FROM {TEST_OPS}.file_audit WHERE file_name = :fn"
                ),
                {"fn": f.name},
            ).fetchone()
        assert row is not None
        assert row.rows_read == row.rows_loaded + row.rows_rejected

    def test_reconciliation_query_returns_zero_mismatches(self, clean_db, tmp_path):
        """
        The reconciliation SQL from the DoD must return 0 rows after a full run.
        """
        engine = clean_db
        for i in range(5):
            f = tmp_path / f"counters_000{i}.csv"
            write_counters(f, [good_counter(cell_key=f"A-{i}", ts=f"2026-08-01 0{i}:00:00")])
            _ingest(engine, f)

        with engine.connect() as conn:
            mismatches = conn.execute(
                text(
                    f"SELECT COUNT(*) FROM {TEST_OPS}.file_audit "
                    "WHERE rows_read <> rows_loaded + rows_rejected"
                )
            ).scalar()
        assert mismatches == 0


# ===========================================================================
# Corrupt file
# ===========================================================================

class TestCorruptFile:
    def test_corrupt_csv_audit_failed_no_bronze_rows(self, clean_db, tmp_path):
        """
        A file with binary garbage:
        - audit row must exist with status='failed'
        - zero bronze rows inserted
        - no exception propagated to the caller
        """
        engine = clean_db
        f = tmp_path / "corrupt_counters_00.csv"
        f.write_bytes(b"\x00\x01\x02 not csv \xff\xfe")

        before = count_rows(engine, f"{TEST_BRONZE}.counters_raw")
        result = _ingest(engine, f)

        assert result["status"] == "failed"
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == before

        with engine.connect() as conn:
            status = conn.execute(
                text(
                    f"SELECT status FROM {TEST_OPS}.file_audit WHERE file_name = :fn"
                ),
                {"fn": f.name},
            ).scalar()
        assert status == "failed"

    def test_corrupt_file_does_not_block_next_file(self, clean_db, tmp_path):
        """After a corrupt file fails, the next valid file must still load."""
        engine = clean_db
        bad = tmp_path / "bad.csv"
        bad.write_bytes(b"\xff\xfe garbage")

        good = tmp_path / "good.csv"
        write_counters(good, [good_counter()])

        _ingest(engine, bad)
        result = _ingest(engine, good)

        assert result["status"] == "success"
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 1


# ===========================================================================
# Partial bad file (some rows bad, some good)
# ===========================================================================

class TestPartiallyBadFile:
    def test_good_rows_load_bad_rows_go_to_rejected(self, clean_db, tmp_path):
        """8 good + 2 bad rows → 8 bronze, 2 rejected, audit status=success."""
        engine = clean_db
        rows = [good_counter(cell_key=f"A-{i}", ts=f"2026-08-01 0{i}:00:00")
                for i in range(8)]
        # 2 bad rows: empty cell_key
        rows.append({**good_counter(ts="2026-08-01 08:00:00"), "cell_key": ""})
        rows.append({**good_counter(ts="2026-08-01 09:00:00"), "cell_key": None})

        f = tmp_path / "mixed_counters.csv"
        write_counters(f, rows)
        result = _ingest(engine, f)

        assert result["rows_read"]     == 10
        assert result["rows_loaded"]   == 8
        assert result["rows_rejected"] == 2
        assert result["status"]        == "success"

        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 8
        assert count_rows(engine, f"{TEST_OPS}.rejected_rows")   == 2

    def test_rejected_rows_have_reason_and_raw_row(self, clean_db, tmp_path):
        """Rejected rows must store a non-empty reason and a JSON raw_row."""
        engine = clean_db
        f = tmp_path / "partial_bad.csv"
        write_counters(f, [
            good_counter(),
            {**good_counter(ts="2026-08-01 01:00:00"),
             "erab_setup_success": 999, "erab_setup_attempts": 1},
        ])
        _ingest(engine, f)

        with engine.connect() as conn:
            row = conn.execute(
                text(f"SELECT reason, raw_row FROM {TEST_OPS}.rejected_rows LIMIT 1")
            ).fetchone()
        assert row is not None
        assert row.reason != ""
        assert row.raw_row is not None   # psycopg2 returns a dict for JSONB


# ===========================================================================
# Already-loaded guard
# ===========================================================================

class TestAlreadyLoaded:
    def test_already_success_returns_skipped(self, clean_db, tmp_path):
        """A file already in audit with status='success' must be skipped."""
        engine = clean_db
        f = tmp_path / "already.csv"
        write_counters(f, [good_counter()])

        r1 = _ingest(engine, f)
        assert r1["status"] == "success"

        r2 = _ingest(engine, f)
        assert r2["status"] == "skipped"
        assert r2["rows_loaded"] == 0

    def test_skipped_file_adds_no_audit_row(self, clean_db, tmp_path):
        """A skipped file must NOT add a second audit row."""
        engine = clean_db
        f = tmp_path / "once.csv"
        write_counters(f, [good_counter()])

        _ingest(engine, f)
        _ingest(engine, f)  # skipped

        with engine.connect() as conn:
            cnt = conn.execute(
                text(
                    f"SELECT COUNT(*) FROM {TEST_OPS}.file_audit "
                    "WHERE file_name = :fn"
                ),
                {"fn": f.name},
            ).scalar()
        assert cnt == 1  # only one audit row, not two


# ===========================================================================
# Inventory
# ===========================================================================

class TestInventoryIngestion:
    def test_valid_inventory_loads(self, clean_db, tmp_path):
        engine = clean_db
        f = tmp_path / "cell_inventory_2026-08-01.csv"
        write_inventory(f, [
            {"cell_key": "A-1-2-3", "region": "cairo",
             "vendor": "vendor_a", "software_version": "1.0", "bandwidth_mhz": 20},
            {"cell_key": "A-1-2-4", "region": "alexandria",
             "vendor": "vendor_b", "software_version": "1.0", "bandwidth_mhz": 10},
        ])
        result = _ingest(engine, f, kind="inventory")

        assert result["status"]      == "success"
        assert result["rows_loaded"] == 2
        assert count_rows(engine, f"{TEST_BRONZE}.cell_inventory_raw") == 2


# ===========================================================================
# OpenCelliD
# ===========================================================================

OPENCELLID_COLS = [
    "radio", "mcc", "net", "area", "cell", "unit", "lon", "lat",
    "range", "samples", "changeable", "created", "updated", "averageSignal",
]


def write_opencellid(path: Path, rows: list[dict]) -> Path:
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=OPENCELLID_COLS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def good_opencellid_row(cell: str = "2861427") -> dict:
    return {
        "radio": "LTE", "mcc": "602", "net": "2", "area": "11431",
        "cell": cell, "unit": "390", "lon": "31.147", "lat": "29.9945",
        "range": "1000", "samples": "7", "changeable": "1",
        "created": "1491205189", "updated": "1794670647", "averageSignal": "0",
    }


class TestOpenCellIDIngestion:
    def test_opencellid_loads_successfully(self, clean_db, tmp_path):
        engine = clean_db
        f = tmp_path / "602.csv"
        write_opencellid(f, [good_opencellid_row("1001"), good_opencellid_row("1002")])
        results = _ingest_dir(engine, tmp_path, kind="opencellid")

        assert len(results) == 1
        assert results[0]["status"] == "success"
        assert results[0]["rows_loaded"] == 2
        assert count_rows(engine, f"{TEST_BRONZE}.opencellid_raw") == 2

    def test_opencellid_idempotent(self, clean_db, tmp_path):
        engine = clean_db
        f = tmp_path / "602.csv"
        write_opencellid(f, [good_opencellid_row("1001")])

        r1 = _ingest_dir(engine, tmp_path, kind="opencellid")
        r2 = _ingest_dir(engine, tmp_path, kind="opencellid")

        assert r1[0]["status"] == "success"
        assert r2[0]["status"] == "skipped"
        assert count_rows(engine, f"{TEST_BRONZE}.opencellid_raw") == 1


# ===========================================================================
# Phase 2b Fault Handling (D1-D6)
# ===========================================================================

class TestFaultHandling:
    def test_d1_intra_file_dup_loaded_to_bronze(self, clean_db, tmp_path):
        """D1: exact duplicate rows inside a file are both loaded into bronze (append-only)."""
        engine = clean_db
        f = tmp_path / "counters_20260801_00.csv"
        row = good_counter()
        write_counters(f, [row, row])

        res = _ingest(engine, f)
        assert res["status"] == "success"
        assert res["rows_loaded"] == 2
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 2

    def test_d1_correction_file_loaded_to_bronze(self, clean_db, tmp_path):
        """D1: a later _fix.csv file with corrected values loads to bronze alongside original."""
        engine = clean_db
        f_orig = tmp_path / "counters_20260801_00.csv"
        f_fix = tmp_path / "counters_20260801_00_fix.csv"
        write_counters(f_orig, [good_counter()])
        write_counters(f_fix, [{**good_counter(), "dl_volume_mb": 2048.0}])

        r1 = _ingest(engine, f_orig)
        r2 = _ingest(engine, f_fix)
        assert r1["status"] == "success"
        assert r2["status"] == "success"
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 2

    def test_d2_late_file_loaded_on_second_run(self, clean_db, tmp_path):
        """D2: late files released after run 1 are picked up on run 2 while old files skip."""
        from generate_data import release_late_files

        engine = clean_db
        landing = tmp_path / "landing" / "counters" / "dt=2026-08-01"
        late = tmp_path / "landing_late" / "counters" / "dt=2026-08-01"
        landing.mkdir(parents=True)
        late.mkdir(parents=True)

        write_counters(landing / "counters_20260801_00.csv", [good_counter(ts="2026-08-01 00:00:00")])
        write_counters(late / "counters_20260801_01.csv", [good_counter(ts="2026-08-01 01:00:00")])

        r1 = _ingest_dir(engine, tmp_path)
        assert len(r1) == 1
        assert r1[0]["status"] == "success"

        moved = release_late_files(tmp_path)
        assert len(moved) == 1

        r2 = _ingest_dir(engine, tmp_path)
        statuses = {r["file_name"]: r["status"] for r in r2}
        assert statuses["counters_20260801_00.csv"] == "skipped"
        assert statuses["counters_20260801_01.csv"] == "success"
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 2

    def test_d3_null_counter_and_null_keys_rejected(self, clean_db, tmp_path):
        """D3 (DQ-01): null counter, null cell_key, and null ts_hour are all rejected."""
        engine = clean_db
        f = tmp_path / "counters_20260801_00.csv"
        write_counters(f, [
            {**good_counter(cell_key="C-1"), "dl_volume_mb": ""},           # null counter
            {**good_counter(cell_key=""), "ts_hour": "2026-08-01 00:00:00"},  # null cell_key
            {**good_counter(cell_key="C-3"), "ts_hour": ""},                # null ts_hour
        ])

        res = _ingest(engine, f)
        assert res["status"] == "success"
        assert res["rows_loaded"] == 0
        assert res["rows_rejected"] == 3
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 0

        with engine.connect() as conn:
            reasons = [
                r[0] for r in conn.execute(
                    text(f"SELECT reason FROM {TEST_OPS}.rejected_rows ORDER BY row_number")
                ).fetchall()
            ]
        assert reasons == [
            "null_counter:dl_volume_mb",
            "null_cell_key",
            "null_or_invalid_ts_hour",
        ]

    def test_d4_impossible_values_rejected_with_reasons(self, clean_db, tmp_path):
        """D4: abnormal > total, success > attempts, and negative values are rejected."""
        engine = clean_db
        f = tmp_path / "counters_20260801_00.csv"
        write_counters(f, [
            {**good_counter(cell_key="C-1"), "erab_abnormal_releases": 50, "erab_releases_total": 10},
            {**good_counter(cell_key="C-2"), "erab_setup_success": 120, "erab_setup_attempts": 100},
            {**good_counter(cell_key="C-3"), "dl_volume_mb": -5},
        ])

        res = _ingest(engine, f)
        assert res["status"] == "success"
        assert res["rows_loaded"] == 0
        assert res["rows_rejected"] == 3

        with engine.connect() as conn:
            reasons = [
                r[0] for r in conn.execute(
                    text(f"SELECT reason FROM {TEST_OPS}.rejected_rows ORDER BY row_number")
                ).fetchall()
            ]
        assert reasons == [
            "abnormal_exceeds_total",
            "success_exceeds_attempts",
            "negative_value:dl_volume_mb",
        ]

    def test_d5_truncated_file_partial_load(self, clean_db, tmp_path):
        """D5: a file truncated mid-row loads complete rows and rejects the partial row."""
        engine = clean_db
        f = tmp_path / "counters_20260801_00.csv"
        write_counters(f, [
            good_counter(cell_key="C-1"),
            good_counter(cell_key="C-2"),
        ])
        # Append a partial 3rd row (cell_key only)
        with f.open("a", encoding="utf-8") as fh:
            fh.write("C-3,")

        res = _ingest(engine, f)
        assert res["status"] == "success"
        assert res["rows_loaded"] == 2
        assert res["rows_rejected"] == 1
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 2

    def test_d6_extra_columns_rejected(self, clean_db, tmp_path):
        """D6 (decision): files with an unexpected extra column are rejected completely."""
        engine = clean_db
        f = tmp_path / "counters_20261001_00.csv"
        cols = COUNTER_COLS + ["nr_carrier_active"]
        with f.open("w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=cols)
            writer.writeheader()
            writer.writerow({**good_counter(), "nr_carrier_active": 1})

        res = _ingest(engine, f)
        assert res["status"] == "failed"
        assert res["rows_loaded"] == 0
        assert "extra columns" in (res["error"] or "")
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 0

        with engine.connect() as conn:
            row = conn.execute(
                text(f"SELECT status, error FROM {TEST_OPS}.file_audit WHERE file_name = :fn"),
                {"fn": f.name},
            ).fetchone()
        assert row.status == "failed"
        assert "extra columns" in row.error

    def test_d6_optional_column_accepted_and_stored_in_extra_cols(self, clean_db, tmp_path):
        """D6 Option 1: after approval, failed file retries and stores extra column in extra_cols JSONB."""
        engine = clean_db
        f = tmp_path / "counters_20261001_00.csv"
        cols = COUNTER_COLS + ["nr_carrier_active"]
        with f.open("w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=cols)
            writer.writeheader()
            writer.writerow({**good_counter(), "nr_carrier_active": "1"})

        # Run 1: unapproved -> fails
        r1 = _ingest(engine, f)
        assert r1["status"] == "failed"
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 0

        # Run 2: approved via optional_columns -> retries and loads into extra_cols JSONB
        r2 = ingest_file(
            engine, f, "counters",
            bronze_schema=TEST_BRONZE, ops_schema=TEST_OPS,
            optional_columns=["nr_carrier_active"],
        )
        assert r2["status"] == "success"
        assert r2["rows_loaded"] == 1
        with engine.connect() as conn:
            extra = conn.execute(
                text(f"SELECT extra_cols FROM {TEST_BRONZE}.counters_raw LIMIT 1")
            ).scalar()
        assert extra == {"nr_carrier_active": "1"}

    def test_faults_truth_end_to_end_verification(self, clean_db, tmp_path):
        """
        Generate a small faulty dataset (10 cells, 65 days) and verify every
        fault in faults_truth.csv matches actual ingestion outcomes in bronze_test / ops_test.
        """
        import subprocess
        import sys
        import pandas as pd
        from generate_data import release_late_files

        engine = clean_db
        cells_file = tmp_path / "cells.csv"
        pd.DataFrame([
            {"cell_key": f"602-2-100-{1000 + i}", "region": "cairo" if i % 2 == 0 else "alexandria"}
            for i in range(10)
        ]).to_csv(cells_file, index=False)

        gen_script = Path(__file__).resolve().parent.parent / "src" / "generate_data.py"
        out_dir = tmp_path / "data_faulty"
        subprocess.run(
            [sys.executable, str(gen_script), "--cells", str(cells_file), "--out", str(out_dir), "--days", "65", "--seed", "42", "--faults"],
            check=True,
        )

        ft = pd.read_csv(out_dir / "faults_truth.csv")

        # Run 1 (before releasing late files)
        _ingest_dir(engine, out_dir, kind="counters")

        # Late files must not be in file_audit yet
        late_names = set(ft.loc[ft["type"] == "late_file", "file"])
        with engine.connect() as conn:
            audited_before = {
                r[0] for r in conn.execute(text(f"SELECT file_name FROM {TEST_OPS}.file_audit")).fetchall()
            }
        assert late_names.isdisjoint(audited_before)

        # Release late files and run 2
        release_late_files(out_dir)
        r2 = _ingest_dir(engine, out_dir, kind="counters")
        r2_by_name = {r["file_name"]: r["status"] for r in r2}
        for lf in late_names:
            assert r2_by_name[lf] == "success"

        # Verify D6 extra_column files (days 60..64 = 5 * 24 = 120 files) failed
        with engine.connect() as conn:
            failed_files = {
                r[0] for r in conn.execute(
                    text(f"SELECT file_name FROM {TEST_OPS}.file_audit WHERE status = 'failed'")
                ).fetchall()
            }
        assert len(failed_files) == 5 * 24  # days 60..64

        # Verify rejected rows match faults_truth for files that passed file-level checks
        expected_rejects = ft[
            ft["type"].isin(["null_counter", "null_cell_key", "null_ts_hour", "impossible_value", "truncated_file"])
            & ~ft["file"].isin(failed_files)
        ]
        with engine.connect() as conn:
            actual_rejects = {
                (r[0], r[1])
                for r in conn.execute(
                    text(f"SELECT source_file, row_number FROM {TEST_OPS}.rejected_rows")
                ).fetchall()
            }
        for _, row in expected_rejects.iterrows():
            assert (row["file"], int(row["row_number"])) in actual_rejects

        # Verify missing files never appear in file_audit
        missing_names = set(ft.loc[ft["type"] == "missing_file", "file"])
        with engine.connect() as conn:
            all_audited = {
                r[0] for r in conn.execute(text(f"SELECT file_name FROM {TEST_OPS}.file_audit")).fetchall()
            }
        assert missing_names.isdisjoint(all_audited)


# ===========================================================================
# Missing-file audit & --day filtering
# ===========================================================================

class TestMissingFileAuditAndDayFilter:
    def test_day_filter_processes_only_requested_day(self, clean_db, tmp_path):
        """ingest_directory(..., day='2026-08-01') ignores files from other days."""
        engine = clean_db
        d1 = tmp_path / "landing" / "counters" / "dt=2026-08-01"
        d2 = tmp_path / "landing" / "counters" / "dt=2026-08-02"
        d1.mkdir(parents=True)
        d2.mkdir(parents=True)
        write_counters(d1 / "counters_20260801_00.csv", [good_counter(ts="2026-08-01 00:00:00")])
        write_counters(d2 / "counters_20260802_00.csv", [good_counter(ts="2026-08-02 00:00:00")])

        res = ingest_directory(
            engine, tmp_path, "counters",
            bronze_schema=TEST_BRONZE, ops_schema=TEST_OPS,
            day="2026-08-01",
        )
        assert [r["file_name"] for r in res] == ["counters_20260801_00.csv"]
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 1

    def test_missing_file_audited_idempotent_and_later_load_succeeds(self, clean_db, tmp_path):
        """
        1) Missing file is recorded with status='missing' in ops.file_audit.
        2) Rerunning check_files for the same day creates no duplicate rows.
        3) When the file later arrives, ingestion loads it to bronze and marks 'success'.
        """
        from ingestion.check_files import check_landing_files, record_missing_files

        engine = clean_db
        day = "2026-08-01"

        # Run 1: empty landing -> 25 missing files audited
        chk1 = check_landing_files(tmp_path, event_day=day, run_day=day)
        n1 = record_missing_files(engine, chk1, ops_schema=TEST_OPS)
        assert n1 == 25
        assert count_rows(engine, f"{TEST_OPS}.file_audit") == 25

        # Run 2 (same day rerun): still 25 rows (no duplicates)
        chk2 = check_landing_files(tmp_path, event_day=day, run_day=day)
        record_missing_files(engine, chk2, ops_schema=TEST_OPS)
        assert count_rows(engine, f"{TEST_OPS}.file_audit") == 25

        # Now counter hour 00 arrives -> must NOT be blocked by 'missing' row
        cnt_dir = tmp_path / "landing" / "counters" / f"dt={day}"
        cnt_dir.mkdir(parents=True)
        f00 = cnt_dir / "counters_20260801_00.csv"
        write_counters(f00, [good_counter(ts="2026-08-01 00:00:00")])

        res = ingest_directory(
            engine, tmp_path, "counters",
            bronze_schema=TEST_BRONZE, ops_schema=TEST_OPS,
            day=day,
        )
        assert len(res) == 1
        assert res[0]["status"] == "success"
        assert count_rows(engine, f"{TEST_BRONZE}.counters_raw") == 1

        with engine.connect() as conn:
            statuses = [
                r[0] for r in conn.execute(
                    text(
                        f"SELECT status FROM {TEST_OPS}.file_audit "
                        "WHERE file_name = 'counters_20260801_00.csv' ORDER BY id"
                    )
                ).fetchall()
            ]
        assert statuses[-1] == "success"

        # Subsequent run skips the now-loaded file
        res2 = ingest_directory(
            engine, tmp_path, "counters",
            bronze_schema=TEST_BRONZE, ops_schema=TEST_OPS,
            day=day,
        )
        assert [r["status"] for r in res2] == ["skipped"]

    def test_has_prior_inventory(self, clean_db, tmp_path):
        """has_prior_inventory returns False on empty bronze, True once inventory exists."""
        from ingestion.check_files import has_prior_inventory

        engine = clean_db
        assert has_prior_inventory(engine, bronze_schema=TEST_BRONZE) is False

        inv_file = tmp_path / "cell_inventory_2026-08-01.csv"
        write_inventory(inv_file, [
            {"cell_key": "A-1-2-3", "region": "cairo",
             "vendor": "vendor_a", "software_version": "1.0", "bandwidth_mhz": 20},
        ])
        _ingest(engine, inv_file, kind="inventory")
        assert has_prior_inventory(engine, bronze_schema=TEST_BRONZE) is True
