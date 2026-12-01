"""
Tests for src/generate_data.py (v1 determinism + v2 --faults & --release-late).
"""
from __future__ import annotations

import hashlib
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from generate_data import (
    FAULT_D1_CORRECTION_FILES,
    FAULT_D2_LATE_FILES,
    FAULT_D3_NULL_KEY_COUNT,
    FAULT_D3_NULL_TS_COUNT,
    FAULT_D5_MISSING_FILES,
    FAULT_D5_TRUNCATED_FILES,
    release_late_files,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
GEN_SCRIPT = REPO_ROOT / "src" / "generate_data.py"


def _make_sample_cells(path: Path, n: int = 10) -> Path:
    rows = [
        {"cell_key": f"602-2-100-{1000 + i}", "region": "cairo" if i % 2 == 0 else "alexandria"}
        for i in range(n)
    ]
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


def _hash_tree(root: Path) -> dict[str, str]:
    """Return {relative_posix_path: sha256} for all files under root."""
    hashes = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            hashes[p.relative_to(root).as_posix()] = hashlib.sha256(p.read_bytes()).hexdigest()
    return hashes


def test_v1_no_faults_deterministic_and_byte_identical(tmp_path):
    """Running without --faults twice with the same seed produces byte-identical files."""
    cells = _make_sample_cells(tmp_path / "cells.csv", n=8)
    out1 = tmp_path / "run1"
    out2 = tmp_path / "run2"

    for out in (out1, out2):
        subprocess.run(
            [sys.executable, str(GEN_SCRIPT), "--cells", str(cells), "--out", str(out), "--days", "5", "--seed", "42"],
            check=True,
        )

    assert _hash_tree(out1) == _hash_tree(out2)
    assert not (out1 / "faults_truth.csv").exists()
    assert not (out1 / "landing_late").exists()


def test_v1_matches_existing_clean_ground_truth_if_present(tmp_path):
    """If clean data/ exists, generator without --faults produces identical ground_truth.csv."""
    clean_gt = REPO_ROOT / "data" / "ground_truth.csv"
    clean_cells = REPO_ROOT / "data" / "monitored_cells.csv"
    if not clean_gt.exists() or not clean_cells.exists():
        pytest.skip("Clean data/ not present")

    out = tmp_path / "v1_check"
    subprocess.run(
        [sys.executable, str(GEN_SCRIPT), "--cells", str(clean_cells), "--out", str(out), "--days", "90", "--seed", "42"],
        check=True,
    )
    # Normalize CRLF (if generated on Windows) vs LF (inside Linux container)
    assert (
        (out / "ground_truth.csv").read_bytes().replace(b"\r\n", b"\n")
        == clean_gt.read_bytes().replace(b"\r\n", b"\n")
    )


def test_faults_flag_produces_faults_truth_and_all_types(tmp_path):
    """--faults writes faults_truth.csv with D1-D6 and excludes incident cells from D1/D3/D4."""
    cells = _make_sample_cells(tmp_path / "cells.csv", n=10)
    out = tmp_path / "faulty"

    subprocess.run(
        [sys.executable, str(GEN_SCRIPT), "--cells", str(cells), "--out", str(out), "--days", "65", "--seed", "42", "--faults"],
        check=True,
    )

    gt = pd.read_csv(out / "ground_truth.csv")
    ft = pd.read_csv(out / "faults_truth.csv")

    assert not ft.empty
    types = set(ft["type"])
    assert "late_file" in types
    assert "missing_file" in types
    assert "truncated_file" in types
    assert "extra_column" in types
    assert "correction_file" in types

    assert (ft["type"] == "late_file").sum() == FAULT_D2_LATE_FILES
    assert (ft["type"] == "missing_file").sum() == FAULT_D5_MISSING_FILES
    assert (ft["type"] == "truncated_file").sum() == FAULT_D5_TRUNCATED_FILES
    assert (ft["type"] == "null_cell_key").sum() == FAULT_D3_NULL_KEY_COUNT
    assert (ft["type"] == "null_ts_hour").sum() == FAULT_D3_NULL_TS_COUNT
    assert ft[ft["type"] == "correction_file"]["file"].nunique() == FAULT_D1_CORRECTION_FILES

    # Incident cells must NEVER be targeted by D1, D3, or D4
    incident_cells = set(gt["cell_key"])
    row_faults = ft[ft["type"].isin(["intra_file_dup", "correction_file", "null_counter", "null_cell_key", "null_ts_hour", "impossible_value"])]
    assert incident_cells.isdisjoint(set(row_faults["cell_key"].dropna()))


def test_release_late_moves_files(tmp_path):
    """--release-late moves all D2 late files from landing_late/ to landing/."""
    cells = _make_sample_cells(tmp_path / "cells.csv", n=10)
    out = tmp_path / "faulty"

    subprocess.run(
        [sys.executable, str(GEN_SCRIPT), "--cells", str(cells), "--out", str(out), "--days", "10", "--seed", "42", "--faults"],
        check=True,
    )

    late_files = list((out / "landing_late").rglob("*.csv"))
    assert len(late_files) == FAULT_D2_LATE_FILES

    moved = release_late_files(out)
    assert len(moved) == FAULT_D2_LATE_FILES
    assert not (out / "landing_late").exists()
    for dst in moved:
        assert dst.exists()
