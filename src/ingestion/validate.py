"""
Validation functions — deliberately side-effect-free (no DB, no I/O).

Design decision: keeping validation pure makes every rule trivially unit-testable
with a small DataFrame.  The same functions can also be called from notebooks or
CI data-quality checks without needing a database connection.
"""
from __future__ import annotations

import pandas as pd


# ---------------------------------------------------------------------------
# Expected column sets (source of truth for file-level column checks)
# ---------------------------------------------------------------------------

COUNTER_COLUMNS: list[str] = [
    "cell_key",
    "ts_hour",
    "erab_setup_attempts",
    "erab_setup_success",
    "erab_releases_total",
    "erab_abnormal_releases",
    "dl_volume_mb",
    "ul_volume_mb",
    "prb_dl_used",
    "prb_dl_available",
    "active_users_avg",
]

# Approved optional counter columns (Option 1 — D6 controlled schema evolution).
# Empty by default so unreviewed vendor columns fail until explicitly added here
# or via the OPTIONAL_COUNTER_COLUMNS environment variable.
OPTIONAL_COUNTER_COLUMNS: list[str] = []

INVENTORY_COLUMNS: list[str] = [
    "cell_key",
    "region",
    "vendor",
    "software_version",
    "bandwidth_mhz",
]

OPENCELLID_COLUMNS: list[str] = [
    "radio",
    "mcc",
    "net",
    "area",
    "cell",
    "unit",
    "lon",
    "lat",
    "range",
    "samples",
    "changeable",
    "created",
    "updated",
    "averageSignal",
]

# Numeric columns that must be >= 0 (R3)
_NUMERIC_COUNTER_COLS: list[str] = [
    "erab_setup_attempts",
    "erab_setup_success",
    "erab_releases_total",
    "erab_abnormal_releases",
    "dl_volume_mb",
    "ul_volume_mb",
    "prb_dl_used",
    "prb_dl_available",
    "active_users_avg",
]

# Approved optional counter columns (Option 1 — D6 controlled schema evolution).
# Empty by default so unreviewed vendor columns fail until explicitly added here
# or via the OPTIONAL_COUNTER_COLUMNS environment variable.
OPTIONAL_COUNTER_COLUMNS: list[str] = []


# ---------------------------------------------------------------------------
# Custom exception
# ---------------------------------------------------------------------------

class FileValidationError(ValueError):
    """Raised when an entire file is invalid (not individual rows)."""


# ---------------------------------------------------------------------------
# File-level checks  (reject the whole file; nothing goes to bronze)
# ---------------------------------------------------------------------------

def check_columns(
    df: pd.DataFrame,
    expected: list[str],
    file_name: str,
    optional: list[str] | tuple[str, ...] | None = None,
) -> None:
    """
    Raise FileValidationError if columns don't match `expected` (+ `optional`).
    Missing required columns or unapproved extra columns both fail the file.
    """
    actual = set(df.columns)
    expected_set = set(expected)
    optional_set = set(optional or ())
    missing = expected_set - actual
    extra = actual - expected_set - optional_set
    parts: list[str] = []
    if missing:
        parts.append(f"missing columns: {sorted(missing)}")
    if extra:
        parts.append(f"extra columns: {sorted(extra)}")
    if parts:
        raise FileValidationError(f"{file_name}: {'; '.join(parts)}")


def check_not_empty(df: pd.DataFrame, file_name: str) -> None:
    """Raise FileValidationError if the file has zero data rows."""
    if df.empty:
        raise FileValidationError(f"{file_name}: empty file")


# ---------------------------------------------------------------------------
# Row-level checks  (bad rows → ops.rejected_rows; good rows still load)
# ---------------------------------------------------------------------------

def validate_counters(df: pd.DataFrame) -> list[tuple[int, str]]:
    """
    Validate every row in a counters DataFrame.

    Returns a list of (0-based row index, reason) tuples — one tuple per
    violation.  A single row may appear multiple times if it has multiple
    violations; use group_violations() to collapse them.
    """
    violations: list[tuple[int, str]] = []

    # R1 — null or blank cell_key
    mask = df["cell_key"].isnull() | (df["cell_key"].astype(str).str.strip() == "")
    for idx in df.index[mask]:
        violations.append((idx, "null_cell_key"))

    # R2 — null ts_hour
    null_ts_mask = df["ts_hour"].isnull()
    for idx in df.index[null_ts_mask]:
        violations.append((idx, "null_or_invalid_ts_hour"))

    # R2 — un-parseable ts_hour (non-null but not a valid timestamp)
    not_null_ts = df.index[~null_ts_mask]
    parsed = pd.to_datetime(df.loc[not_null_ts, "ts_hour"], errors="coerce")
    for idx in not_null_ts[parsed.isnull()]:
        violations.append((idx, "null_or_invalid_ts_hour"))

    # R3a — null / blank / non-numeric values in required counter columns (DQ-01)
    # R3b — negative values in any numeric counter column
    for col in _NUMERIC_COUNTER_COLS:
        if col not in df.columns:
            continue
        numeric = pd.to_numeric(df[col], errors="coerce")
        null_mask = numeric.isna()
        for idx in df.index[null_mask]:
            violations.append((idx, f"null_counter:{col}"))
        neg_mask = numeric.notna() & (numeric < 0)
        for idx in df.index[neg_mask]:
            violations.append((idx, f"negative_value:{col}"))

    # R4 — erab_setup_success > erab_setup_attempts
    success  = pd.to_numeric(df["erab_setup_success"],  errors="coerce")
    attempts = pd.to_numeric(df["erab_setup_attempts"], errors="coerce")
    mask = success.notna() & attempts.notna() & (success > attempts)
    for idx in df.index[mask]:
        violations.append((idx, "success_exceeds_attempts"))

    # R5 — erab_abnormal_releases > erab_releases_total
    abnormal = pd.to_numeric(df["erab_abnormal_releases"], errors="coerce")
    total    = pd.to_numeric(df["erab_releases_total"],    errors="coerce")
    mask = abnormal.notna() & total.notna() & (abnormal > total)
    for idx in df.index[mask]:
        violations.append((idx, "abnormal_exceeds_total"))

    # R6 — prb_dl_used > prb_dl_available
    used      = pd.to_numeric(df["prb_dl_used"],      errors="coerce")
    available = pd.to_numeric(df["prb_dl_available"], errors="coerce")
    mask = used.notna() & available.notna() & (used > available)
    for idx in df.index[mask]:
        violations.append((idx, "prb_used_exceeds_available"))

    return violations


def validate_inventory(df: pd.DataFrame) -> list[tuple[int, str]]:
    """
    Validate every row in an inventory DataFrame.
    Currently only R1 (null cell_key) applies.
    """
    violations: list[tuple[int, str]] = []
    mask = df["cell_key"].isnull() | (df["cell_key"].astype(str).str.strip() == "")
    for idx in df.index[mask]:
        violations.append((idx, "null_cell_key"))
    return violations


def validate_opencellid(df: pd.DataFrame) -> list[tuple[int, str]]:
    """
    Validate every row in an OpenCelliD DataFrame.
    Checks that the cell identifier is present.
    """
    violations: list[tuple[int, str]] = []
    mask = df["cell"].isnull() | (df["cell"].astype(str).str.strip() == "")
    for idx in df.index[mask]:
        violations.append((idx, "null_cell"))
    return violations


def group_violations(
    violations: list[tuple[int, str]],
) -> dict[int, str]:
    """
    Collapse multiple (row_index, reason) tuples for the same row into
    {row_index: "reason1|reason2|..."}.  Preserves insertion order.
    """
    grouped: dict[int, list[str]] = {}
    for idx, reason in violations:
        grouped.setdefault(idx, []).append(reason)
    return {idx: "|".join(reasons) for idx, reasons in grouped.items()}
