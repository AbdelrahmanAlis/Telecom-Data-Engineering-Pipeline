"""
Unit tests for ingestion.validate — pure functions, no DB, no files.

Each test targets exactly one rule so a failure tells you exactly what broke.
"""
from __future__ import annotations

import pandas as pd
import pytest

from ingestion.validate import (
    COUNTER_COLUMNS,
    INVENTORY_COLUMNS,
    OPENCELLID_COLUMNS,
    FileValidationError,
    check_columns,
    check_not_empty,
    group_violations,
    validate_counters,
    validate_inventory,
    validate_opencellid,
)


# ---------------------------------------------------------------------------
# Helpers — build small DataFrames
# ---------------------------------------------------------------------------

def good_counter(**overrides) -> pd.DataFrame:
    """Return a single valid counter row; override any field via kwargs."""
    base = {
        "cell_key":               "234-10-1234-5",
        "ts_hour":                "2026-08-01 00:00:00",
        "erab_setup_attempts":    "100",
        "erab_setup_success":     "99",
        "erab_releases_total":    "98",
        "erab_abnormal_releases": "1",
        "dl_volume_mb":           "1024.5",
        "ul_volume_mb":           "256.1",
        "prb_dl_used":            "40",
        "prb_dl_available":       "50",
        "active_users_avg":       "12.3",
    }
    base.update(overrides)
    return pd.DataFrame([base])


def good_inventory(**overrides) -> pd.DataFrame:
    base = {
        "cell_key":         "234-10-1234-5",
        "region":           "cairo",
        "vendor":           "vendor_a",
        "software_version": "1.0",
        "bandwidth_mhz":    "20",
    }
    base.update(overrides)
    return pd.DataFrame([base])


def good_opencellid(**overrides) -> pd.DataFrame:
    base = {
        "radio": "LTE", "mcc": "602", "net": "2", "area": "11431",
        "cell": "2861427", "unit": "390", "lon": "31.147", "lat": "29.9945",
        "range": "1000", "samples": "7", "changeable": "1",
        "created": "1491205189", "updated": "1794670647", "averageSignal": "0",
    }
    base.update(overrides)
    return pd.DataFrame([base])


def reasons(violations) -> list[str]:
    """Extract just the reason strings from a violations list."""
    return [r for _, r in violations]


# ===========================================================================
# check_columns
# ===========================================================================

class TestCheckColumns:
    def test_valid_counter_columns_pass(self):
        check_columns(good_counter(), COUNTER_COLUMNS, "f.csv")  # no exception

    def test_valid_inventory_columns_pass(self):
        check_columns(good_inventory(), INVENTORY_COLUMNS, "f.csv")

    def test_missing_column_raises(self):
        df = good_counter().drop(columns=["ts_hour"])
        with pytest.raises(FileValidationError, match="missing columns"):
            check_columns(df, COUNTER_COLUMNS, "f.csv")

    def test_extra_column_raises(self):
        df = good_counter()
        df["unexpected"] = "oops"
        with pytest.raises(FileValidationError, match="extra columns"):
            check_columns(df, COUNTER_COLUMNS, "f.csv")

    def test_missing_and_extra_both_reported(self):
        df = good_counter().drop(columns=["ts_hour"])
        df["unexpected"] = "oops"
        with pytest.raises(FileValidationError) as exc:
            check_columns(df, COUNTER_COLUMNS, "f.csv")
        msg = str(exc.value)
        assert "missing columns" in msg
        assert "extra columns" in msg

    def test_error_message_contains_file_name(self):
        df = good_counter().drop(columns=["ts_hour"])
        with pytest.raises(FileValidationError, match="myfile.csv"):
            check_columns(df, COUNTER_COLUMNS, "myfile.csv")

    def test_optional_column_allowed_when_configured(self):
        df = good_counter()
        df["nr_carrier_active"] = "1"
        check_columns(df, COUNTER_COLUMNS, "f.csv", optional=["nr_carrier_active"])

    def test_unapproved_extra_column_still_raises_with_optional(self):
        df = good_counter()
        df["nr_carrier_active"] = "1"
        df["unknown_col"] = "x"
        with pytest.raises(FileValidationError, match="unknown_col"):
            check_columns(df, COUNTER_COLUMNS, "f.csv", optional=["nr_carrier_active"])


# ===========================================================================
# check_not_empty
# ===========================================================================

class TestCheckNotEmpty:
    def test_non_empty_passes(self):
        check_not_empty(good_counter(), "f.csv")  # no exception

    def test_zero_rows_raises(self):
        df = pd.DataFrame(columns=COUNTER_COLUMNS)
        with pytest.raises(FileValidationError, match="empty file"):
            check_not_empty(df, "f.csv")


# ===========================================================================
# validate_counters
# ===========================================================================

class TestValidateCounters:

    # --- happy path ---
    def test_clean_row_has_no_violations(self):
        assert validate_counters(good_counter()) == []

    # --- R1: null cell_key ---
    def test_r1_null_cell_key(self):
        assert "null_cell_key" in reasons(validate_counters(good_counter(cell_key=None)))

    def test_r1_blank_cell_key(self):
        assert "null_cell_key" in reasons(validate_counters(good_counter(cell_key="   ")))

    def test_r1_empty_string_cell_key(self):
        assert "null_cell_key" in reasons(validate_counters(good_counter(cell_key="")))

    # --- R2: null / invalid ts_hour ---
    def test_r2_null_ts_hour(self):
        assert "null_or_invalid_ts_hour" in reasons(
            validate_counters(good_counter(ts_hour=None))
        )

    def test_r2_invalid_ts_hour_string(self):
        assert "null_or_invalid_ts_hour" in reasons(
            validate_counters(good_counter(ts_hour="not-a-date"))
        )

    def test_r2_valid_ts_passes(self):
        assert "null_or_invalid_ts_hour" not in reasons(
            validate_counters(good_counter(ts_hour="2026-08-01 12:00:00"))
        )

    # --- R3: negative values ---
    @pytest.mark.parametrize("col", [
        "erab_setup_attempts",
        "erab_setup_success",
        "erab_releases_total",
        "erab_abnormal_releases",
        "dl_volume_mb",
        "ul_volume_mb",
        "prb_dl_used",
        "prb_dl_available",
        "active_users_avg",
    ])
    def test_r3_negative_value(self, col):
        viols = validate_counters(good_counter(**{col: "-1"}))
        assert f"negative_value:{col}" in reasons(viols)

    def test_r3_zero_is_valid(self):
        viols = validate_counters(good_counter(erab_setup_attempts="0"))
        assert not any(r.startswith("negative_value") for r in reasons(viols))

    @pytest.mark.parametrize("col", [
        "erab_setup_attempts",
        "erab_setup_success",
        "erab_releases_total",
        "erab_abnormal_releases",
        "dl_volume_mb",
        "ul_volume_mb",
        "prb_dl_used",
        "prb_dl_available",
        "active_users_avg",
    ])
    def test_r3_null_counter_rejected(self, col):
        viols = validate_counters(good_counter(**{col: None}))
        assert f"null_counter:{col}" in reasons(viols)

    def test_r3_blank_counter_rejected(self):
        viols = validate_counters(good_counter(dl_volume_mb=""))
        assert "null_counter:dl_volume_mb" in reasons(viols)

    # --- R4: success > attempts ---
    def test_r4_success_exceeds_attempts(self):
        viols = validate_counters(
            good_counter(erab_setup_success="101", erab_setup_attempts="100")
        )
        assert "success_exceeds_attempts" in reasons(viols)

    def test_r4_success_equals_attempts_ok(self):
        viols = validate_counters(
            good_counter(erab_setup_success="100", erab_setup_attempts="100")
        )
        assert "success_exceeds_attempts" not in reasons(viols)

    # --- R5: abnormal > total releases ---
    def test_r5_abnormal_exceeds_total(self):
        viols = validate_counters(
            good_counter(erab_abnormal_releases="10", erab_releases_total="5")
        )
        assert "abnormal_exceeds_total" in reasons(viols)

    def test_r5_abnormal_equals_total_ok(self):
        viols = validate_counters(
            good_counter(erab_abnormal_releases="5", erab_releases_total="5")
        )
        assert "abnormal_exceeds_total" not in reasons(viols)

    # --- R6: prb_used > prb_available ---
    def test_r6_prb_used_exceeds_available(self):
        viols = validate_counters(
            good_counter(prb_dl_used="60", prb_dl_available="50")
        )
        assert "prb_used_exceeds_available" in reasons(viols)

    def test_r6_prb_used_equals_available_ok(self):
        viols = validate_counters(
            good_counter(prb_dl_used="50", prb_dl_available="50")
        )
        assert "prb_used_exceeds_available" not in reasons(viols)

    # --- multiple violations on one row ---
    def test_multiple_reasons_on_one_row(self):
        """A row with 3 violations must report all 3 reasons."""
        df = good_counter(
            cell_key=None,                    # R1
            erab_setup_success="999",         # R4 (also R3 indirectly, but dominates)
            erab_setup_attempts="1",
        )
        grouped = group_violations(validate_counters(df))
        assert len(grouped) == 1             # one bad row
        row_reasons = grouped[list(grouped)[0]].split("|")
        assert "null_cell_key" in row_reasons
        assert "success_exceeds_attempts" in row_reasons

    # --- multi-row DataFrame ---
    def test_only_bad_rows_flagged(self):
        good = good_counter(cell_key="A").iloc[0].to_dict()
        bad  = good_counter(cell_key=None).iloc[0].to_dict()
        df = pd.DataFrame([good, bad])
        viols = validate_counters(df)
        bad_indices = {idx for idx, _ in viols}
        assert 0 not in bad_indices  # row 0 (good) must NOT appear
        assert 1 in bad_indices      # row 1 (bad) must appear


# ===========================================================================
# validate_inventory
# ===========================================================================

class TestValidateInventory:
    def test_clean_row_passes(self):
        assert validate_inventory(good_inventory()) == []

    def test_null_cell_key_flagged(self):
        assert "null_cell_key" in reasons(
            validate_inventory(good_inventory(cell_key=None))
        )

    def test_blank_cell_key_flagged(self):
        assert "null_cell_key" in reasons(
            validate_inventory(good_inventory(cell_key=""))
        )


# ===========================================================================
# group_violations
# ===========================================================================

class TestGroupViolations:
    def test_empty_input(self):
        assert group_violations([]) == {}

    def test_single_reason(self):
        assert group_violations([(0, "r1")]) == {0: "r1"}

    def test_two_reasons_same_row(self):
        result = group_violations([(0, "r1"), (0, "r2")])
        assert result == {0: "r1|r2"}

    def test_two_rows(self):
        result = group_violations([(0, "r1"), (1, "r2")])
        assert result == {0: "r1", 1: "r2"}

    def test_mixed(self):
        result = group_violations([(0, "r1"), (1, "r2"), (0, "r3")])
        assert result[0] == "r1|r3"
        assert result[1] == "r2"


# ===========================================================================
# validate_opencellid
# ===========================================================================

class TestValidateOpenCellID:
    def test_opencellid_columns_check(self):
        check_columns(good_opencellid(), OPENCELLID_COLUMNS, "602.csv")
        df_bad = good_opencellid().drop(columns=["averageSignal"])
        with pytest.raises(FileValidationError, match="missing columns"):
            check_columns(df_bad, OPENCELLID_COLUMNS, "602.csv")

    def test_valid_opencellid_pass(self):
        assert validate_opencellid(good_opencellid()) == []

    def test_null_cell_raises(self):
        assert "null_cell" in reasons(
            validate_opencellid(good_opencellid(cell=None))
        )
