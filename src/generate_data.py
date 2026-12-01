"""
Synthetic LTE network-counter generator (v2).

What it does
------------
Pretends to be the "vendor system" that sends hourly performance counters
for a set of cells. It writes plain CSV files into a landing folder.
Your pipeline will later pick those files up, clean them, and compute KPIs.

v1 (default, --faults OFF) = normal behaviour + 4 planted incidents + ground_truth.csv.
v2 (--faults ON)            = v1 + 6 data-fault classes (D1-D6) + faults_truth.csv.
--release-late             = moves D2 late files from landing_late/ into landing/.

Run:
    python src/generate_data.py --cells data/monitored_cells.csv --out data --days 90
    python src/generate_data.py --cells data/monitored_cells.csv --out data_faulty --days 90 --faults
    python src/generate_data.py --release-late --out data_faulty
"""
import argparse
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

# ------------------------------------------------------------------
# Config -- these are ASSUMPTIONS, not real network values. Tweak freely.
# ------------------------------------------------------------------
# Traffic multiplier per hour of day (0..23): quiet at night, peak ~8-9pm
DIURNAL = [0.45, 0.35, 0.28, 0.25, 0.25, 0.30,
           0.45, 0.65, 0.80, 0.90, 0.95, 1.00,
           1.00, 0.98, 0.95, 0.95, 1.00, 1.05,
           1.10, 1.15, 1.20, 1.15, 0.95, 0.70]

WEEKEND_WEEKDAYS = {4, 5}          # Python: Mon=0 ... Fri=4, Sat=5
WEEKEND_FACTOR = 0.9
REGION_FACTOR = {"cairo": 1.2, "alexandria": 1.0}

BASE_P_SETUP_SUCCESS = 0.995       # share of bearer setups that succeed
BASE_P_DROP = 0.006                # share of releases that are abnormal (drops)

VENDORS = ["vendor_a", "vendor_b"]  # fictional
BANDWIDTHS_MHZ = [10, 15, 20]
PRB_BY_BW = {10: 50, 15: 75, 20: 100}

I1_DAYS = 5                        # length of the gradual degradation

# ------------------------------------------------------------------
# Fault config constants (Phase 2b, only used when --faults is enabled)
# ------------------------------------------------------------------
FAULT_D1_INTRA_FILE_DUP_RATE = 0.005   # fraction of non-incident rows duplicated inside a file
FAULT_D1_CORRECTION_FILES    = 5       # number of files that get a later _fix.csv resend
FAULT_D1_CORRECTION_ROWS     = 10      # rows per correction file with updated values

FAULT_D2_LATE_FILES          = 8       # hourly files diverted to landing_late/

FAULT_D3_NULL_COUNTER_RATE   = 0.003   # fraction of non-incident rows with a null counter
FAULT_D3_NULL_KEY_COUNT      = 3       # rows across the run with blank cell_key
FAULT_D3_NULL_TS_COUNT       = 2       # rows across the run with blank ts_hour

FAULT_D4_IMPOSSIBLE_RATE     = 0.002   # fraction of non-incident rows with impossible values

FAULT_D5_MISSING_FILES       = 4       # hourly files never written
FAULT_D5_TRUNCATED_FILES     = 1       # hourly files truncated mid-row

FAULT_D6_EXTRA_COL_START_DAY = 60      # day index (0-based) from which extra column appears
FAULT_D6_EXTRA_COL_NAME      = "nr_carrier_active"

_COUNTER_VALUE_COLS = [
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


def load_cells(path):
    df = pd.read_csv(path)
    if "cell_key" not in df.columns:
        df["cell_key"] = df[["mcc", "net", "area", "cell"]].astype(str).agg("-".join, axis=1)
    if "region" not in df.columns:
        raise ValueError("monitored cells file needs a 'region' column")
    assert df["cell_key"].is_unique, "cell_key must be unique"
    return df[["cell_key", "region"]].reset_index(drop=True)


def release_late_files(out: Path) -> list[Path]:
    """Move all files from <out>/landing_late/ into <out>/landing/."""
    late_root = out / "landing_late"
    landing_root = out / "landing"
    if not late_root.exists():
        print(f"No landing_late directory found at {late_root}")
        return []

    moved: list[Path] = []
    for src in sorted(late_root.rglob("*.csv")):
        rel = src.relative_to(late_root)
        dst = landing_root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(src), str(dst))
        moved.append(dst)
        print(f"released {rel} -> {dst}")

    # Clean up empty directories under landing_late
    for d in sorted(late_root.rglob("*"), reverse=True):
        if d.is_dir():
            try:
                d.rmdir()
            except OSError:
                pass
    try:
        late_root.rmdir()
    except OSError:
        pass

    print(f"released {len(moved)} late file(s) into {landing_root}")
    return moved


def _plan_fault_schedule(
    fault_rng: np.random.Generator,
    days: int,
    i2_day: int,
) -> dict:
    """
    Pre-select which (d, h) files receive file-level faults (D1 correction,
    D2 late, D5 missing/truncated) and exact slots for rare D3 key/ts nulls.
    Uses ONLY fault_rng so the main rng is never touched.
    """
    # Build candidate (d, h) pairs before D6 start day (if days > 60) so
    # D1/D2/D5 faults are not masked by D6 extra-column rejection.
    max_pre_d6 = min(days, FAULT_D6_EXTRA_COL_START_DAY)
    pre_d6_slots = [
        (d, h)
        for d in range(max_pre_d6)
        for h in range(24)
        if not (d == i2_day and 10 <= h <= 15)
    ]
    all_slots = [
        (d, h)
        for d in range(days)
        for h in range(24)
        if not (d == i2_day and 10 <= h <= 15)
    ]

    pool = pre_d6_slots if len(pre_d6_slots) >= 25 else all_slots
    n_needed = min(
        len(pool),
        FAULT_D5_MISSING_FILES
        + FAULT_D5_TRUNCATED_FILES
        + FAULT_D2_LATE_FILES
        + FAULT_D1_CORRECTION_FILES,
    )
    chosen_idx = fault_rng.choice(len(pool), size=n_needed, replace=False)
    chosen = [pool[i] for i in chosen_idx]

    idx = 0
    missing_slots = set(chosen[idx : idx + FAULT_D5_MISSING_FILES])
    idx += FAULT_D5_MISSING_FILES

    truncated_slots = set(chosen[idx : idx + FAULT_D5_TRUNCATED_FILES])
    idx += FAULT_D5_TRUNCATED_FILES

    late_slots = set(chosen[idx : idx + FAULT_D2_LATE_FILES])
    idx += FAULT_D2_LATE_FILES

    correction_slots = set(chosen[idx : idx + FAULT_D1_CORRECTION_FILES])

    # Pick exact (d, h) slots for rare D3 null cell_key and null ts_hour
    active_slots = [s for s in pool if s not in missing_slots and s not in truncated_slots]
    null_key_slots = [
        active_slots[i]
        for i in fault_rng.choice(len(active_slots), size=min(FAULT_D3_NULL_KEY_COUNT, len(active_slots)), replace=False)
    ]
    remaining_for_ts = [s for s in active_slots if s not in set(null_key_slots)]
    null_ts_slots = [
        remaining_for_ts[i]
        for i in fault_rng.choice(len(remaining_for_ts), size=min(FAULT_D3_NULL_TS_COUNT, len(remaining_for_ts)), replace=False)
    ]

    return {
        "missing_slots": missing_slots,
        "truncated_slots": truncated_slots,
        "late_slots": late_slots,
        "correction_slots": correction_slots,
        "null_key_slots": set(null_key_slots),
        "null_ts_slots": set(null_ts_slots),
    }


def _apply_row_faults(
    df: pd.DataFrame,
    file_name: str,
    d: int,
    h: int,
    incident_keys: set[str],
    fault_rng: np.random.Generator,
    schedule: dict,
    fault_rows: list[dict],
    counters_seq: dict[str, int],
) -> pd.DataFrame:
    """
    Apply D3 (nulls), D4 (impossible values), and D1 (intra-file duplicates)
    to `df` using `fault_rng`. Never modifies incident_keys.
    """
    df = df.reset_index(drop=True).astype(object)
    eligible_mask = ~df["cell_key"].isin(incident_keys)
    eligible_indices = df.index[eligible_mask].tolist()
    mutated_indices: set[int] = set()

    def _next_id(prefix: str) -> str:
        counters_seq[prefix] = counters_seq.get(prefix, 0) + 1
        return f"{prefix}-{counters_seq[prefix]:03d}"

    # ---- D3: rare null cell_key ----
    if (d, h) in schedule["null_key_slots"] and eligible_indices:
        avail = [i for i in eligible_indices if i not in mutated_indices]
        if avail:
            idx = int(fault_rng.choice(avail))
            orig_key = str(df.at[idx, "cell_key"])
            df.at[idx, "cell_key"] = ""
            mutated_indices.add(idx)
            fault_rows.append({
                "fault_id": _next_id("D3"),
                "type": "null_cell_key",
                "file": file_name,
                "cell_key": orig_key,
                "row_number": idx + 2,
                "note": "cell_key blanked",
            })

    # ---- D3: rare null ts_hour ----
    if (d, h) in schedule["null_ts_slots"] and eligible_indices:
        avail = [i for i in eligible_indices if i not in mutated_indices]
        if avail:
            idx = int(fault_rng.choice(avail))
            df.at[idx, "ts_hour"] = ""
            mutated_indices.add(idx)
            fault_rows.append({
                "fault_id": _next_id("D3"),
                "type": "null_ts_hour",
                "file": file_name,
                "cell_key": str(df.at[idx, "cell_key"]),
                "row_number": idx + 2,
                "note": "ts_hour blanked",
            })

    # ---- D3: null counter columns ----
    for idx in eligible_indices:
        if idx in mutated_indices:
            continue
        if fault_rng.random() < FAULT_D3_NULL_COUNTER_RATE:
            col = str(fault_rng.choice(_COUNTER_VALUE_COLS))
            df.at[idx, col] = ""
            mutated_indices.add(idx)
            fault_rows.append({
                "fault_id": _next_id("D3"),
                "type": "null_counter",
                "file": file_name,
                "cell_key": str(df.at[idx, "cell_key"]),
                "row_number": idx + 2,
                "note": f"column {col} set to null",
            })

    # ---- D4: impossible values ----
    for idx in eligible_indices:
        if idx in mutated_indices:
            continue
        if fault_rng.random() < FAULT_D4_IMPOSSIBLE_RATE:
            kind = str(fault_rng.choice(["abnormal_gt_total", "success_gt_attempts", "negative"]))
            if kind == "abnormal_gt_total":
                total = int(df.at[idx, "erab_releases_total"])
                new_abn = total + 10
                df.at[idx, "erab_abnormal_releases"] = new_abn
                note = f"erab_abnormal_releases({new_abn}) > erab_releases_total({total})"
            elif kind == "success_gt_attempts":
                attempts = int(df.at[idx, "erab_setup_attempts"])
                new_succ = attempts + 10
                df.at[idx, "erab_setup_success"] = new_succ
                note = f"erab_setup_success({new_succ}) > erab_setup_attempts({attempts})"
            else:
                col = str(fault_rng.choice(_COUNTER_VALUE_COLS))
                df.at[idx, col] = -5
                note = f"negative value: {col}=-5"

            mutated_indices.add(idx)
            fault_rows.append({
                "fault_id": _next_id("D4"),
                "type": "impossible_value",
                "file": file_name,
                "cell_key": str(df.at[idx, "cell_key"]),
                "row_number": idx + 2,
                "note": note,
            })

    # ---- D1: intra-file exact duplicates ----
    dup_rows = []
    clean_eligible = [i for i in eligible_indices if i not in mutated_indices]
    for idx in clean_eligible:
        if fault_rng.random() < FAULT_D1_INTRA_FILE_DUP_RATE:
            dup_rows.append((idx, df.iloc[idx].to_dict()))

    if dup_rows:
        base_len = len(df)
        extra_df = pd.DataFrame([r for _, r in dup_rows])
        df = pd.concat([df, extra_df], ignore_index=True)
        for offset, (orig_idx, row_dict) in enumerate(dup_rows):
            fault_rows.append({
                "fault_id": _next_id("D1"),
                "type": "intra_file_dup",
                "file": file_name,
                "cell_key": str(row_dict["cell_key"]),
                "row_number": base_len + offset + 2,
                "note": f"exact duplicate of row {orig_idx + 2}",
            })

    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cells", default="data/monitored_cells.csv")
    ap.add_argument("--out", default="data")
    ap.add_argument("--start", default="2026-08-01")
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--faults", action="store_true",
                    help="Inject data faults (D1-D6) and write faults_truth.csv")
    ap.add_argument("--release-late", action="store_true",
                    help="Move D2 late files from landing_late/ into landing/")
    a = ap.parse_args()

    out = Path(a.out)
    if a.release_late:
        release_late_files(out)
        return

    rng = np.random.default_rng(a.seed)
    cells = load_cells(a.cells)
    n = len(cells)
    start = datetime.strptime(a.start, "%Y-%m-%d")
    days = a.days

    # ---- fixed properties of each cell (same for the whole run) ----
    base_load = rng.lognormal(np.log(300), 0.6, n)          # typical hourly attempts
    region_factor = cells["region"].map(REGION_FACTOR).fillna(1.0).to_numpy()
    p_drop_cell = BASE_P_DROP * rng.lognormal(0, 0.3, n)
    vendor = rng.choice(VENDORS, n)
    bw = rng.choice(BANDWIDTHS_MHZ, n)
    prb_avail = np.array([PRB_BY_BW[b] for b in bw])

    # ---- planted incidents: pick 4 different cells ----
    i1, i2, i3, i4 = rng.choice(n, 4, replace=False)
    i1_start = int(days * 0.45)     # gradual degradation starts here
    i2_day = int(days * 0.65)       # silent cell, hours 10..15
    i4_day = int(days * 0.60)       # software change, worse afterwards

    truth = [
        ("I1", cells.cell_key[i1], start + timedelta(days=i1_start),
         start + timedelta(days=i1_start + I1_DAYS), "gradual_degradation",
         "drop rate ramps up ~8x over 5 days, then recovers"),
        ("I2", cells.cell_key[i2], start + timedelta(days=i2_day, hours=10),
         start + timedelta(days=i2_day, hours=15), "silent_cell",
         "no rows at all for hours 10-15 (inclusive)"),
        ("I3", cells.cell_key[i3], start, start + timedelta(days=days),
         "capacity_growth", "load grows linearly to ~1.8x by the end"),
        ("I4", cells.cell_key[i4], start + timedelta(days=i4_day),
         start + timedelta(days=days), "config_change_degradation",
         "software_version 1.0 -> 1.1, drop rate x3 afterwards"),
    ]

    # ---- fault setup (completely separate RNG; never touches main `rng`) ----
    fault_rng = np.random.default_rng(a.seed + 1) if a.faults else None
    schedule = _plan_fault_schedule(fault_rng, days, i2_day) if a.faults else None
    incident_keys = {
        str(cells.cell_key[i1]),
        str(cells.cell_key[i2]),
        str(cells.cell_key[i3]),
        str(cells.cell_key[i4]),
    }
    fault_rows: list[dict] = []
    counters_seq: dict[str, int] = {}
    d6_recorded = False

    def _next_fault_id(prefix: str) -> str:
        counters_seq[prefix] = counters_seq.get(prefix, 0) + 1
        return f"{prefix}-{counters_seq[prefix]:03d}"

    inv_dir = out / "landing" / "inventory"
    cnt_dir = out / "landing" / "counters"
    late_cnt_dir = out / "landing_late" / "counters"
    inv_dir.mkdir(parents=True, exist_ok=True)

    for d in range(days):
        date = start + timedelta(days=d)
        weekend = date.weekday() in WEEKEND_WEEKDAYS

        # ---- daily inventory snapshot (needed later for SCD2) ----
        sw = np.array(["1.0"] * n, dtype=object)
        if d >= i4_day:
            sw[i4] = "1.1"
        inv = pd.DataFrame({
            "cell_key": cells.cell_key, "region": cells.region,
            "vendor": vendor, "software_version": sw, "bandwidth_mhz": bw,
        })
        inv.to_csv(inv_dir / f"cell_inventory_{date:%Y-%m-%d}.csv", index=False)

        day_dir = cnt_dir / f"dt={date:%Y-%m-%d}"
        day_dir.mkdir(parents=True, exist_ok=True)

        for h in range(24):
            ts = date + timedelta(hours=h)

            # expected load = cell size x region x time-of-day x weekend x noise
            load = (base_load * region_factor * DIURNAL[h]
                    * (WEEKEND_FACTOR if weekend else 1.0)
                    * rng.lognormal(0, 0.1, n))
            load[i3] *= 1 + 0.8 * d / max(days - 1, 1)          # I3

            attempts = rng.poisson(load)
            success = rng.binomial(attempts, BASE_P_SETUP_SUCCESS)
            releases = rng.binomial(success, 0.97)

            p_drop = p_drop_cell.copy()
            if i1_start <= d < i1_start + I1_DAYS:               # I1
                progress = ((d - i1_start) * 24 + h + 1) / (I1_DAYS * 24)
                p_drop[i1] *= 1 + 7 * progress
            if d >= i4_day:                                      # I4
                p_drop[i4] *= 3
            abnormal = rng.binomial(releases, np.clip(p_drop, 0, 1))

            dl = success * rng.lognormal(np.log(10), 0.3, n)     # MB
            ul = dl * rng.uniform(0.08, 0.15, n)
            util = np.clip(load / (base_load * 2.0), 0, 1)
            prb_used = np.minimum(
                prb_avail,
                np.round(prb_avail * util * rng.lognormal(0, 0.05, n)),
            ).astype(int)
            users = np.round(load * 0.04 * rng.lognormal(0, 0.1, n), 1)

            df = pd.DataFrame({
                "cell_key": cells.cell_key,
                "ts_hour": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "erab_setup_attempts": attempts,
                "erab_setup_success": success,
                "erab_releases_total": releases,
                "erab_abnormal_releases": abnormal,
                "dl_volume_mb": np.round(dl, 2),
                "ul_volume_mb": np.round(ul, 2),
                "prb_dl_used": prb_used,
                "prb_dl_available": prb_avail,
                "active_users_avg": users,
            })

            if d == i2_day and 10 <= h <= 15:                    # I2: silent
                df = df.drop(index=i2)

            file_name = f"counters_{ts:%Y%m%d_%H}.csv"

            if not a.faults:
                df.to_csv(day_dir / file_name, index=False)
                continue

            # ---- D5: missing file (never written) ----
            if (d, h) in schedule["missing_slots"]:
                fault_rows.append({
                    "fault_id": _next_fault_id("D5"),
                    "type": "missing_file",
                    "file": file_name,
                    "cell_key": "",
                    "row_number": "",
                    "note": "never written",
                })
                continue

            # ---- D5: truncated file (cut mid-row after 200 data rows) ----
            if (d, h) in schedule["truncated_slots"]:
                trunc_path = day_dir / file_name
                csv_lines = df.to_csv(index=False).splitlines(keepends=True)
                keep_rows = min(200, len(df))
                # Header + 200 complete rows + partial 201st row (cell_key only)
                partial_cell = str(df.iloc[keep_rows]["cell_key"]) if len(df) > keep_rows else "TRUNC"
                content = "".join(csv_lines[: 1 + keep_rows]) + f"{partial_cell},"
                trunc_path.write_text(content, encoding="utf-8")
                fault_rows.append({
                    "fault_id": _next_fault_id("D5"),
                    "type": "truncated_file",
                    "file": file_name,
                    "cell_key": "",
                    "row_number": keep_rows + 2,
                    "note": f"truncated mid-row after {keep_rows} data rows",
                })
                continue

            # ---- D1/D3/D4 row-level faults ----
            df_faulted = _apply_row_faults(
                df, file_name, d, h, incident_keys, fault_rng, schedule, fault_rows, counters_seq
            )

            # ---- D1: correction file (sent to a later date folder) ----
            if (d, h) in schedule["correction_slots"]:
                eligible_corr = df[~df["cell_key"].isin(incident_keys)]
                corr_sample = eligible_corr.sample(
                    n=min(FAULT_D1_CORRECTION_ROWS, len(eligible_corr)),
                    random_state=int(fault_rng.integers(0, 2**31 - 1)),
                ).copy()
                # Slightly adjust dl_volume_mb (valid correction, >= 0)
                corr_sample["dl_volume_mb"] = np.round(
                    corr_sample["dl_volume_mb"].astype(float) * 1.05, 2
                )
                corr_date = start + timedelta(days=min(d + 2, days - 1))
                corr_dir = cnt_dir / f"dt={corr_date:%Y-%m-%d}"
                corr_dir.mkdir(parents=True, exist_ok=True)
                corr_name = f"counters_{ts:%Y%m%d_%H}_fix.csv"
                corr_sample.to_csv(corr_dir / corr_name, index=False)
                for row_pos, (_, r) in enumerate(corr_sample.iterrows(), start=2):
                    fault_rows.append({
                        "fault_id": _next_fault_id("D1"),
                        "type": "correction_file",
                        "file": corr_name,
                        "cell_key": str(r["cell_key"]),
                        "row_number": row_pos,
                        "note": f"corrects (cell_key, ts_hour) from {file_name}",
                    })

            # ---- D6: extra column from day FAULT_D6_EXTRA_COL_START_DAY onward ----
            if d >= FAULT_D6_EXTRA_COL_START_DAY:
                df_faulted[FAULT_D6_EXTRA_COL_NAME] = fault_rng.integers(0, 2, size=len(df_faulted))
                if not d6_recorded:
                    fault_rows.append({
                        "fault_id": _next_fault_id("D6"),
                        "type": "extra_column",
                        "file": file_name,
                        "cell_key": "",
                        "row_number": "",
                        "note": f"column {FAULT_D6_EXTRA_COL_NAME} appears from day {FAULT_D6_EXTRA_COL_START_DAY} onward",
                    })
                    d6_recorded = True

            # ---- D2: late file vs normal landing ----
            if (d, h) in schedule["late_slots"]:
                target_dir = late_cnt_dir / f"dt={date:%Y-%m-%d}"
                target_dir.mkdir(parents=True, exist_ok=True)
                df_faulted.to_csv(target_dir / file_name, index=False)
                fault_rows.append({
                    "fault_id": _next_fault_id("D2"),
                    "type": "late_file",
                    "file": file_name,
                    "cell_key": "",
                    "row_number": "",
                    "note": "diverted to landing_late; released by --release-late",
                })
            else:
                df_faulted.to_csv(day_dir / file_name, index=False)

    pd.DataFrame(truth, columns=["incident_id", "cell_key", "start_ts", "end_ts",
                                 "type", "description"]).to_csv(
        out / "ground_truth.csv", index=False)

    if a.faults:
        pd.DataFrame(
            fault_rows,
            columns=["fault_id", "type", "file", "cell_key", "row_number", "note"],
        ).to_csv(out / "faults_truth.csv", index=False)
        print(f"cells={n} days={days} faults={len(fault_rows)} -> {out}")
    else:
        print(f"cells={n} days={days} files={days * 24} -> {out}")


if __name__ == "__main__":
    main()
