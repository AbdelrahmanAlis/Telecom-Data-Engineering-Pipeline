"""
Build a scratch landing folder for Airflow missing-file drills without touching
data/ or data_faulty/.

Usage:
    python scripts/prepare_drill.py --day 2026-08-01 --case normal --out data_drill
    python scripts/prepare_drill.py --day 2026-08-01 --case missing_inventory --out data_drill
    python scripts/prepare_drill.py --day 2026-08-01 --case missing_all_counters --out data_drill
    python scripts/prepare_drill.py --day 2026-08-01 --case missing_some_counters --out data_drill
    python scripts/prepare_drill.py --day 2026-08-01 --case missing_both --out data_drill
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime
from pathlib import Path
import shutil

CASES = (
    "normal",
    "missing_inventory",
    "missing_all_counters",
    "missing_some_counters",
    "missing_both",
)

_INV_COLS = ["cell_key", "region", "vendor", "software_version", "bandwidth_mhz"]
_CNT_COLS = [
    "cell_key", "ts_hour", "erab_setup_attempts", "erab_setup_success",
    "erab_releases_total", "erab_abnormal_releases", "dl_volume_mb",
    "ul_volume_mb", "prb_dl_used", "prb_dl_available", "active_users_avg",
]


def _write_csv(path: Path, cols: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


def prepare_drill(day: str, case: str, out: Path, reset: bool = True) -> None:
    if case not in CASES:
        raise ValueError(f"Unknown case {case!r}; choose from {CASES}")

    if reset and out.exists():
        # Clear contents inside `out` without deleting `out` itself, so Docker
        # bind mounts to `./data_drill` never become stale on Windows.
        for child in out.iterdir():
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()

    dt = datetime.strptime(day, "%Y-%m-%d")
    ymd = dt.strftime("%Y%m%d")

    include_inv = case not in ("missing_inventory", "missing_both")
    if case in ("missing_all_counters", "missing_both"):
        missing_hours = set(range(24))
    elif case == "missing_some_counters":
        missing_hours = {3, 17}
    else:
        missing_hours = set()

    if include_inv:
        _write_csv(
            out / "landing" / "inventory" / f"cell_inventory_{day}.csv",
            _INV_COLS,
            [{
                "cell_key": "602-2-100-1001",
                "region": "cairo",
                "vendor": "vendor_a",
                "software_version": "1.0",
                "bandwidth_mhz": 20,
            }],
        )
    else:
        (out / "landing" / "inventory").mkdir(parents=True, exist_ok=True)

    cnt_dir = out / "landing" / "counters" / f"dt={day}"
    cnt_dir.mkdir(parents=True, exist_ok=True)
    for hh in range(24):
        if hh in missing_hours:
            continue
        _write_csv(
            cnt_dir / f"counters_{ymd}_{hh:02d}.csv",
            _CNT_COLS,
            [{
                "cell_key": "602-2-100-1001",
                "ts_hour": f"{day} {hh:02d}:00:00",
                "erab_setup_attempts": 100,
                "erab_setup_success": 99,
                "erab_releases_total": 98,
                "erab_abnormal_releases": 1,
                "dl_volume_mb": 500.0,
                "ul_volume_mb": 50.0,
                "prb_dl_used": 30,
                "prb_dl_available": 100,
                "active_users_avg": 10.0,
            }],
        )

    print(f"Prepared drill case={case!r} day={day} -> {out}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", required=True, help="Event day (YYYY-MM-DD)")
    ap.add_argument("--case", choices=CASES, required=True)
    ap.add_argument("--out", default="data_drill")
    ap.add_argument("--no-reset", action="store_true")
    args = ap.parse_args()
    prepare_drill(args.day, args.case, Path(args.out), reset=not args.no_reset)


if __name__ == "__main__":
    main()
