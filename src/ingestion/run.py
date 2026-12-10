"""
CLI entry point.

Usage inside the tools container:
    docker compose run --rm tools python -m ingestion.run --kind counters
    docker compose run --rm tools python -m ingestion.run --kind inventory --limit 10

The process exits with code 1 if any file ended with status='failed'.
"""
from __future__ import annotations

import argparse
import logging
import sys

from ingestion.config import load_config
from ingestion.db import ensure_tables, make_engine
from ingestion.load import ingest_directory


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )

    ap = argparse.ArgumentParser(description="Ingest landing files into bronze.")
    ap.add_argument(
        "--kind",
        choices=["counters", "inventory", "opencellid"],
        required=True,
        help="Which file type to ingest.",
    )
    ap.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Process at most N files (useful for a quick smoke-test).",
    )
    ap.add_argument(
        "--bronze-schema",
        default=None,
        help="Target bronze schema (default: BRONZE_SCHEMA env or 'bronze').",
    )
    ap.add_argument(
        "--ops-schema",
        default=None,
        help="Target ops schema (default: OPS_SCHEMA env or 'ops').",
    )
    ap.add_argument(
        "--day",
        default=None,
        help="Limit ingestion to files of this event day (YYYY-MM-DD).",
    )
    args = ap.parse_args()

    cfg = load_config()
    bronze_schema = args.bronze_schema or cfg.bronze_schema
    ops_schema = args.ops_schema or cfg.ops_schema

    engine = make_engine(cfg)
    ensure_tables(
        engine,
        schemas={"bronze": bronze_schema, "ops": ops_schema},
    )

    results = ingest_directory(
        engine,
        cfg.data_dir,
        args.kind,
        args.limit,
        bronze_schema=bronze_schema,
        ops_schema=ops_schema,
        optional_columns=cfg.optional_counter_columns if args.kind == "counters" else None,
        day=args.day,
    )

    # ---- summary ----
    total_files    = len(results)
    total_read     = sum(r["rows_read"]     for r in results)
    total_loaded   = sum(r["rows_loaded"]   for r in results)
    total_rejected = sum(r["rows_rejected"] for r in results)
    total_skipped  = sum(1 for r in results if r["status"] == "skipped")
    total_failed   = sum(1 for r in results if r["status"] == "failed")

    sep = "-" * 40
    print(f"\n{sep}")
    print(f"{'Files discovered':<25} {total_files:>10,}")
    print(f"{'Files skipped':<25} {total_skipped:>10,}")
    print(f"{'Files failed':<25} {total_failed:>10,}")
    print(f"{'Rows read':<25} {total_read:>10,}")
    print(f"{'Rows loaded (bronze)':<25} {total_loaded:>10,}")
    print(f"{'Rows rejected (ops)':<25} {total_rejected:>10,}")
    print(sep)

    if total_failed > 0:
        failed_results = [r for r in results if r["status"] == "failed"]
        by_reason: dict[str, list[str]] = {}
        for r in failed_results:
            err = r.get("error") or "unknown error"
            # Normalize per-file prefix "<file_name>: <reason>" -> "<reason>"
            reason = err.split(": ", 1)[1] if err.startswith(f"{r['file_name']}: ") else err
            by_reason.setdefault(reason, []).append(r["file_name"])

        print(f"\nFailed files summary ({total_failed} total):", file=sys.stderr)
        for reason, files in by_reason.items():
            sample = ", ".join(files[:5])
            more = f" (+{len(files) - 5} more)" if len(files) > 5 else ""
            print(f"  [{len(files)} file(s)] {reason}: {sample}{more}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
