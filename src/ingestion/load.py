"""
Loads one landing file at a time into bronze + ops.

Design decision: EVERYTHING that touches one file happens in a single DB
transaction (BEGIN … COMMIT).  If anything fails mid-flight, the ROLLBACK
undoes the bronze rows AND the rejected_rows inserts together.  The only
thing that must survive a failure is the audit row (status='failed'), so it
is written in a *separate* connection that is committed independently before
the rollback of the main transaction.

Idempotency guard: before opening any transaction, we check ops.file_audit
for a 'success' row.  If it exists we return immediately with status='skipped'
— no DB writes at all.  This makes it safe to re-run the ingestion process at
any time without duplicating data.
"""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from ingestion.check_files import extract_event_day
from ingestion.validate import (
    COUNTER_COLUMNS,
    INVENTORY_COLUMNS,
    OPENCELLID_COLUMNS,
    OPTIONAL_COUNTER_COLUMNS,
    FileValidationError,
    check_columns,
    check_not_empty,
    group_violations,
    validate_counters,
    validate_inventory,
    validate_opencellid,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def sha256_file(path: Path) -> str:
    """Return the SHA-256 hex digest of a file, reading it in chunks."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65_536), b""):
            h.update(chunk)
    return h.hexdigest()


def already_loaded(conn, file_name: str, ops_schema: str) -> bool:
    """Return True if this file already has a 'success' audit row."""
    result = conn.execute(
        text(
            f"SELECT 1 FROM {ops_schema}.file_audit "
            "WHERE file_name = :fn AND status = 'success' LIMIT 1"
        ),
        {"fn": file_name},
    )
    return result.fetchone() is not None


def _write_audit_failed(
    engine: Engine,
    file_name: str,
    checksum: str,
    started_at: datetime,
    error: str,
    ops_schema: str,
    kind: str | None = None,
    event_day: str | None = None,
) -> None:
    """
    Write (or update) a 'failed' audit row in its own independent connection.

    By using a separate connection with its own commit, this record persists
    even if the caller's main transaction is rolled back.  That is intentional:
    the operator needs to be able to find which file failed and why.
    """
    run_day = started_at.date()
    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                INSERT INTO {ops_schema}.file_audit
                    (file_name, kind, event_day, run_day, checksum, status,
                     rows_read, rows_loaded, rows_rejected,
                     started_at, finished_at, error)
                VALUES
                    (:fn, :kind, :event_day, :run_day, :cs, 'failed',
                     NULL, NULL, NULL, :start, :finish, :err)
                ON CONFLICT (file_name, run_day) DO UPDATE
                    SET kind        = COALESCE(EXCLUDED.kind, {ops_schema}.file_audit.kind),
                        event_day   = COALESCE(EXCLUDED.event_day, {ops_schema}.file_audit.event_day),
                        status      = 'failed',
                        checksum    = EXCLUDED.checksum,
                        finished_at = EXCLUDED.finished_at,
                        error       = EXCLUDED.error
                """
            ),
            {
                "fn": file_name,
                "kind": kind,
                "event_day": event_day,
                "run_day": run_day,
                "cs": checksum,
                "start": started_at,
                "finish": datetime.now(tz=timezone.utc),
                "err": error,
            },
        )


# ---------------------------------------------------------------------------
# Bronze inserts (typed coercions — we store proper types, not raw strings)
# ---------------------------------------------------------------------------

def _insert_counters(
    conn, df: pd.DataFrame, file_name: str, schema: str
) -> None:
    extra_col_names = [c for c in df.columns if c not in COUNTER_COLUMNS]
    records = []
    for r in df.to_dict("records"):
        if extra_col_names:
            extra_payload = json.dumps({
                c: (None if pd.isna(r.get(c)) else r.get(c))
                for c in extra_col_names
            })
        else:
            extra_payload = None
        records.append({
            "cell_key":               r["cell_key"],
            "ts_hour":                r["ts_hour"],
            "erab_setup_attempts":    _int_or_none(r.get("erab_setup_attempts")),
            "erab_setup_success":     _int_or_none(r.get("erab_setup_success")),
            "erab_releases_total":    _int_or_none(r.get("erab_releases_total")),
            "erab_abnormal_releases": _int_or_none(r.get("erab_abnormal_releases")),
            "dl_volume_mb":           _float_or_none(r.get("dl_volume_mb")),
            "ul_volume_mb":           _float_or_none(r.get("ul_volume_mb")),
            "prb_dl_used":            _int_or_none(r.get("prb_dl_used")),
            "prb_dl_available":       _int_or_none(r.get("prb_dl_available")),
            "active_users_avg":       _float_or_none(r.get("active_users_avg")),
            "source_file":            file_name,
            "extra_cols":             extra_payload,
        })
    conn.execute(
        text(
            f"""
            INSERT INTO {schema}.counters_raw (
                cell_key, ts_hour,
                erab_setup_attempts, erab_setup_success,
                erab_releases_total, erab_abnormal_releases,
                dl_volume_mb, ul_volume_mb,
                prb_dl_used, prb_dl_available,
                active_users_avg, source_file, extra_cols
            ) VALUES (
                :cell_key, :ts_hour,
                :erab_setup_attempts, :erab_setup_success,
                :erab_releases_total, :erab_abnormal_releases,
                :dl_volume_mb, :ul_volume_mb,
                :prb_dl_used, :prb_dl_available,
                :active_users_avg, :source_file, CAST(:extra_cols AS jsonb)
            )
            """
        ),
        records,
    )


def _insert_inventory(
    conn, df: pd.DataFrame, file_name: str, schema: str
) -> None:
    records = [
        {
            "cell_key":         r["cell_key"],
            "region":           r.get("region"),
            "vendor":           r.get("vendor"),
            "software_version": r.get("software_version"),
            "bandwidth_mhz":    _float_or_none(r.get("bandwidth_mhz")),
            "source_file":      file_name,
        }
        for r in df.to_dict("records")
    ]
    conn.execute(
        text(
            f"""
            INSERT INTO {schema}.cell_inventory_raw (
                cell_key, region, vendor, software_version,
                bandwidth_mhz, source_file
            ) VALUES (
                :cell_key, :region, :vendor, :software_version,
                :bandwidth_mhz, :source_file
            )
            """
        ),
        records,
    )


def _insert_opencellid(
    conn, df: pd.DataFrame, file_name: str, schema: str
) -> None:
    records = [
        {
            "radio":         r.get("radio"),
            "mcc":           r.get("mcc"),
            "net":           r.get("net"),
            "area":          r.get("area"),
            "cell":          r.get("cell"),
            "unit":          r.get("unit"),
            "lon":           r.get("lon"),
            "lat":           r.get("lat"),
            "range":         r.get("range"),
            "samples":       r.get("samples"),
            "changeable":    r.get("changeable"),
            "created":       r.get("created"),
            "updated":       r.get("updated"),
            "averagesignal": r.get("averageSignal"),
            "source_file":   file_name,
        }
        for r in df.to_dict("records")
    ]
    conn.execute(
        text(
            f"""
            INSERT INTO {schema}.opencellid_raw (
                radio, mcc, net, area, cell, unit, lon, lat,
                range, samples, changeable, created, updated,
                averagesignal, source_file
            ) VALUES (
                :radio, :mcc, :net, :area, :cell, :unit, :lon, :lat,
                :range, :samples, :changeable, :created, :updated,
                :averagesignal, :source_file
            )
            """
        ),
        records,
    )


_KIND_SPEC = {
    "counters": {
        "columns":  COUNTER_COLUMNS,
        "validate": validate_counters,
        "insert":   _insert_counters,
        "glob":     "landing/counters/dt=*/counters_*.csv",
    },
    "inventory": {
        "columns":  INVENTORY_COLUMNS,
        "validate": validate_inventory,
        "insert":   _insert_inventory,
        "glob":     "landing/inventory/cell_inventory_*.csv",
    },
    "opencellid": {
        "columns":  OPENCELLID_COLUMNS,
        "validate": validate_opencellid,
        "insert":   _insert_opencellid,
        "glob":     "602.csv",
    },
}


# ---------------------------------------------------------------------------
# Core loader
# ---------------------------------------------------------------------------

def ingest_file(
    engine: Engine,
    path: Path,
    kind: str,
    bronze_schema: str = "bronze",
    ops_schema: str = "ops",
    optional_columns: list[str] | tuple[str, ...] | None = None,
) -> dict:
    """
    Load one landing file (counters or inventory) into bronze + ops.

    Returns a summary dict:
        file_name, rows_read, rows_loaded, rows_rejected, status, error
    """
    file_name = path.name
    started_at = datetime.now(tz=timezone.utc)
    run_day = started_at.date()
    event_day = extract_event_day(path, kind)

    # 1 — checksum (outside any transaction; pure I/O)
    try:
        checksum = sha256_file(path)
    except OSError as exc:
        _write_audit_failed(
            engine, file_name, "", started_at, str(exc), ops_schema, kind=kind, event_day=event_day
        )
        return _result(file_name, 0, 0, 0, "failed", error=str(exc))

    # 2 — idempotency check
    with engine.connect() as conn:
        if already_loaded(conn, file_name, ops_schema):
            logger.info("skip %s (already success)", file_name)
            return _result(file_name, 0, 0, 0, "skipped")

    # 3 — read CSV (read everything as str; type coercion happens at insert)
    try:
        df = pd.read_csv(path, dtype=str)
    except Exception as exc:
        _write_audit_failed(
            engine, file_name, checksum, started_at, str(exc), ops_schema, kind=kind, event_day=event_day
        )
        return _result(file_name, 0, 0, 0, "failed", error=str(exc))

    rows_read = len(df)

    spec = _KIND_SPEC.get(kind)
    if spec is None:
        raise ValueError(
            f"Unknown kind: {kind!r}. Must be one of {list(_KIND_SPEC)}."
        )

    effective_optional = (
        optional_columns
        if optional_columns is not None
        else (OPTIONAL_COUNTER_COLUMNS if kind == "counters" else ())
    )

    # 4 — file-level validation
    try:
        check_columns(df, spec["columns"], file_name, optional=effective_optional)
        check_not_empty(df, file_name)
    except FileValidationError as exc:
        _write_audit_failed(
            engine, file_name, checksum, started_at, str(exc), ops_schema, kind=kind, event_day=event_day
        )
        return _result(file_name, rows_read, 0, rows_read, "failed", error=str(exc))

    # 5 — row-level validation
    violations = spec["validate"](df)
    bad_rows: dict[int, str] = group_violations(violations)
    bad_indices = set(bad_rows)
    good_df = df[~df.index.isin(bad_indices)].copy()
    rows_loaded   = len(good_df)
    rows_rejected = len(bad_indices)

    # 6 — ONE transaction: bronze rows + rejected rows + audit row
    try:
        with engine.begin() as conn:

            # 6a — bronze insert
            if not good_df.empty:
                spec["insert"](conn, good_df, file_name, bronze_schema)

            # 6b — rejected rows insert
            if bad_rows:
                rejected_records = [
                    {
                        "source_file": file_name,
                        "row_number":  int(idx) + 2,  # +1 header, +1 for 1-based
                        "reason":      reason,
                        "raw_row":     json.dumps(
                            {
                                k: (None if pd.isna(v) else v)
                                for k, v in df.loc[idx].to_dict().items()
                            }
                        ),
                    }
                    for idx, reason in bad_rows.items()
                ]
                conn.execute(
                    text(
                        f"""
                        INSERT INTO {ops_schema}.rejected_rows
                            (source_file, row_number, reason, raw_row)
                        VALUES
                            (:source_file, :row_number, :reason, CAST(:raw_row AS jsonb))
                        """
                    ),
                    rejected_records,
                )

            # 6c — audit row (success path — inside the same transaction)
            conn.execute(
                text(
                    f"""
                    INSERT INTO {ops_schema}.file_audit (
                        file_name, kind, event_day, run_day, checksum, status,
                        rows_read, rows_loaded, rows_rejected,
                        started_at, finished_at, error
                    ) VALUES (
                        :fn, :kind, :event_day, :run_day, :cs, 'success',
                        :read, :loaded, :rejected,
                        :start, :finish, NULL
                    )
                    ON CONFLICT (file_name, run_day) DO UPDATE
                        SET kind          = EXCLUDED.kind,
                            event_day     = EXCLUDED.event_day,
                            checksum      = EXCLUDED.checksum,
                            status        = 'success',
                            rows_read     = EXCLUDED.rows_read,
                            rows_loaded   = EXCLUDED.rows_loaded,
                            rows_rejected = EXCLUDED.rows_rejected,
                            started_at    = EXCLUDED.started_at,
                            finished_at   = EXCLUDED.finished_at,
                            error         = NULL
                    """
                ),
                {
                    "fn":        file_name,
                    "kind":      kind,
                    "event_day": event_day,
                    "run_day":   run_day,
                    "cs":        checksum,
                    "read":      rows_read,
                    "loaded":    rows_loaded,
                    "rejected":  rows_rejected,
                    "start":     started_at,
                    "finish":    datetime.now(tz=timezone.utc),
                },
            )

    except Exception as exc:
        logger.error("failed to load %s: %s", file_name, exc)
        _write_audit_failed(
            engine, file_name, checksum, started_at, str(exc), ops_schema, kind=kind, event_day=event_day
        )
        return _result(file_name, rows_read, 0, 0, "failed", error=str(exc))

    logger.info(
        "loaded %s  read=%d  loaded=%d  rejected=%d",
        file_name, rows_read, rows_loaded, rows_rejected,
    )
    return _result(file_name, rows_read, rows_loaded, rows_rejected, "success")


# ---------------------------------------------------------------------------
# Directory scanner
# ---------------------------------------------------------------------------

def ingest_directory(
    engine: Engine,
    root: Path,
    kind: str,
    limit: int | None = None,
    bronze_schema: str = "bronze",
    ops_schema: str = "ops",
    optional_columns: list[str] | tuple[str, ...] | None = None,
    day: str | None = None,
) -> list[dict]:
    """
    Discover all files matching `kind` under `root`, sorted for determinism.
    When `day` (YYYY-MM-DD) is given, limit discovery to that event day.
    Returns a list of result dicts from ingest_file().
    """
    spec = _KIND_SPEC.get(kind)
    if spec is None:
        raise ValueError(
            f"Unknown kind: {kind!r}. Must be one of {list(_KIND_SPEC)}."
        )
    files = sorted(root.glob(spec["glob"]))

    if day is not None:
        files = [p for p in files if extract_event_day(p, kind) == day]

    if limit is not None:
        files = files[:limit]

    return [
        ingest_file(
            engine, path, kind, bronze_schema, ops_schema,
            optional_columns=optional_columns,
        )
        for path in files
    ]


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _result(
    file_name: str,
    rows_read: int,
    rows_loaded: int,
    rows_rejected: int,
    status: str,
    error: str | None = None,
) -> dict:
    return {
        "file_name":     file_name,
        "rows_read":     rows_read,
        "rows_loaded":   rows_loaded,
        "rows_rejected": rows_rejected,
        "status":        status,
        "error":         error,
    }


def _int_or_none(val) -> int | None:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    try:
        return int(float(str(val)))
    except (ValueError, TypeError):
        return None


def _float_or_none(val) -> float | None:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    try:
        return float(str(val))
    except (ValueError, TypeError):
        return None
