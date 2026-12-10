"""
Database engine factory and idempotent table creation.

Design decision: CREATE TABLE IF NOT EXISTS lets the ingestion process call
ensure_tables() on every startup without needing a separate migration step.


The `schemas` parameter in ensure_tables() lets tests swap in test-specific
schema names (bronze_test / ops_test) so the real warehouse data is never
touched during test runs.
"""
from __future__ import annotations

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from ingestion.config import Config


def make_engine(cfg: Config) -> Engine:
    """Return a SQLAlchemy engine for the warehouse."""
    url = (
        f"postgresql+psycopg2://{cfg.user}:{cfg.password}"
        f"@{cfg.host}:{cfg.port}/{cfg.db}"
    )
    return create_engine(url, future=True)


# ---------------------------------------------------------------------------
# DDL — four tables, all CREATE TABLE IF NOT EXISTS
# ---------------------------------------------------------------------------

_DDL = [
    # bronze.counters_raw — raw counters, never modified
    """
    CREATE TABLE IF NOT EXISTS bronze.counters_raw (
        id                      BIGSERIAL   PRIMARY KEY,
        cell_key                TEXT        NOT NULL,
        ts_hour                 TIMESTAMP   NOT NULL,
        erab_setup_attempts     INTEGER,
        erab_setup_success      INTEGER,
        erab_releases_total     INTEGER,
        erab_abnormal_releases  INTEGER,
        dl_volume_mb            NUMERIC,
        ul_volume_mb            NUMERIC,
        prb_dl_used             INTEGER,
        prb_dl_available        INTEGER,
        active_users_avg        NUMERIC,
        source_file             TEXT        NOT NULL,
        ingested_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
        extra_cols              JSONB
    )
    """,
    # Idempotent column + index additions for existing tables
    """
    ALTER TABLE bronze.counters_raw
        ADD COLUMN IF NOT EXISTS extra_cols JSONB
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_counters_raw_ingested_at
        ON bronze.counters_raw (ingested_at)
    """,
    # bronze.cell_inventory_raw — daily inventory snapshots, never modified
    """
    CREATE TABLE IF NOT EXISTS bronze.cell_inventory_raw (
        id               BIGSERIAL   PRIMARY KEY,
        cell_key         TEXT        NOT NULL,
        region           TEXT,
        vendor           TEXT,
        software_version TEXT,
        bandwidth_mhz    NUMERIC,
        source_file      TEXT        NOT NULL,
        ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    # bronze.opencellid_raw — OpenCelliD reference snapshot, raw as-is
    """
    CREATE TABLE IF NOT EXISTS bronze.opencellid_raw (
        id            BIGSERIAL   PRIMARY KEY,
        radio         TEXT,
        mcc           TEXT,
        net           TEXT,
        area          TEXT,
        cell          TEXT,
        unit          TEXT,
        lon           TEXT,
        lat           TEXT,
        range         TEXT,
        samples       TEXT,
        changeable    TEXT,
        created       TEXT,
        updated       TEXT,
        averagesignal TEXT,
        source_file   TEXT        NOT NULL,
        ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    # ops.file_audit — one row per (file_name, run_day), tracks processing & missing status
    """
    CREATE TABLE IF NOT EXISTS ops.file_audit (
        id            SERIAL      PRIMARY KEY,
        file_name     TEXT        NOT NULL,
        kind          TEXT,
        event_day     DATE,
        run_day       DATE,
        checksum      TEXT        NOT NULL,
        status        TEXT        NOT NULL,
        rows_read     INTEGER,
        rows_loaded   INTEGER,
        rows_rejected INTEGER,
        started_at    TIMESTAMPTZ NOT NULL,
        finished_at   TIMESTAMPTZ,
        detected_at   TIMESTAMPTZ,
        error         TEXT,
        UNIQUE (file_name, run_day)
    )
    """,
    # Idempotent upgrade for existing ops.file_audit tables
    """
    ALTER TABLE ops.file_audit
        ADD COLUMN IF NOT EXISTS kind TEXT,
        ADD COLUMN IF NOT EXISTS event_day DATE,
        ADD COLUMN IF NOT EXISTS run_day DATE,
        ADD COLUMN IF NOT EXISTS detected_at TIMESTAMPTZ
    """,
    """
    UPDATE ops.file_audit
       SET run_day = started_at::date
     WHERE run_day IS NULL
    """,
    """
    ALTER TABLE ops.file_audit
        DROP CONSTRAINT IF EXISTS file_audit_file_name_key
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS file_audit_file_name_run_day_key
        ON ops.file_audit (file_name, run_day)
    """,
    # ops.rejected_rows — one row per rejected data row (with reason + raw payload)
    """
    CREATE TABLE IF NOT EXISTS ops.rejected_rows (
        id          BIGSERIAL   PRIMARY KEY,
        source_file TEXT        NOT NULL,
        row_number  INTEGER     NOT NULL,
        reason      TEXT        NOT NULL,
        raw_row     JSONB       NOT NULL
    )
    """,
]


def ensure_tables(
    engine: Engine,
    schemas: dict[str, str] | None = None,
) -> None:
    """
    Create both schemas and all four tables (idempotent).

    Pass schemas={"bronze": "bronze_test", "ops": "ops_test"} in tests
    so the real warehouse schema is never touched.
    """
    resolved = schemas or {"bronze": "bronze", "ops": "ops"}

    # Rewrite DDL to use the requested schema names
    ddl_statements = []
    for stmt in _DDL:
        rewritten = stmt
        for original, replacement in resolved.items():
            rewritten = rewritten.replace(f"{original}.", f"{replacement}.")
        ddl_statements.append(rewritten)

    with engine.begin() as conn:
        for schema in resolved.values():
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        for stmt in ddl_statements:
            conn.execute(text(stmt))
