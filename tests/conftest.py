"""
Pytest fixtures for the ingestion test suite.

Strategy:
- All tests run against REAL Postgres (same instance as production) but use
  dedicated schemas: bronze_test and ops_test.  The real bronze/ops schemas
  are NEVER touched.
- Schemas and tables are created once per session (session-scoped fixture).
- Schemas are dropped at the end of the session (clean slate for the next run).
- Each test that writes data receives the `clean_db` fixture, which truncates
  all test tables before the test body runs.
"""
from __future__ import annotations

import os
from pathlib import Path

import pytest
from sqlalchemy import text

from ingestion.config import Config
from ingestion.db import ensure_tables, make_engine
from tests.constants import TEST_BRONZE, TEST_OPS, TEST_SCHEMAS


@pytest.fixture(scope="session")
def test_engine():
    """
    One SQLAlchemy engine, shared for the whole test session.
    Creates test schemas + tables on first use, drops them at teardown.
    """
    cfg = Config(
        host=os.environ.get("WAREHOUSE_HOST", "warehouse"),
        port=int(os.environ.get("WAREHOUSE_PORT", "5432")),
        db=os.environ.get("WAREHOUSE_DB", "network_kpi"),
        user=os.environ.get("WAREHOUSE_USER", "kpi"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "change_me"),
        data_dir=Path(os.environ.get("DATA_DIR", "/app/data")),
    )
    engine = make_engine(cfg)
    ensure_tables(engine, schemas=TEST_SCHEMAS)

    yield engine

    # Teardown: remove test schemas so the DB stays clean
    with engine.begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {TEST_BRONZE} CASCADE"))
        conn.execute(text(f"DROP SCHEMA IF EXISTS {TEST_OPS} CASCADE"))

    engine.dispose()


@pytest.fixture()
def clean_db(test_engine):
    """
    Truncate all test tables before each test.
    Yields the engine so tests can use it directly.
    """
    with test_engine.begin() as conn:
        conn.execute(text(f"TRUNCATE {TEST_BRONZE}.counters_raw"))
        conn.execute(text(f"TRUNCATE {TEST_BRONZE}.cell_inventory_raw"))
        conn.execute(text(f"TRUNCATE {TEST_BRONZE}.opencellid_raw"))
        conn.execute(text(f"TRUNCATE {TEST_OPS}.file_audit"))
        conn.execute(text(f"TRUNCATE {TEST_OPS}.rejected_rows"))
    yield test_engine
