"""
Reads all connection settings from environment variables.

Design decision: a single Config dataclass is the only place that knows about
env var names.  Every other module receives a Config object, which makes it
trivial to swap values in tests (or in a future secrets manager) without
touching any other code.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    host: str
    port: int
    db: str
    user: str
    password: str
    data_dir: Path
    optional_counter_columns: tuple[str, ...] = ()
    bronze_schema: str = "bronze"
    ops_schema: str = "ops"


def load_config() -> Config:
    """
    Build a Config from the environment.
    Raises ValueError listing every missing variable so you fix them all at once.
    """
    missing: list[str] = []

    def require(name: str) -> str:
        value = os.environ.get(name, "").strip()
        if not value:
            missing.append(name)
        return value

    host     = require("WAREHOUSE_HOST")
    port_str = require("WAREHOUSE_PORT")
    db       = require("WAREHOUSE_DB")
    user     = require("WAREHOUSE_USER")
    password = os.environ.get("WAREHOUSE_PASSWORD", "").strip()
    data_dir = require("DATA_DIR")

    if missing:
        raise ValueError(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    try:
        port = int(port_str)
    except ValueError:
        raise ValueError(
            f"WAREHOUSE_PORT must be an integer, got: {port_str!r}"
        )

    raw_opt = os.environ.get("OPTIONAL_COUNTER_COLUMNS", "").strip()
    optional_cols = tuple(c.strip() for c in raw_opt.split(",") if c.strip())
    bronze_schema = os.environ.get("BRONZE_SCHEMA", "bronze").strip() or "bronze"
    ops_schema = os.environ.get("OPS_SCHEMA", "ops").strip() or "ops"

    return Config(
        host=host,
        port=port,
        db=db,
        user=user,
        password=password,
        data_dir=Path(data_dir),
        optional_counter_columns=optional_cols,
        bronze_schema=bronze_schema,
        ops_schema=ops_schema,
    )
