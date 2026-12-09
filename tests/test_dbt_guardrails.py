"""
Guardrail tests for dbt project.
Ensures ground_truth is NEVER referenced in SQL outside dbt/models/eval/
(checks models/, macros/, analyses/, and tests/, ignoring SQL comments).
"""
from __future__ import annotations

import re
from pathlib import Path

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")


def _strip_sql_comments(sql: str) -> str:
    no_block = _BLOCK_COMMENT_RE.sub("", sql)
    return _LINE_COMMENT_RE.sub("", no_block)


def test_no_dbt_sql_outside_eval_references_ground_truth():
    offenders: list[str] = []
    for folder in ("models", "macros", "analyses", "tests"):
        base = DBT_DIR / folder
        if not base.exists():
            continue
        for sql_file in base.rglob("*.sql"):
            rel = sql_file.relative_to(DBT_DIR)
            if folder == "models" and len(rel.parts) >= 2 and rel.parts[1] == "eval":
                continue
            code = _strip_sql_comments(sql_file.read_text(encoding="utf-8"))
            if "ground_truth" in code:
                offenders.append(rel.as_posix())

    assert offenders == [], f"dbt SQL outside models/eval/ references ground_truth: {offenders}"
