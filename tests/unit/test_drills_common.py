"""Regression tests for scripts/drills/common.py (bugs found while running the drills)."""

import re

import pytest

from scripts.drills import common

pytestmark = pytest.mark.unit


class _FakeEvidence:
    def __init__(self, row: dict) -> None:
        self.row, self.logged = row, []

    def query(self, sql: str, params=None) -> list[dict]:
        return [self.row]

    def log(self, *parts) -> None:
        self.logged.append(" ".join(str(p) for p in parts))


def test_freshness_sql_names_its_column():
    # Drill T2 aborted with KeyError 'float8': Postgres names `extract(...)::float` "extract",
    # not after the type. The column must carry an explicit alias that freshness() reads.
    alias = re.search(r"::float as (\w+) from", common.FRESHNESS_SQL)
    assert alias
    assert alias.group(1) == "age_s"


def test_freshness_reads_the_aliased_column():
    ev = _FakeEvidence({"age_s": 1.234})
    assert common.Evidence.freshness(ev) == 1.234
    assert "1.2 s" in ev.logged[0]


def test_freshness_handles_empty_table():
    ev = _FakeEvidence({"age_s": None})
    assert common.Evidence.freshness(ev) is None
