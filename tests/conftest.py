"""Shared fixtures. The `spark` fixture imports pyspark lazily, so host-only unit tests (which
never request it) run without pyspark installed."""

from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark", reason="Spark tests run in the Spark image: make test")
    from common.settings import load_settings
    from streaming.lib.spark import build_spark

    session = build_spark(
        "tests",
        load_settings(),
        {"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "2"},
    )
    yield session
    session.stop()
