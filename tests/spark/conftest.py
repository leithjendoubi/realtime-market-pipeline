"""Spark unit tests run only inside the Spark image (make test)."""

import pytest

pytest.importorskip("pyspark", reason="Spark tests run in the Spark image: make test")
