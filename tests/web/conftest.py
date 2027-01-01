"""One headless browser for all page tests. The Spark image has no browser, so they skip there."""

from __future__ import annotations

import copy
import json
import os
from collections.abc import Iterator
from typing import Any

import pytest

from scripts.export_page_data import OUT
from scripts.page_browser import Page, browser, find_chrome, serve


@pytest.fixture(scope="session")
def page() -> Iterator[Page]:
    # In CI a missing browser must fail, not hide the tests.
    if not find_chrome() and not os.environ.get("CI"):
        pytest.skip("needs Chrome, Chromium or Edge: make test-page")
    with serve() as home, browser(home) as tab:
        yield tab


@pytest.fixture
def stored() -> dict[str, Any]:
    """A copy of the exported data that a test may change."""
    return copy.deepcopy(json.loads(OUT.read_text(encoding="utf-8")))
