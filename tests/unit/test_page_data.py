import json
from decimal import Decimal

import pytest

from scripts.export_page_data import OUT, current, read_outage

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def data() -> dict:
    return json.loads(OUT.read_text(encoding="utf-8"))


def test_the_committed_file_is_what_the_script_writes() -> None:
    assert OUT.read_text(encoding="utf-8") == current(), "run: make page-data"


def test_only_complete_minutes_and_the_outage_are_exported(data: dict) -> None:
    # The recording starts at 12:09:08 and ends at 12:19:07, inside those two minutes.
    assert [m["start"] for m in data["minutes"]] == [
        *(f"2026-12-06T12:{i}:00Z" for i in range(10, 19)),
        *(f"2026-12-28T03:{i}:00Z" for i in range(38, 42)),
    ]
    assert all(set(m["candles"]) == {"BTC-USD", "ETH-USD", "SOL-USD"} for m in data["minutes"][:9])
    assert all(m["candles"] == {} for m in data["minutes"][9:])


def test_money_is_text_and_the_average_lies_in_the_range(data: dict) -> None:
    for minute in data["minutes"]:
        for c in minute["candles"].values():
            assert all(isinstance(c[k], str) for k in ("vwap", "low", "high"))
            assert Decimal(c["low"]) <= Decimal(c["vwap"]) <= Decimal(c["high"])
            levels = c["levels"]
            top = Decimal(levels["from"]) + Decimal(levels["step"]) * len(levels["share"])
            assert Decimal(levels["from"]) <= Decimal(c["low"])
            assert Decimal(c["high"]) < top
            assert max(levels["share"]) == 100


def test_outage_evidence_without_exactly_one_gap_is_refused() -> None:
    with pytest.raises(ValueError, match="expected one feed gap"):
        read_outage("RESULT T8 FAIL 0/6")
