"""The candles of the web page are the ones build_candles() makes from the same trades."""

import datetime as dt
import json
from decimal import Decimal

import pytest

from scripts.export_page_data import OUT, RECORDING, read_recording
from streaming.lib.candles import build_candles
from tests.spark.test_candles import TRADE_SCHEMA

pytestmark = pytest.mark.spark


def naive(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text).replace(tzinfo=None)


def test_page_candles_equal_build_candles(spark) -> None:
    with RECORDING.open(encoding="utf-8") as lines:
        _, _, trades = read_recording(lines)
    rows = [
        (
            t["product_id"],
            t["trade_id"],
            Decimal(t["price"]),
            Decimal(t["size"]),
            naive(t["event_time"]),
            naive(t["ingest_time"]),
        )
        for t in trades
    ]
    df = build_candles(spark.createDataFrame(rows, TRADE_SCHEMA), watermark=None)
    expected = {
        (r["bucket_start"], r["product_id"]): (r["vwap"], r["low"], r["high"], r["trade_count"])
        for r in df.collect()
    }
    page = json.loads(OUT.read_text(encoding="utf-8"))
    compared = 0
    for minute in page["minutes"]:
        for product, c in minute["candles"].items():
            got = (Decimal(c["vwap"]), Decimal(c["low"]), Decimal(c["high"]), c["trade_count"])
            assert got == expected[(naive(minute["start"]), product)], (minute["start"], product)
            compared += 1
    assert compared == 27
