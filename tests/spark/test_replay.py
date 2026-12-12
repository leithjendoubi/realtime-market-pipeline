"""replay_batch on a local Delta 'bronze': exact dedupe, range + closed-minute filter, diff."""

import datetime as dt
from decimal import Decimal

import pytest
from pyspark.sql import types as T

from streaming.jobs.replay_batch import bronze_max_event_time, replay_rows
from streaming.lib.replay import diff_candles, to_micros

pytestmark = pytest.mark.spark

UTC = dt.UTC
T0 = dt.datetime(2026, 12, 6, 12, 0, tzinfo=UTC)

BRONZE = T.StructType(
    [
        T.StructField("product_id", T.StringType()),
        T.StructField("trade_id", T.StringType()),
        T.StructField("price", T.DecimalType(38, 10)),
        T.StructField("size", T.DecimalType(38, 10)),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("ingest_time", T.TimestampType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("parse_ok", T.BooleanType()),
        T.StructField("event_date", T.DateType()),
    ]
)


def row(tid, px, sz, sec, offset, ok=True, product="BTC-USD"):
    t = T0 + dt.timedelta(seconds=sec)
    return (
        product if ok else None,
        tid if ok else None,
        Decimal(px) if ok else None,
        Decimal(sz) if ok else None,
        t if ok else None,
        t + dt.timedelta(milliseconds=250) if ok else None,
        offset,
        ok,
        t.date(),
    )


@pytest.fixture
def bronze(spark, tmp_path):
    rows = [
        row("1", "100", "1", 5, 0),
        row("2", "102", "1", 30, 1),
        row("2", "102", "1", 30, 2),  # same trade twice in bronze (e.g. a producer restart)
        row("x", "0", "0", 31, 3, ok=False),  # unparsable record, kept in bronze
        row("3", "101", "2", 65, 4),  # minute 12:01
        row("4", "99", "1", -10, 5),  # before FROM
        row("5", "105", "1", 125, 6),  # 12:02, after the closed cutoff
    ]
    path = str(tmp_path / "bronze")
    spark.createDataFrame(rows, BRONZE).write.format("delta").partitionBy("event_date").save(path)
    return path


def test_replay_dedupes_and_keeps_only_closed_minutes(spark, bronze) -> None:
    cutoff = T0 + dt.timedelta(minutes=2)
    got = {(r["product_id"], r["bucket_start"]): r for r in replay_rows(spark, bronze, T0, cutoff)}
    assert len(got) == 2
    m0 = got[("BTC-USD", to_micros(T0))]
    assert m0["trade_count"] == 2
    assert m0["volume"] == Decimal("2")
    assert (m0["open"], m0["close"]) == (Decimal("100"), Decimal("102"))
    assert m0["vwap"] == Decimal("101")


def test_replay_equals_matching_live_rows_exactly(spark, bronze) -> None:
    cutoff = T0 + dt.timedelta(minutes=2)
    replayed = replay_rows(spark, bronze, T0, cutoff)
    live = [
        {
            "product_id": "BTC-USD",
            "bucket_start": T0,
            "open": Decimal("100.0000000000"),
            "high": Decimal("102"),
            "low": Decimal("100"),
            "close": Decimal("102"),
            "volume": Decimal("2"),
            "vwap": Decimal("101"),
            "trade_count": 2,
            "last_event_time": T0 + dt.timedelta(seconds=30),
            "last_ingest_time": T0 + dt.timedelta(seconds=30, milliseconds=250),
        },
        {
            "product_id": "BTC-USD",
            "bucket_start": T0 + dt.timedelta(minutes=1),
            "open": Decimal("101"),
            "high": Decimal("101"),
            "low": Decimal("101"),
            "close": Decimal("101"),
            "volume": Decimal("2"),
            "vwap": Decimal("101"),
            "trade_count": 1,
            "last_event_time": T0 + dt.timedelta(seconds=65),
            "last_ingest_time": T0 + dt.timedelta(seconds=65, milliseconds=250),
        },
    ]
    assert diff_candles(replayed, live) == []
    # a live candle that double-counted the duplicate trade is caught
    live[0] = {**live[0], "volume": Decimal("3"), "trade_count": 3}
    (d,) = diff_candles(replayed, live)
    assert set(d["columns"]) == {"volume", "trade_count"}


def test_bronze_max_event_time(spark, bronze) -> None:
    assert bronze_max_event_time(spark, bronze, T0) == T0 + dt.timedelta(seconds=125)
