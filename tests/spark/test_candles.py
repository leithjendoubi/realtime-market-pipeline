import datetime as dt
import decimal
import json
import random
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from streaming.lib.candles import CANDLE_COLUMNS, build_candles

pytestmark = pytest.mark.spark

TRADE_SCHEMA = T.StructType(
    [
        T.StructField("product_id", T.StringType()),
        T.StructField("trade_id", T.StringType()),
        T.StructField("price", T.DecimalType(38, 10)),
        T.StructField("size", T.DecimalType(38, 10)),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("ingest_time", T.TimestampType()),
    ]
)


def ts(s: str) -> dt.datetime:
    """'12:00:01.5' on 2026-12-06 UTC, as the naive UTC datetime Spark uses (session zone UTC)."""
    base = dt.datetime.fromisoformat(f"2026-12-06T{s}+00:00")
    return base.replace(tzinfo=None)


def trades(spark, rows):
    data = [
        (p, tid, Decimal(px), Decimal(sz), ts(t), ts(t) + dt.timedelta(milliseconds=200))
        for p, tid, px, sz, t in rows
    ]
    return spark.createDataFrame(data, TRADE_SCHEMA)


def candles(spark, rows) -> dict[tuple[str, dt.datetime], dict]:
    out = build_candles(trades(spark, rows), watermark=None).collect()
    return {(r["product_id"], r["bucket_start"]): r.asDict() for r in out}


def test_output_columns_and_types(spark) -> None:
    df = build_candles(trades(spark, [("BTC-USD", "1", "1", "1", "12:00:01")]), watermark=None)
    assert df.columns == CANDLE_COLUMNS
    types = dict(df.dtypes)
    for c in ("open", "high", "low", "close", "volume", "vwap"):
        assert types[c] == "decimal(38,10)", c
    assert types["trade_count"] == "int"


def test_empty_input_gives_no_candles(spark) -> None:
    assert build_candles(spark.createDataFrame([], TRADE_SCHEMA), watermark=None).count() == 0


def test_single_trade_candle(spark) -> None:
    (c,) = candles(spark, [("BTC-USD", "7", "45000.12", "0.5", "12:00:30")]).values()
    assert c["open"] == c["high"] == c["low"] == c["close"] == c["vwap"] == Decimal("45000.12")
    assert c["volume"] == Decimal("0.5")
    assert c["trade_count"] == 1
    assert c["bucket_start"] == ts("12:00:00")
    assert c["last_event_time"] == ts("12:00:30")
    assert c["last_ingest_time"] == ts("12:00:30.2")


def test_two_products_and_two_minutes_are_separate(spark) -> None:
    got = candles(
        spark,
        [
            ("BTC-USD", "1", "100", "1", "12:00:10"),
            ("ETH-USD", "1", "10", "1", "12:00:20"),
            ("BTC-USD", "2", "102", "1", "12:01:05"),
        ],
    )
    assert set(got) == {
        ("BTC-USD", ts("12:00:00")),
        ("ETH-USD", ts("12:00:00")),
        ("BTC-USD", ts("12:01:00")),
    }
    assert got[("ETH-USD", ts("12:00:00"))]["close"] == Decimal("10")


def test_ohlc_follow_event_time_not_arrival_order(spark) -> None:
    rows = [
        ("BTC-USD", "3", "103", "1", "12:00:30"),
        ("BTC-USD", "1", "101", "1", "12:00:10"),  # earliest -> open
        ("BTC-USD", "4", "99", "1", "12:00:40"),  # low
        ("BTC-USD", "2", "110", "1", "12:00:20"),  # high
        ("BTC-USD", "5", "105", "1", "12:00:50"),  # latest -> close
    ]
    c = candles(spark, rows)[("BTC-USD", ts("12:00:00"))]
    assert (c["open"], c["high"], c["low"], c["close"]) == (
        Decimal("101"),
        Decimal("110"),
        Decimal("99"),
        Decimal("105"),
    )
    assert c["trade_count"] == 5


def test_equal_timestamps_tie_break_on_numeric_trade_id(spark) -> None:
    # Same event_time; "9" < "10" numerically although "10" < "9" as strings.
    rows = [
        ("BTC-USD", "10", "200", "1", "12:00:05"),
        ("BTC-USD", "9", "100", "1", "12:00:05"),
        ("BTC-USD", "11", "300", "1", "12:00:05"),
    ]
    for _ in range(3):  # input order must not matter
        random.shuffle(rows)
        c = candles(spark, rows)[("BTC-USD", ts("12:00:00"))]
        assert (c["open"], c["close"]) == (Decimal("100"), Decimal("300"))


def test_vwap_is_exact_decimal(spark) -> None:
    rows = [
        ("SOL-USD", "1", "60.06", "0.00000003", "12:00:01"),
        ("SOL-USD", "2", "60.55", "12.34567891", "12:00:02"),
        ("SOL-USD", "3", "60.1", "0.33333333", "12:00:03"),
    ]
    c = candles(spark, rows)[("SOL-USD", ts("12:00:00"))]
    ctx = decimal.Context(prec=60)
    notional = sum((ctx.multiply(Decimal(p), Decimal(s)) for _, _, p, s, _ in rows), Decimal(0))
    volume = sum((Decimal(s) for _, _, _, s, _ in rows), Decimal(0))
    expected = ctx.divide(notional, volume).quantize(Decimal("1e-10"), decimal.ROUND_HALF_UP)
    assert c["volume"] == volume
    assert c["vwap"] == expected
    assert c["low"] <= c["vwap"] <= c["high"]


def test_late_event_within_watermark_counts_and_too_late_is_dropped(spark, tmp_path) -> None:
    """Streaming semantics of the 30 s watermark (drill T4 in miniature)."""
    src = tmp_path / "in"
    src.mkdir()
    schema = "product_id string, trade_id string, price string, size string, event_time string"

    def write(name: str, rows: list[tuple[str, str, str]]) -> None:
        lines = [
            json.dumps(
                {
                    "product_id": "BTC-USD",
                    "trade_id": tid,
                    "price": px,
                    "size": "1",
                    "event_time": f"2026-12-06T{t}Z",
                }
            )
            for tid, px, t in rows
        ]
        (src / name).write_text("\n".join(lines), encoding="utf-8")

    stream = (
        spark.readStream.schema(schema)
        .option("maxFilesPerTrigger", 1)
        .json(str(src))
        .select(
            "product_id",
            "trade_id",
            F.col("price").cast("decimal(38,10)").alias("price"),
            F.col("size").cast("decimal(38,10)").alias("size"),
            F.to_timestamp("event_time").alias("event_time"),
            F.to_timestamp("event_time").alias("ingest_time"),
        )
    )
    seen: dict[tuple[str, dt.datetime], dict] = {}

    def sink(batch_df, _batch_id: int) -> None:
        for r in batch_df.collect():
            seen[(r["product_id"], r["bucket_start"])] = r.asDict()

    q = (
        build_candles(stream)
        .writeStream.outputMode("update")
        .foreachBatch(sink)
        .option("checkpointLocation", str(tmp_path / "chk"))
        .start()
    )
    try:
        write("1.json", [("1", "100", "12:00:10"), ("2", "101", "12:01:40")])
        q.processAllAvailable()  # max event time 12:01:40 -> watermark 12:01:10
        write(
            "2.json",
            [
                ("3", "999", "12:00:50"),  # window 12:00 already closed: dropped
                ("4", "102", "12:01:20"),
            ],
        )  # 20 s late, inside the watermark: counted
        q.processAllAvailable()
        dropped = sum(
            (
                p["stateOperators"][0].get("numRowsDroppedByWatermark", 0)
                if p["stateOperators"]
                else 0
            )
            for p in q.recentProgress
        )
    finally:
        q.stop()
    minute0 = seen[("BTC-USD", ts("12:00:00"))]
    minute1 = seen[("BTC-USD", ts("12:01:00"))]
    assert minute0["trade_count"] == 1
    assert minute0["high"] == Decimal("100")
    assert minute1["trade_count"] == 2
    assert minute1["open"] == Decimal("102")  # 12:01:20 is earlier than 12:01:40
    assert dropped == 1
