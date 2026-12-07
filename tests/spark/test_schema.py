import datetime as dt
import json
from decimal import Decimal

import pytest
from pyspark.sql import Row
from pyspark.sql import types as T

from streaming.lib.schema import BRONZE_COLUMNS, parse_kafka, valid_trades

pytestmark = pytest.mark.spark

KAFKA_SCHEMA = T.StructType(
    [
        T.StructField("key", T.BinaryType()),
        T.StructField("value", T.BinaryType()),
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
    ]
)
KTS = dt.datetime(2026, 12, 6, 23, 59, 59, tzinfo=dt.UTC)


def utc(*args: int) -> dt.datetime:
    """Spark returns naive datetimes in the session zone (UTC); compare like with like."""
    return dt.datetime(*args, tzinfo=dt.UTC).replace(tzinfo=None)


GOOD = {
    "schema_version": 1,
    "trade_id": "1171025657",
    "product_id": "BTC-USD",
    "price": "45665.36",
    "size": "0.02605152",
    "side": "SELL",
    "event_time": "2026-12-06T12:30:23.427964Z",
    "ingest_time": "2026-12-06T12:30:23.628076Z",
}


def kafka_rows(spark, values: list[bytes]):
    rows = [(b"BTC-USD", v, "market.trades.v1", 0, i, KTS) for i, v in enumerate(values)]
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


def parse(spark, *values: bytes) -> list[Row]:
    return parse_kafka(kafka_rows(spark, list(values))).orderBy("kafka_offset").collect()


def test_valid_event_is_typed_exactly(spark) -> None:
    (r,) = parse(spark, json.dumps(GOOD).encode())
    assert r["parse_ok"] is True
    assert r["raw_value"] is None
    assert r["price"] == Decimal("45665.3600000000")
    assert r["size"] == Decimal("0.0260515200")
    assert r["event_time"] == utc(2026, 12, 6, 12, 30, 23, 427964)
    assert r["ingest_time"] == utc(2026, 12, 6, 12, 30, 23, 628076)
    assert r["event_date"] == dt.date(2026, 12, 6)
    assert (r["kafka_key"], r["kafka_partition"], r["kafka_offset"]) == ("BTC-USD", 0, 0)
    assert r["trade_id"] == "1171025657"


def test_schema_has_all_bronze_columns(spark) -> None:
    df = parse_kafka(kafka_rows(spark, [json.dumps(GOOD).encode()]))
    assert df.columns == BRONZE_COLUMNS
    assert dict(df.dtypes)["price"] == "decimal(38,10)"


@pytest.mark.parametrize(
    "value",
    [
        b"not json at all",
        b"\xff\xfe\x00",
        json.dumps({**GOOD, "price": "abc"}).encode(),
        json.dumps({**GOOD, "price": "0"}).encode(),
        json.dumps({**GOOD, "size": "-1"}).encode(),
        json.dumps({**GOOD, "event_time": "yesterday"}).encode(),
        json.dumps({k: v for k, v in GOOD.items() if k != "trade_id"}).encode(),
        json.dumps({**GOOD, "price": "1e999999"}).encode(),
    ],
)
def test_bad_records_are_kept_not_fatal(spark, value: bytes) -> None:
    # ANSI mode is on in Spark 4: a plain cast would raise here and stop the stream.
    (r,) = parse(spark, value)
    assert r["parse_ok"] is False
    assert r["raw_value"] is not None
    assert r["event_date"] is not None  # filed under the Kafka timestamp's date if needed


def test_unparseable_row_falls_back_to_kafka_date(spark) -> None:
    (r,) = parse(spark, b"garbage")
    assert r["event_date"] == dt.date(2026, 12, 6)
    assert r["raw_value"] == "garbage"


def test_valid_trades_filters_bad_rows(spark) -> None:
    df = parse_kafka(kafka_rows(spark, [json.dumps(GOOD).encode(), b"x"]))
    assert valid_trades(df).count() == 1
