"""TradeEvent v1 as Spark sees it, and the parser shared by bronze, candles and replay.

The producer guarantees valid JSON on market.trades.v1, but the Spark jobs must still survive a
non-JSON or half-valid record: every cast is a `try_` cast. Spark 4 runs with ANSI
SQL on by default, where a plain cast of a bad string raises and would stop the query.
Prices and sizes become DECIMAL(38,10), never float/double.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

DECIMAL = T.DecimalType(38, 10)

# JSON shape of the Kafka value (docs/fixture-notes.md -> producer/schemas/trade_event_v1.json).
# Everything is read as a string first so bad values become NULL instead of failing the batch.
TRADE_EVENT_JSON = T.StructType(
    [
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("trade_id", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("price", T.StringType()),
        T.StructField("size", T.StringType()),
        T.StructField("side", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("ingest_time", T.StringType()),
    ]
)

TRADE_COLUMNS = [
    "schema_version",
    "trade_id",
    "product_id",
    "price",
    "size",
    "side",
    "event_time",
    "ingest_time",
]
KAFKA_COLUMNS = ["kafka_key", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp"]
BRONZE_COLUMNS = [*TRADE_COLUMNS, *KAFKA_COLUMNS, "parse_ok", "raw_value", "event_date"]


def _ts(c: Column) -> Column:
    """ISO-8601 UTC string -> timestamp, NULL if unparseable (never raises)."""
    return F.try_to_timestamp(c)


def parse_kafka(kafka_df: DataFrame) -> DataFrame:
    """Kafka source rows -> bronze rows: TradeEvent fields + Kafka metadata + event_date.

    Rows that do not parse are kept (bronze is the full record) with NULL trade fields,
    `parse_ok = false` and the raw value in `raw_value`.
    """
    value = F.col("value").cast("string")
    e = F.from_json(value, TRADE_EVENT_JSON)
    parsed = kafka_df.select(
        e.alias("e"),
        value.alias("_value"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).select(
        F.col("e.schema_version").alias("schema_version"),
        F.col("e.trade_id").alias("trade_id"),
        F.col("e.product_id").alias("product_id"),
        F.col("e.price").try_cast(DECIMAL).alias("price"),
        F.col("e.size").try_cast(DECIMAL).alias("size"),
        F.col("e.side").alias("side"),
        _ts(F.col("e.event_time")).alias("event_time"),
        _ts(F.col("e.ingest_time")).alias("ingest_time"),
        *KAFKA_COLUMNS,
        "_value",
    )
    ok = (
        F.col("trade_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("price").isNotNull()
        & (F.col("price") > 0)
        & F.col("size").isNotNull()
        & (F.col("size") > 0)
    )
    return parsed.select(
        *TRADE_COLUMNS,
        *KAFKA_COLUMNS,
        F.coalesce(ok, F.lit(False)).alias("parse_ok"),
        F.when(~F.coalesce(ok, F.lit(False)), F.col("_value")).alias("raw_value"),
        # Unparseable rows have no event_time: file them under the Kafka timestamp's date.
        F.coalesce(F.to_date("event_time"), F.to_date("kafka_timestamp")).alias("event_date"),
    )


def valid_trades(bronze_like: DataFrame) -> DataFrame:
    """Only rows usable for candles (the candles job and replay drop unparseable rows)."""
    return bronze_like.where(F.col("parse_ok"))
