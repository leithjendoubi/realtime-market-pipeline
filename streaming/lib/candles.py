"""build_candles(): 1-minute OHLCV + VWAP per product (spec §5 candle definitions, FR-05).

One pure function with three callers: the live candles_1m stream, the Spark unit tests on static
DataFrames, and the replay job (FR-09). On a stream it is exactly ONE stateful operator (the
windowed aggregation), so output mode `update` is allowed; there is no dedupe here (the producer
dedupes; the replay dedupes exactly before calling this).

Decimal arithmetic (ADR-006): Spark multiplies DECIMAL(38,10) x DECIMAL(38,10) by *reducing the
scale to 6* (precision would exceed 38), which would make VWAP silently inexact. The operands are
therefore cast to bounded types first. With price and size < 10^12 (enforced by the producer
schema) the casts never overflow, each price x size keeps 13 decimals (exact when the decimals of
price and size add up to <= 13; the fixture has <= 11), and VWAP comes out as DECIMAL(38,10),
i.e. the exact quotient rounded HALF_UP to 10 decimals.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

WATERMARK = "30 seconds"
WINDOW = "1 minute"

DECIMAL = T.DecimalType(38, 10)
_FACTOR = T.DecimalType(22, 10)  # price or size < 10^12 (producer schema)
_NOTIONAL = T.DecimalType(31, 13)  # minute notional < 10^18 -> quotient keeps 10 decimals

CANDLE_COLUMNS = [
    "product_id",
    "bucket_start",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "trade_count",
    "last_event_time",
    "last_ingest_time",
]


def tie_break() -> Column:
    """Deterministic order of trades: event time, then trade id compared as a number.

    Equal timestamps are common (docs/fixture-notes.md). Comparing ids by (length, string) orders
    digit strings numerically without casting (no failure on a non-numeric id such as `drill-…`),
    so live and replay pick the same open/close.
    """
    return F.struct(F.col("event_time"), F.length("trade_id"), F.col("trade_id"))


def build_candles(trades: DataFrame, watermark: str | None = WATERMARK) -> DataFrame:
    """Valid trades (event_time, product_id, trade_id, price, size, ingest_time) -> candles.

    `watermark=None` skips withWatermark; on static data it would do nothing anyway.
    """
    df = trades.withWatermark("event_time", watermark) if watermark else trades
    notional = F.col("price").cast(_FACTOR) * F.col("size").cast(_FACTOR)  # DECIMAL(38,13)
    agg = df.groupBy(F.window("event_time", WINDOW).alias("w"), F.col("product_id")).agg(
        F.min_by("price", tie_break()).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", tie_break()).alias("close"),
        F.sum("size").alias("volume"),
        F.sum(notional).alias("notional"),
        F.count(F.lit(1)).cast("int").alias("trade_count"),
        F.max("event_time").alias("last_event_time"),
        F.max("ingest_time").alias("last_ingest_time"),
    )
    vwap = F.col("notional").cast(_NOTIONAL) / F.col("volume").cast(DECIMAL)
    return agg.select(
        F.col("product_id"),
        F.col("w.start").alias("bucket_start"),
        F.col("open").cast(DECIMAL).alias("open"),
        F.col("high").cast(DECIMAL).alias("high"),
        F.col("low").cast(DECIMAL).alias("low"),
        F.col("close").cast(DECIMAL).alias("close"),
        F.col("volume").cast(DECIMAL).alias("volume"),
        vwap.cast(DECIMAL).alias("vwap"),
        F.col("trade_count"),
        F.col("last_event_time"),
        F.col("last_ingest_time"),
    )
