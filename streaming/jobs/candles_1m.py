"""candles_1m: market.trades.v1 -> 1-minute candles upserted into TimescaleDB (FR-05, FR-06).

    python -m streaming.jobs.candles_1m        # Compose service spark-candles (make stream)

Plan: Kafka -> parse (try_ casts) -> drop unparseable rows -> build_candles (30 s watermark on
event_time, 1-min windows, ONE stateful operator) -> output mode update -> foreachBatch upsert.

Checkpoint s3a://lake/_checkpoints/candles_1m/v1 stores the Kafka offsets per batch (write-ahead
offsets/ + commits/), the watermark, and the aggregation state (open windows per product) in
state/. On restart Spark restores offsets, watermark and state and re-runs an uncommitted batch
with the same input, so the upsert receives the same candles again and overwrites them with
identical values. Changing the grouping, aggregations, watermark or shuffle partitions makes the
state incompatible: bump the checkpoint to v2 (never reuse or delete it casually).
"""

from __future__ import annotations

import logging

from common.settings import Settings, load_settings
from streaming.lib.alerts import AlertConfig, KafkaAlertPublisher
from streaming.lib.candles import build_candles
from streaming.lib.progress import register_progress_listener
from streaming.lib.schema import parse_kafka, valid_trades
from streaming.lib.sinks import make_candles_sink
from streaming.lib.spark import build_spark

QUERY_NAME = "candles_1m"
CHECKPOINT_VERSION = "v1"
log = logging.getLogger(QUERY_NAME)


def kafka_source(spark, s: Settings, topic: str | None = None):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.kafka_bootstrap_servers)
        .option("subscribe", topic or s.topic_trades)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", s.spark_max_offsets_per_trigger)
        .load()
    )


def candles_stream(source):
    return build_candles(valid_trades(parse_kafka(source)))


def alert_config(s: Settings) -> AlertConfig:
    return AlertConfig(
        price_move_pct=s.alert_price_move_pct,
        volume_k=s.alert_volume_k,
        min_history=s.alert_min_history,
        lookback_minutes=s.alert_lookback_minutes,
    )


def start(
    spark,
    s: Settings,
    *,
    topic: str | None = None,
    checkpoint: str | None = None,
    table: str = "candles_1m",
    available_now: bool = False,
    query_name: str = QUERY_NAME,
    alerts: bool = True,
):
    writer = (
        candles_stream(kafka_source(spark, s, topic))
        .writeStream.outputMode("update")
        .foreachBatch(
            make_candles_sink(
                s.postgres_dsn,
                table,
                alert_config(s) if alerts else None,
                KafkaAlertPublisher(s.kafka_bootstrap_servers, s.topic_alerts) if alerts else None,
            )
        )
        .option(
            "checkpointLocation", checkpoint or s.checkpoint_path(QUERY_NAME, CHECKPOINT_VERSION)
        )
        .queryName(query_name)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{s.spark_trigger_seconds:g} seconds")
    return writer.start()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s level=%(levelname)s %(message)s")
    s = load_settings()
    spark = build_spark(QUERY_NAME, s)
    register_progress_listener(spark, s)
    query = start(spark, s)
    log.info(
        "event=started query=%s id=%s checkpoint=%s",
        QUERY_NAME,
        query.id,
        s.checkpoint_path(QUERY_NAME, CHECKPOINT_VERSION),
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
