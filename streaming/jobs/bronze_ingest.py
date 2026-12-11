"""bronze_ingest: every Kafka record of market.trades.v1 -> Delta table on SeaweedFS (FR-04).

    python -m streaming.jobs.bronze_ingest        # Compose service spark-bronze (make stream)

Trigger: BRONZE_TRIGGER_SECONDS (default 15 s, not the 5 s of candles). Bronze feeds replay and
audit, not dashboards; on SeaweedFS a Delta commit takes ~5 s, so a 5 s trigger kept falling behind
and produced many tiny files.

What the checkpoint (s3a://lake/_checkpoints/bronze_ingest/v1) stores:
- offsets/<batch>: the Kafka offset range planned for each micro-batch, written BEFORE the batch
  runs (the write-ahead log);
- commits/<batch>: written AFTER the batch's Delta commit succeeded;
- sources/, metadata: the query id and the source's initial offsets.
This query has no state store (no aggregation).

What happens on restart (crash, `docker compose restart spark-bronze`, deploy):
- Spark reads the last offsets/<n>. If commits/<n> exists, batch n is done and the next batch
  starts at n's end offsets. If not, batch n is re-run with the *same* offset range.
- The Delta sink makes that re-run idempotent: every streaming commit records (query id, batch id)
  as a transaction id (txn) in the Delta log, and a batch id that is already committed is skipped.
  So bronze gets each Kafka offset exactly once (scripts/check_bronze.py proves it).
- `startingOffsets=earliest` only applies to the very first run (no checkpoint yet).
- `failOnDataLoss` keeps its default (true): if Kafka retention deleted offsets we have not read,
  the query fails loudly instead of silently skipping data.
"""

from __future__ import annotations

import logging

from common.settings import Settings, load_settings
from streaming.lib.progress import register_progress_listener
from streaming.lib.schema import parse_kafka
from streaming.lib.spark import build_spark

QUERY_NAME = "bronze_ingest"
log = logging.getLogger(QUERY_NAME)


def start(spark, s: Settings):
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.kafka_bootstrap_servers)
        .option("subscribe", s.topic_trades)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", s.spark_max_offsets_per_trigger)
        .load()
    )
    bronze = parse_kafka(source)
    return (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .partitionBy("event_date")
        .option("checkpointLocation", s.checkpoint_path(QUERY_NAME))
        .queryName(QUERY_NAME)
        .trigger(processingTime=f"{s.bronze_trigger_seconds:g} seconds")
        .start(s.bronze_path)
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s level=%(levelname)s %(message)s")
    s = load_settings()
    spark = build_spark(QUERY_NAME, s)
    register_progress_listener(spark, s)
    query = start(spark, s)
    log.info(
        "event=started query=%s id=%s path=%s checkpoint=%s",
        QUERY_NAME,
        query.id,
        s.bronze_path,
        s.checkpoint_path(QUERY_NAME),
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
