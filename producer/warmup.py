"""Warm the dedupe cache from the tail of market.trades.v1 on start-up.

The recent-ids cache lives in memory. Without this, a producer restart would re-send the
100-trade snapshot Coinbase sends on subscribe (docs/fixture-notes.md), i.e. duplicates in Kafka
and double-counted volume in live candles. Reading the last N records per partition restores the
cache. If Kafka is unreachable the producer still starts (with a cold cache) and logs it.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Iterable

from producer.dedupe import RecentIds

log = logging.getLogger("producer.warmup")


def ids_from_values(values: Iterable[bytes | None]) -> Iterable[tuple[str, str]]:
    """Yield (product_id, trade_id) from raw TradeEvent JSON values; skip anything unparseable."""
    for value in values:
        if not value:
            continue
        try:
            event = json.loads(value)
            yield str(event["product_id"]), str(event["trade_id"])
        except (ValueError, KeyError, TypeError):
            continue


def warm_from_kafka(
    bootstrap_servers: str,
    topic: str,
    recent_ids: RecentIds,
    per_partition: int,
    timeout_s: float = 30.0,
) -> int:
    """Read up to `per_partition` latest records of each partition into `recent_ids`."""
    if per_partition <= 0:
        return 0
    from confluent_kafka import Consumer, KafkaError, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"producer-warmup-{uuid.uuid4()}",  # throwaway; never committed
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
    added = 0
    try:
        meta = consumer.list_topics(topic, timeout=timeout_s)
        partitions = sorted(meta.topics[topic].partitions)
        assignments, ends = [], {}
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout_s)
            if high > low:
                assignments.append(TopicPartition(topic, p, max(low, high - per_partition)))
                ends[p] = high
        if not assignments:
            return 0
        consumer.assign(assignments)
        pending = set(ends)
        deadline = time.monotonic() + timeout_s
        while pending and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    pending.discard(msg.partition())
                continue
            for product_id, trade_id in ids_from_values([msg.value()]):
                recent_ids.add(product_id, trade_id)
                added += 1
            if msg.offset() >= ends[msg.partition()] - 1:
                pending.discard(msg.partition())
        return added
    finally:
        consumer.close()
