"""Warm the dedupe cache from the tail of market.trades.v1 on start-up, and find the restart gap.

The recent-ids cache lives in memory. Without this, a producer restart would re-send the
100-trade snapshot Coinbase sends on subscribe (docs/fixture-notes.md), i.e. duplicates in Kafka
and double-counted volume in live candles. Reading the last N records per partition restores the
cache. If Kafka is unreachable the producer still starts (with a cold cache) and logs it.

A new process does not know when the previous one stopped. The newest `ingest_time` on the topic is
the last moment the feed was known to work, so it is the start of the `restart` gap (ADR-009).
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass

from producer.dedupe import RecentIds

log = logging.getLogger("producer.warmup")

DRILL_PREFIX = "drill-"  # trades injected by scripts/inject.py: not a sign of life of the feed


@dataclass(frozen=True, slots=True)
class Warmup:
    ids: int = 0
    newest_ingest: dt.datetime | None = None
    topic_empty: bool = False

    @property
    def gap_unknown(self) -> bool:
        """The topic holds records, but none of them says when the feed last worked."""
        return self.newest_ingest is None and not self.topic_empty


def newest_ingest_time(values: Iterable[bytes | None]) -> dt.datetime | None:
    """Newest `ingest_time` of real trades in raw TradeEvent values; skips anything unparseable."""
    newest: dt.datetime | None = None
    for value in values:
        try:
            event = json.loads(value or b"")
            if str(event["trade_id"]).startswith(DRILL_PREFIX):
                continue
            t = dt.datetime.fromisoformat(event["ingest_time"])
        except (ValueError, KeyError, TypeError):
            continue
        if t.tzinfo is not None and (newest is None or t > newest):
            newest = t
    return newest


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
) -> Warmup:
    """Read up to `per_partition` latest records of each partition into `recent_ids`."""
    if per_partition <= 0:
        return Warmup()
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
    newest: dt.datetime | None = None
    try:
        meta = consumer.list_topics(topic, timeout=timeout_s)
        partitions = sorted(meta.topics[topic].partitions)
        assignments, ends, ever_written = [], {}, False
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout_s)
            ever_written = ever_written or high > 0
            if high > low:
                assignments.append(TopicPartition(topic, p, max(low, high - per_partition)))
                ends[p] = high
        if not assignments:
            # Offsets above 0 without records: retention removed them, so the gap is unknown.
            return Warmup(topic_empty=not ever_written)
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
            seen = newest_ingest_time([msg.value()])
            if seen is not None and (newest is None or seen > newest):
                newest = seen
            if msg.offset() >= ends[msg.partition()] - 1:
                pending.discard(msg.partition())
        return Warmup(added, newest)
    finally:
        consumer.close()
