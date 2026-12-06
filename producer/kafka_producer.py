"""Idempotent Kafka publishing for trades and the dead-letter queue (FR-02, FR-03).

`TradePublisher` talks to a small `KafkaSink` protocol so unit tests can use an in-memory fake.
The real sink wraps confluent_kafka.Producer with acks=all + idempotence + zstd.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any, Protocol

from prometheus_client import Counter

from producer.normalise import Rejected, TradeEvent

log = logging.getLogger("producer.kafka")

Headers = list[tuple[str, bytes]]
DeliveryCallback = Callable[[Any, Any], None]

PRODUCED = Counter(
    "producer_trades_produced_total",
    "Trade events acknowledged by Kafka (acks=all)",
    ["product_id"],
)
DLQ = Counter("producer_dlq_total", "Messages acknowledged on the DLQ topic", ["reason"])
DELIVERY_ERRORS = Counter(
    "producer_delivery_errors_total", "Messages Kafka finally failed to deliver", ["topic"]
)


class KafkaSink(Protocol):
    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        headers: Headers | None = None,
        on_delivery: DeliveryCallback | None = None,
    ) -> None: ...

    def poll(self, timeout: float = 0) -> int: ...

    def flush(self, timeout: float = -1) -> int: ...


def producer_config(bootstrap_servers: str) -> dict[str, Any]:
    """confluent-kafka config for FR-03. Kept as a function so tests can assert on it."""
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "market-producer",
        # Durability: the broker acknowledges only after the write is stored on all in-sync
        # replicas; idempotence makes internal retries duplicate-free and keeps per-partition order.
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 20,
        # Java-compatible key hashing (librdkafka's default is CRC32-based consistent_random).
        "partitioner": "murmur2_random",
        # Keep retrying through a broker restart (drill T5) instead of dropping messages:
        # a message only fails after 5 minutes without an ack.
        "delivery.timeout.ms": 300_000,
        "queue.buffering.max.messages": 500_000,
    }


def make_confluent_sink(bootstrap_servers: str) -> KafkaSink:
    from confluent_kafka import Producer

    return Producer(producer_config(bootstrap_servers))


class TradePublisher:
    """Publishes valid TradeEvents (key = product_id) and DLQ messages (with error_reason)."""

    def __init__(self, sink: KafkaSink, topic_trades: str, topic_dlq: str) -> None:
        self.sink = sink
        self.topic_trades = topic_trades
        self.topic_dlq = topic_dlq
        self.delivered = 0
        self.failed = 0

    # -- delivery callbacks: run inside poll()/flush() on this thread -------------------------
    def _on_trade_delivery(self, product_id: str) -> DeliveryCallback:
        def cb(err: Any, msg: Any) -> None:
            if err is not None:
                self.failed += 1
                DELIVERY_ERRORS.labels(self.topic_trades).inc()
                log.error(
                    "event=delivery_failed topic=%s key=%s error=%s",
                    self.topic_trades,
                    product_id,
                    err,
                )
            else:
                self.delivered += 1
                PRODUCED.labels(product_id).inc()

        return cb

    def _on_dlq_delivery(self, reason: str) -> DeliveryCallback:
        def cb(err: Any, msg: Any) -> None:
            if err is not None:
                self.failed += 1
                DELIVERY_ERRORS.labels(self.topic_dlq).inc()
                log.error(
                    "event=delivery_failed topic=%s reason=%s error=%s", self.topic_dlq, reason, err
                )
            else:
                DLQ.labels(reason).inc()

        return cb

    # -- produce ---------------------------------------------------------------------------
    def _produce(self, **kwargs: Any) -> None:
        """produce() with back-pressure: if the local queue is full, serve callbacks and retry."""
        while True:
            try:
                self.sink.produce(**kwargs)
                return
            except BufferError:
                log.warning("event=queue_full action=poll")
                self.sink.poll(1.0)

    def publish_trade(self, event: TradeEvent) -> None:
        product_id = str(event["product_id"])
        self._produce(
            topic=self.topic_trades,
            key=product_id.encode("utf-8"),
            value=json.dumps(event, separators=(",", ":")).encode("utf-8"),
            on_delivery=self._on_trade_delivery(product_id),
        )

    def publish_dlq(self, rejected: Rejected, source: str = "ws") -> None:
        self._produce(
            topic=self.topic_dlq,
            key=None,
            value=rejected.payload,
            headers=[
                ("error_reason", rejected.header.encode("utf-8")),
                ("error_code", rejected.reason.encode("utf-8")),
                ("source", source.encode("utf-8")),
            ],
            on_delivery=self._on_dlq_delivery(rejected.reason),
        )

    def poll(self, timeout: float = 0) -> None:
        self.sink.poll(timeout)

    def flush(self, timeout: float = 30) -> int:
        """Block until everything queued is acknowledged (or timeout). Returns messages left."""
        remaining = self.sink.flush(timeout)
        if remaining:
            log.error("event=flush_incomplete remaining=%d", remaining)
        return remaining
