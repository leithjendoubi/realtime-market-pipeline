"""Kafka clients of the sale price check, behind small protocols so tests can use fakes."""

from __future__ import annotations

import logging
import time
import uuid
from typing import Any, NamedTuple, Protocol

from producer.kafka_producer import Headers, KafkaSink, producer_config
from treasury.contracts import ContractError, FeedGap, feed_gap_validator, parse_feed_gap

log = logging.getLogger("treasury.kafka")


class DeliveryError(RuntimeError):
    """Kafka did not acknowledge every message: the caller must not commit."""


class Record(NamedTuple):
    value: bytes | None
    key: bytes | None = None


class SaleSource(Protocol):
    def poll(self) -> list[Record]: ...

    def commit(self) -> None:
        """Mark everything returned by `poll` so far as done."""


class GapSource(Protocol):
    def read_to_end(self) -> list[FeedGap]:
        """Gaps not returned before, up to the end offset of the topic at the time of the call."""


def make_sink(bootstrap_servers: str, client_id: str) -> KafkaSink:
    from confluent_kafka import Producer

    return Producer(
        {
            **producer_config(bootstrap_servers),
            "client.id": client_id,
            "delivery.timeout.ms": 30_000,
        }
    )


class Sender:
    """produce() now, then flush() raises unless Kafka acknowledged every message."""

    def __init__(self, sink: KafkaSink, timeout_s: float = 40.0) -> None:
        self.sink = sink
        self.timeout_s = timeout_s
        self._errors: list[str] = []

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._errors.append(str(err))

    def send(
        self, topic: str, value: bytes, key: bytes | None = None, headers: Headers | None = None
    ) -> None:
        self.sink.produce(topic, value, key=key, headers=headers, on_delivery=self._on_delivery)

    def flush(self) -> None:
        remaining = self.sink.flush(self.timeout_s)
        errors, self._errors = self._errors, []
        if errors or remaining:
            raise DeliveryError(f"not delivered: errors={errors[:3]} unflushed={remaining}")


def _consumer(bootstrap_servers: str, group_id: str) -> Any:
    from confluent_kafka import Consumer

    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


class KafkaSaleSource:
    """Sales in batches; offsets are committed only when the caller says so."""

    def __init__(
        self, bootstrap_servers: str, topic: str, group_id: str, max_batch: int = 500
    ) -> None:
        self._consumer = _consumer(bootstrap_servers, group_id)
        self._consumer.subscribe([topic])
        self._max_batch = max_batch

    def poll(self) -> list[Record]:
        from confluent_kafka import KafkaException

        messages = self._consumer.consume(self._max_batch, timeout=1.0)
        for m in messages:
            if m.error():
                raise KafkaException(m.error())
        return [Record(m.value(), m.key()) for m in messages]

    def commit(self) -> None:
        self._consumer.commit(asynchronous=False)

    def close(self) -> None:
        self._consumer.close()


class KafkaGapSource:
    """Reads market.feed_gaps.v1 from the start of the topic; never commits.

    The topic holds a handful of small messages, and storing a gap twice is a no-op, so reading it
    again after a restart is simpler and safer than tracking offsets.
    """

    def __init__(self, bootstrap_servers: str, topic: str, timeout_s: float = 20.0) -> None:
        self._consumer = _consumer(bootstrap_servers, f"feed-gaps-{uuid.uuid4()}")
        self._topic = topic
        self._timeout_s = timeout_s
        self._next: int | None = None  # next offset to read
        self._validator = feed_gap_validator()

    def read_to_end(self) -> list[FeedGap]:
        from confluent_kafka import KafkaException, TopicPartition

        low, end = self._consumer.get_watermark_offsets(
            TopicPartition(self._topic, 0), timeout=self._timeout_s
        )
        if self._next is None or self._next < low:  # first call, or retention removed records
            self._next = low
            self._consumer.assign([TopicPartition(self._topic, 0, low)])
        gaps: list[FeedGap] = []
        deadline = time.monotonic() + self._timeout_s
        while self._next < end:
            msg = self._consumer.poll(1.0)
            if msg is None:
                if time.monotonic() > deadline:
                    raise TimeoutError(f"{self._topic}: at offset {self._next}, end is {end}")
                continue
            if msg.error():
                raise KafkaException(msg.error())
            self._next = msg.offset() + 1
            try:
                gaps.append(parse_feed_gap(msg.value(), self._validator))
            except ContractError as exc:  # only the producer writes here, so this is a bug
                log.error("event=invalid_feed_gap offset=%d error=%s", msg.offset(), exc)
        return gaps

    def close(self) -> None:
        self._consumer.close()
