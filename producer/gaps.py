"""Publish feed gaps to market.feed_gaps.v1 (ADR-009).

The WebSocket client calls `GapPublisher.publish` before it handles the first message after a gap.
It returns only once Kafka has acknowledged the gap, so any consumer that sees a trade from after
the gap can already read the gap. If Kafka does not acknowledge in time it raises, and the client
keeps the gap open instead of handling the message.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from typing import Any

from prometheus_client import Counter

from producer.kafka_producer import KafkaSink
from producer.normalise import format_utc

log = logging.getLogger("producer.gaps")

SCHEMA_VERSION = 1
GAPS_PUBLISHED = Counter(
    "producer_feed_gaps_published_total", "Feed gaps acknowledged by Kafka", ["cause"]
)


class GapNotPublishedError(RuntimeError):
    """Kafka did not acknowledge the gap: the message after it must not be handled yet."""


def gap_event(started_at: dt.datetime, ended_at: dt.datetime, cause: str) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "started_at": format_utc(started_at),
        "ended_at": format_utc(ended_at),
        "gap_s": round((ended_at - started_at).total_seconds(), 3),
        "cause": cause,
    }


class GapPublisher:
    def __init__(self, sink: KafkaSink, topic: str, timeout_s: float = 30.0) -> None:
        self.sink = sink
        self.topic = topic
        self.timeout_s = timeout_s

    def publish(self, started_at: dt.datetime, ended_at: dt.datetime, cause: str) -> None:
        if (ended_at - started_at).total_seconds() < 0.001:
            # The wall clock moved backwards: there is no interval to publish.
            log.error("event=gap_unknown reason=clock_moved_back started_at=%s", started_at)
            return
        event = gap_event(started_at, ended_at, cause)
        outcome: list[Any] = []
        try:
            self.sink.produce(
                self.topic,
                json.dumps(event, separators=(",", ":")).encode(),
                on_delivery=lambda err, _msg: outcome.append(err),
            )
        except BufferError as exc:  # local queue full: Kafka has been away for a while
            self.sink.poll(1.0)
            raise GapNotPublishedError("producer queue is full") from exc
        self.sink.flush(self.timeout_s)
        if outcome != [None]:
            detail = outcome[0] if outcome else f"no ack within {self.timeout_s:g}s"
            raise GapNotPublishedError(f"feed gap not acknowledged: {detail}")
        GAPS_PUBLISHED.labels(cause).inc()
        log.warning(
            "event=feed_gap cause=%s started_at=%s ended_at=%s feed_gap_s=%s",
            cause,
            event["started_at"],
            event["ended_at"],
            event["gap_s"],
        )
