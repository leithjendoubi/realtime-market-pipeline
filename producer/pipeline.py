"""Per-message flow: raw WebSocket message -> validate -> DLQ / dedupe -> Kafka.

`Pipeline.handle` is the single entry point for every received message, live or injected
(scripts/inject.py). It never raises: one bad message must never stop ingestion.
"""

from __future__ import annotations

import datetime as dt
import logging
import time
from collections.abc import Callable

from jsonschema import Draft202012Validator
from prometheus_client import Counter

from producer.dedupe import RecentIds
from producer.kafka_producer import TradePublisher
from producer.normalise import INTERNAL_ERROR, Rejected, process_raw

log = logging.getLogger("producer.pipeline")

MESSAGES = Counter("producer_ws_messages_total", "WebSocket messages received", ["channel"])
TRADES_RECEIVED = Counter(
    "producer_trades_received_total", "Valid trades received (before dedupe)", ["product_id"]
)
DUPLICATES = Counter(
    "producer_duplicates_dropped_total",
    "Trades dropped because their trade_id was already produced",
    ["product_id"],
)
DLQ_ROUTED = Counter("producer_dlq_routed_total", "Messages routed to the DLQ", ["reason"])


class Pipeline:
    def __init__(
        self,
        validator: Draft202012Validator,
        publisher: TradePublisher,
        recent_ids: RecentIds,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.validator = validator
        self.publisher = publisher
        self.recent_ids = recent_ids
        self._clock = clock
        self.last_trade_at: float | None = None
        self.produced = 0
        self.duplicates = 0
        self.dlq = 0

    def handle(self, raw: str | bytes, received_at: dt.datetime, source: str = "ws") -> None:
        try:
            self._handle(raw, received_at, source)
        except Exception as exc:  # last line of defence: never let one message kill the loop
            log.exception("event=internal_error error=%s", exc)
            payload = raw if isinstance(raw, bytes) else raw.encode("utf-8", errors="replace")
            self._dlq(Rejected(INTERNAL_ERROR, f"{type(exc).__name__}: {exc}", payload), source)

    def _dlq(self, rejected: Rejected, source: str) -> None:
        self.dlq += 1
        DLQ_ROUTED.labels(rejected.reason).inc()
        log.warning("event=dlq reason=%s", rejected.header)
        self.publisher.publish_dlq(rejected, source=source)

    def _handle(self, raw: str | bytes, received_at: dt.datetime, source: str) -> None:
        result = process_raw(raw, received_at, self.validator)
        MESSAGES.labels(result.channel or "unknown").inc()
        if result.channel is None and not result.rejects:
            text = raw if isinstance(raw, str) else raw[:300].decode("utf-8", errors="replace")
            log.warning("event=unknown_message sample=%s", text[:300])
        for rejected in result.rejects:
            self._dlq(rejected, source)
        for event in result.events:
            product_id, trade_id = event["product_id"], event["trade_id"]
            TRADES_RECEIVED.labels(product_id).inc()
            if self.recent_ids.seen(product_id, trade_id):
                self.duplicates += 1
                DUPLICATES.labels(product_id).inc()
                continue
            self.publisher.publish_trade(event)
            self.produced += 1
            self.last_trade_at = self._clock()
        self.publisher.poll(0)  # serve delivery callbacks without blocking

    def seconds_since_last_trade(self) -> float:
        if self.last_trade_at is None:
            return float("nan")
        return self._clock() - self.last_trade_at
