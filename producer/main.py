"""Producer entry point: Coinbase WebSocket -> validate -> dedupe -> Kafka (FR-01..03).

    python -m producer.main            # in Compose: make producer

Shutdown (SIGTERM from `docker compose stop`, or Ctrl+C) stops reading the socket and flushes
every queued message to Kafka before exiting, so a clean stop loses nothing that was received.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
import time

from prometheus_client import Gauge, start_http_server

from common.settings import Settings, load_settings
from producer.dedupe import RecentIds
from producer.kafka_producer import DLQ, PRODUCED, TradePublisher, make_confluent_sink
from producer.normalise import (
    BAD_EVENT_TIME,
    INTERNAL_ERROR,
    INVALID_JSON,
    MISSING_FIELD,
    SCHEMA_VIOLATION,
    UNEXPECTED_SHAPE,
    UNKNOWN_PRODUCT,
    build_validator,
)
from producer.pipeline import DUPLICATES, Pipeline
from producer.warmup import warm_from_kafka
from producer.ws_client import Backoff, WsClient

log = logging.getLogger("producer.main")

SECONDS_SINCE_LAST_TRADE = Gauge(
    "producer_seconds_since_last_trade", "Seconds since the last trade was produced"
)
WARMUP_IDS = Gauge("producer_dedupe_warmup_ids", "Trade ids loaded from Kafka at start-up")


def configure_logging() -> None:
    """key=value logs with UTC timestamps."""
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stdout,
        format="ts=%(asctime)s.%(msecs)03dZ level=%(levelname)s logger=%(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def init_metric_labels(s: Settings) -> None:
    """Expose zero-valued series up front so dashboards show 0, not 'no data'."""
    for p in s.products:
        PRODUCED.labels(p)
        DUPLICATES.labels(p)
    for reason in (
        INVALID_JSON,
        UNEXPECTED_SHAPE,
        MISSING_FIELD,
        UNKNOWN_PRODUCT,
        BAD_EVENT_TIME,
        SCHEMA_VIOLATION,
        INTERNAL_ERROR,
    ):
        DLQ.labels(reason)


async def run(s: Settings, pipeline: Pipeline) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # not available on Windows
            loop.add_signal_handler(sig, stop.set)

    client = WsClient(
        s.coinbase_ws_url,
        s.products,
        pipeline.handle,
        stale_after_s=s.ws_stale_after_s,
        backoff=Backoff(s.backoff_base_s, s.backoff_max_s),
    )

    async def poll_loop() -> None:  # serve delivery callbacks even when the feed is quiet
        while True:
            pipeline.publisher.poll(0)
            await asyncio.sleep(0.5)

    tasks = [
        asyncio.create_task(client.run(), name="ws"),
        asyncio.create_task(poll_loop(), name="poll"),
    ]
    stopper = asyncio.create_task(stop.wait(), name="stop")
    done, _ = await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
    log.info("event=stopping reason=%s", "signal" if stopper in done else "task_ended")
    for t in [*tasks, stopper]:
        t.cancel()
    await asyncio.gather(*tasks, stopper, return_exceptions=True)


def main() -> None:
    configure_logging()
    s = load_settings()
    log.info(
        "event=start products=%s kafka=%s topic=%s dlq=%s",
        ",".join(s.products),
        s.kafka_bootstrap_servers,
        s.topic_trades,
        s.topic_dlq,
    )
    start_http_server(s.producer_metrics_port)
    init_metric_labels(s)

    recent = RecentIds(s.dedupe_cache_size)
    try:
        warmed = warm_from_kafka(
            s.kafka_bootstrap_servers, s.topic_trades, recent, s.dedupe_warmup_records
        )
        WARMUP_IDS.set(warmed)
        log.info("event=dedupe_warmup ids=%d per_partition=%d", warmed, s.dedupe_warmup_records)
    except Exception as exc:  # start anyway; duplicates are then possible for one snapshot
        log.error("event=dedupe_warmup_failed error=%s", exc)

    publisher = TradePublisher(
        make_confluent_sink(s.kafka_bootstrap_servers), s.topic_trades, s.topic_dlq
    )
    pipeline = Pipeline(build_validator(s.products), publisher, recent)
    SECONDS_SINCE_LAST_TRADE.set_function(pipeline.seconds_since_last_trade)

    try:
        asyncio.run(run(s, pipeline))
    except KeyboardInterrupt:
        pass
    finally:
        remaining = publisher.flush(30)
        log.info(
            "event=stopped produced=%d duplicates=%d dlq=%d delivered=%d failed=%d unflushed=%d",
            pipeline.produced,
            pipeline.duplicates,
            pipeline.dlq,
            publisher.delivered,
            publisher.failed,
            remaining,
        )


if __name__ == "__main__":
    main()
