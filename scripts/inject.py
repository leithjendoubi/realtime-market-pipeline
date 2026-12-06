"""Inject test input for the failure drills (T3, T4). Runs on the host against localhost:29092.

uv run python -m scripts.inject malformed [--count 3]
    Sends malformed *raw* WebSocket messages through the producer's own Pipeline (same
    validation and DLQ code path as live input), so they land in market.trades.dlq with an
    error_reason header. Kinds: invalid JSON, non-positive price, unknown product, missing field.

uv run python -m scripts.inject late --delay 20 --delay 300 [--product BTC-USD] [--price P]
    Sends valid-but-late TradeEvents straight to market.trades.v1 (key = product_id), with
    event_time = now - delay, a realistic price (latest trade on the topic unless --price),
    a tiny size and trade ids prefixed `drill-`, so they are easy to find and barely move
    candles. Prints every event sent.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import uuid

from common.settings import Settings, load_settings
from producer.dedupe import RecentIds
from producer.kafka_producer import TradePublisher, make_confluent_sink
from producer.normalise import build_validator, format_utc
from producer.partitioning import partition_for
from producer.pipeline import Pipeline

LATE_SIZE = "0.00000001"


def malformed_messages(products: tuple[str, ...]) -> list[tuple[str, str]]:
    """(kind, raw message) pairs; each one fails validation in a different way."""
    now = format_utc(dt.datetime.now(dt.UTC))
    base = {
        "product_id": products[0],
        "trade_id": "1",
        "price": "100.5",
        "size": "0.1",
        "time": now,
        "side": "BUY",
    }

    def wrap(trade: dict) -> str:
        return json.dumps(
            {
                "channel": "market_trades",
                "timestamp": now,
                "sequence_num": 0,
                "events": [{"type": "update", "trades": [trade]}],
            }
        )

    return [
        ("invalid_json", '{"channel":"market_trades","events":[{"type":"update","trades":[{'),
        ("non_positive_price", wrap({**base, "price": "-1"})),
        ("unknown_product", wrap({**base, "product_id": "DRILL-USD"})),
        ("missing_field", wrap({k: v for k, v in base.items() if k != "size"})),
    ]


def latest_price(s: Settings, product: str) -> str | None:
    """Price of the most recent trade of `product` on the trades topic (searches the tail)."""
    from confluent_kafka import Consumer, TopicPartition

    meta_consumer = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap_servers,
            "group.id": f"inject-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    try:
        n = len(
            meta_consumer.list_topics(s.topic_trades, timeout=10).topics[s.topic_trades].partitions
        )
        p = partition_for(product, n)
        low, high = meta_consumer.get_watermark_offsets(
            TopicPartition(s.topic_trades, p), timeout=10
        )
        if high <= low:
            return None
        meta_consumer.assign([TopicPartition(s.topic_trades, p, max(low, high - 500))])
        price = None
        while True:
            msg = meta_consumer.poll(5.0)
            if msg is None or msg.error():
                break
            try:
                ev = json.loads(msg.value())
            except ValueError:
                ev = {}
            if ev.get("product_id") == product and not str(ev.get("trade_id", "")).startswith(
                "drill-"
            ):
                price = ev["price"]
            if msg.offset() >= high - 1:
                break
        return price
    finally:
        meta_consumer.close()


def cmd_malformed(s: Settings, count: int) -> int:
    publisher = TradePublisher(
        make_confluent_sink(s.kafka_bootstrap_servers), s.topic_trades, s.topic_dlq
    )
    pipeline = Pipeline(build_validator(s.products), publisher, RecentIds())
    sent = 0
    for _ in range(count):
        for kind, raw in malformed_messages(s.products):
            pipeline.handle(raw, dt.datetime.now(dt.UTC), source="inject")
            print(f"injected kind={kind} raw={raw[:120]}")
            sent += 1
    left = publisher.flush(30)
    print(
        f"malformed sent={sent} routed_to_dlq={pipeline.dlq} produced_as_trades="
        f"{pipeline.produced} delivered_failed={publisher.failed} unflushed={left}"
    )
    return 0 if pipeline.dlq == sent and publisher.failed == 0 and left == 0 else 1


def late_event(product: str, price: str, delay_s: float, now: dt.datetime) -> dict:
    return {
        "schema_version": 1,
        "trade_id": f"drill-{int(now.timestamp())}-{int(delay_s)}s-{uuid.uuid4().hex[:6]}",
        "product_id": product,
        "price": price,
        "size": LATE_SIZE,
        "side": "BUY",
        "event_time": format_utc(now - dt.timedelta(seconds=delay_s)),
        "ingest_time": format_utc(now),
    }


def cmd_late(s: Settings, product: str, price: str | None, delays: list[float]) -> int:
    if product not in s.products:
        print(f"unknown product {product}; PRODUCTS={s.products}", file=sys.stderr)
        return 2
    price = price or latest_price(s, product)
    if price is None:
        print("no recent trade found to take a realistic price from; pass --price", file=sys.stderr)
        return 2
    publisher = TradePublisher(
        make_confluent_sink(s.kafka_bootstrap_servers), s.topic_trades, s.topic_dlq
    )
    now = dt.datetime.now(dt.UTC)
    for delay in delays:
        event = late_event(product, price, delay, now)
        publisher.publish_trade(event)
        print(f"late delay_s={delay:g} event={json.dumps(event)}")
    left = publisher.flush(30)
    print(
        f"late sent={len(delays)} delivered={publisher.delivered} failed={publisher.failed} "
        f"unflushed={left}"
    )
    return 0 if publisher.delivered == len(delays) else 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    m = sub.add_parser("malformed")
    m.add_argument("--count", type=int, default=1, help="rounds of the 4 malformed kinds")
    late = sub.add_parser("late")
    late.add_argument(
        "--delay", type=float, action="append", required=True, help="seconds late (repeatable)"
    )
    late.add_argument("--product", default=None)
    late.add_argument("--price", default=None)
    args = parser.parse_args()
    s = load_settings()
    if args.cmd == "malformed":
        sys.exit(cmd_malformed(s, args.count))
    sys.exit(cmd_late(s, args.product or s.products[0], args.price, args.delay))


if __name__ == "__main__":
    main()
