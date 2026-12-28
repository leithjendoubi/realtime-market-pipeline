"""Synthetic sales of the fictional company Acme Payments GmbH (nothing here is a real sale).

    python -m treasury.generator            # Compose service sales-generator

Every SALES_INTERVAL_S seconds the "broker" sells some crypto for USD, at the latest real market
price minus a small spread. A share of the sales (SALES_BAD_RATE) is planted with a clearly worse
price. Which ones is written to ops.planted_sales, the answer key, BEFORE the sale is published.
The event itself never says it, and the checker never reads the answer key.

The company does not stop selling because our market feed is down: without new trades, sales go on
at the last known price (drill T8 depends on it).
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import random
import signal
import threading
import time
import uuid
from decimal import ROUND_HALF_UP, Decimal
from typing import NamedTuple

import psycopg
from prometheus_client import Counter, Gauge, start_http_server

from common.logs import configure_logging
from common.settings import Settings, load_settings
from treasury.contracts import Sale
from treasury.kafka import Sender, make_sink

log = logging.getLogger("treasury.generator")

BROKER_ID = "demo-broker"
DATA_LABEL = "synthetic"
DRILL_PREFIX = "drill-"
TAIL_RECORDS = 5_000  # per partition at start-up: ETH-USD and SOL-USD share one

# Ranges as integers, so the random numbers become exact decimals.
NORMAL_CENTI_BPS = (0, 500)  # 0.00 to 5.00 bps below the market
PLANTED_CENTI_BPS = (6_000, 15_000)  # 60.00 to 150.00 bps below the market
SIZE_CENTS = (50_000, 2_000_000)  # 500.00 to 20,000.00 USD
_PRICE_STEP = Decimal("0.0000000001")
_QUANTITY_STEP = Decimal("0.00000001")

GENERATED = Counter("sales_generated_total", "Synthetic sales published", ["product_id"])
PRICE_AGE = Gauge("sales_market_price_age_seconds", "Age of the newest market price in use")


class MarketPrice(NamedTuple):
    event_time: str  # fixed-width UTC text: sorts like the time itself
    price: Decimal


class PlantedSale(NamedTuple):
    sale: Sale
    planted_bad: bool
    bps: Decimal


def update_latest(latest: dict[str, MarketPrice], value: bytes | None) -> None:
    """Keep the newest price per product by exchange time; skip drill trades and garbage."""
    try:
        event = json.loads(value or b"")
        if str(event["trade_id"]).startswith(DRILL_PREFIX):
            return
        product, new = (
            event["product_id"],
            MarketPrice(event["event_time"], Decimal(event["price"])),
        )
    except (ValueError, KeyError, TypeError, ArithmeticError):
        return
    if product not in latest or new.event_time >= latest[product].event_time:
        latest[product] = new


def make_sale(
    rng: random.Random,
    product_id: str,
    market_price: Decimal,
    planted_bad: bool,
    now: dt.datetime,
) -> PlantedSale:
    bps = Decimal(rng.randint(*(PLANTED_CENTI_BPS if planted_bad else NORMAL_CENTI_BPS))) / 100
    price = (market_price * (1 - bps / 10_000)).quantize(_PRICE_STEP, ROUND_HALF_UP)
    usd = Decimal(rng.randint(*SIZE_CENTS)) / 100
    sale = Sale(
        sale_id=f"sale-{int(now.timestamp() * 1000)}-{uuid.uuid4().hex[:8]}",
        broker_id=BROKER_ID,
        product_id=product_id,
        quantity=(usd / price).quantize(_QUANTITY_STEP, ROUND_HALF_UP),
        price=price,
        executed_at=now,
        data_label=DATA_LABEL,
    )
    return PlantedSale(sale, planted_bad, bps)


def publish(conn: psycopg.Connection, sender: Sender, topic: str, planted: PlantedSale) -> None:
    """Answer key first, then the sale: no sale can exist without its row in the answer key."""
    sale = planted.sale
    conn.execute(
        "insert into ops.planted_sales (sale_id, planted_bad, planted_bps) values (%s, %s, %s)",
        (sale.sale_id, planted.planted_bad, planted.bps),
    )
    value = json.dumps(sale.to_event(), separators=(",", ":")).encode()
    sender.send(topic, value, key=sale.sale_id.encode())
    sender.flush()


class MarketFeed:
    """Follows market.trades.v1 with a throwaway consumer group and never commits."""

    def __init__(self, s: Settings) -> None:
        from confluent_kafka import Consumer, TopicPartition

        self.latest: dict[str, MarketPrice] = {}
        self._consumer = Consumer(
            {
                "bootstrap.servers": s.kafka_bootstrap_servers,
                "group.id": f"sales-generator-{uuid.uuid4()}",
                "enable.auto.commit": False,
                "auto.offset.reset": "latest",
            }
        )
        self._topic = s.topic_trades
        self._next: dict[int, int] = {}  # partition -> next offset to read
        meta = self._consumer.list_topics(self._topic, timeout=20)
        for p in meta.topics[self._topic].partitions:
            low, high = self._offsets(p)
            self._next[p] = max(low, high - TAIL_RECORDS)
        self._consumer.assign([TopicPartition(self._topic, p, o) for p, o in self._next.items()])

    def _offsets(self, partition: int) -> tuple[int, int]:
        from confluent_kafka import TopicPartition

        return self._consumer.get_watermark_offsets(
            TopicPartition(self._topic, partition), timeout=20
        )

    def refresh(self, timeout_s: float = 20.0) -> dict[str, MarketPrice]:
        """Read to the current end of the topic. An outage returns the last known prices.

        It must reach the end: a sale at a price from the middle of a backlog would look bad
        although nothing was planted.
        """
        ends = {p: self._offsets(p)[1] for p in self._next}
        deadline = time.monotonic() + timeout_s
        while any(self._next[p] < end for p, end in ends.items()):
            if time.monotonic() > deadline:
                raise TimeoutError(f"{self._topic}: read up to {self._next}, end is {ends}")
            for m in self._consumer.consume(1000, timeout=0.2):
                if m.error():
                    continue
                self._next[m.partition()] = m.offset() + 1
                update_latest(self.latest, m.value())
        return self.latest

    def close(self) -> None:
        self._consumer.close()


def main() -> None:
    configure_logging()
    s = load_settings()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    start_http_server(s.sales_metrics_port)
    for p in s.products:
        GENERATED.labels(p)
    rng = random.Random(s.sales_seed)
    log.info(
        "event=start topic=%s interval_s=%g bad_rate=%g seed=%s data_label=%s",
        s.topic_sales,
        s.sales_interval_s,
        s.sales_bad_rate,
        s.sales_seed,
        DATA_LABEL,
    )
    feed = MarketFeed(s)
    sender = Sender(make_sink(s.kafka_bootstrap_servers, "sales-generator"))
    try:
        with psycopg.connect(s.postgres_dsn, autocommit=True, connect_timeout=10) as conn:
            while not stop.wait(s.sales_interval_s):
                latest = feed.refresh()
                product = rng.choice(s.products)
                planted_bad = rng.random() < s.sales_bad_rate
                if product not in latest:
                    log.warning("event=no_market_price product=%s action=skip", product)
                    continue
                market = latest[product]
                now = dt.datetime.now(dt.UTC)
                age = (now - dt.datetime.fromisoformat(market.event_time)).total_seconds()
                PRICE_AGE.set(age)
                planted = make_sale(rng, product, market.price, planted_bad, now)
                publish(conn, sender, s.topic_sales, planted)
                GENERATED.labels(product).inc()
                sale = planted.sale
                log.info(
                    "event=sale sale_id=%s product=%s quantity=%s price=%s market_price_age_s=%.1f",
                    sale.sale_id,
                    product,
                    sale.quantity,
                    sale.price,
                    age,
                )
    finally:
        feed.close()
        log.info("event=stopped")


if __name__ == "__main__":
    main()
