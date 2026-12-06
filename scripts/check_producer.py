"""M2 gate checks for the running producer. Prints evidence; exits 1 if any check fails.

    uv run python -m scripts.check_producer [--wait 20]

1. end offsets of market.trades.v1 grow over `--wait` seconds;
2. the tail of every partition holds keyed TradeEvents, each product always on the same partition,
   and that partition is the murmur2 one (ADR-001);
3. the DLQ holds messages with an error_reason header;
4. the producer's /metrics has the counters, and Prometheus scrapes target `producer` as up.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
import uuid
from collections import defaultdict

from confluent_kafka import Consumer, TopicPartition

from common.settings import Settings, load_settings
from producer.partitioning import partition_for
from scripts.check_stack import check_prometheus, require


def _consumer(s: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap_servers,
            "group.id": f"check-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )


def end_offsets(c: Consumer, topic: str) -> dict[int, int]:
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    return {
        p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in sorted(parts)
    }


def tail(c: Consumer, topic: str, n: int) -> list:
    """Last `n` messages of every partition."""
    assign, ends = [], {}
    for p, high in end_offsets(c, topic).items():
        low = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[0]
        if high > low:
            assign.append(TopicPartition(topic, p, max(low, high - n)))
            ends[p] = high
    if not assign:
        return []
    c.assign(assign)
    out, pending = [], set(ends)
    deadline = time.monotonic() + 30
    while pending and time.monotonic() < deadline:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        out.append(m)
        if m.offset() >= ends[m.partition()] - 1:
            pending.discard(m.partition())
    c.unassign()
    return out


def check_offsets_grow(s: Settings, wait: float) -> str:
    c = _consumer(s)
    try:
        before = end_offsets(c, s.topic_trades)
        time.sleep(wait)
        after = end_offsets(c, s.topic_trades)
    finally:
        c.close()
    print(f"end offsets t0={before}  t0+{wait:.0f}s={after}")
    require(sum(after.values()) > sum(before.values()), "end offsets did not grow")
    return f"+{sum(after.values()) - sum(before.values())} messages in {wait:.0f}s"


def check_keys_and_partitions(s: Settings) -> str:
    c = _consumer(s)
    try:
        msgs = tail(c, s.topic_trades, 300)
        n = len(end_offsets(c, s.topic_trades))
    finally:
        c.close()
    require(msgs, "no messages on the trades topic")
    seen: dict[str, set[int]] = defaultdict(set)
    for m in msgs:
        ev = json.loads(m.value())
        key = m.key().decode()
        require(key == ev["product_id"], f"key {key} != product_id {ev['product_id']}")
        seen[key].add(m.partition())
    for m in msgs[:3]:
        print(
            f"partition={m.partition()} offset={m.offset()} key={m.key().decode()} "
            f"value={m.value().decode()}"
        )
    print(
        f"product -> partitions (last 300/partition): "
        f"{ {k: sorted(v) for k, v in sorted(seen.items())} }"
    )
    for product, parts in seen.items():
        require(len(parts) == 1, f"{product} on several partitions: {parts}")
        require(parts == {partition_for(product, n)}, f"{product} not on murmur2 partition")
    return f"{len(msgs)} keyed messages; every product on exactly one (murmur2) partition"


def check_dlq(s: Settings) -> str:
    c = _consumer(s)
    try:
        msgs = tail(c, s.topic_dlq, 20)
    finally:
        c.close()
    require(msgs, "DLQ is empty")
    for m in msgs[-4:]:
        headers = {k: v.decode() for k, v in (m.headers() or [])}
        print(f"dlq offset={m.offset()} headers={headers} value={m.value()[:100]!r}")
        require("error_reason" in headers, "DLQ message without error_reason header")
    return f"{len(msgs)} DLQ messages with error_reason"


def check_metrics(s: Settings) -> str:
    url = f"http://localhost:{s.producer_metrics_port}/metrics"
    with urllib.request.urlopen(url, timeout=5) as resp:
        text = resp.read().decode()
    wanted = [
        "producer_trades_produced_total",
        "producer_dlq_total",
        "producer_duplicates_dropped_total",
        "producer_reconnects_total",
        "producer_seconds_since_last_trade",
    ]
    lines = [
        ln for ln in text.splitlines() if ln.startswith(tuple(wanted)) and not ln.startswith("#")
    ]
    for ln in lines:
        print(ln)
    for w in wanted:
        require(any(ln.startswith(w) for ln in lines), f"metric {w} missing")
    return "producer counters exposed"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=20)
    args = parser.parse_args()
    s = load_settings()
    checks = [
        ("offsets grow", lambda: check_offsets_grow(s, args.wait)),
        ("keys and partitions", lambda: check_keys_and_partitions(s)),
        ("dlq", lambda: check_dlq(s)),
        ("producer metrics", lambda: check_metrics(s)),
        ("prometheus target", lambda: check_prometheus(s, ("kafka-exporter", "producer"))),
    ]
    failed = 0
    for name, fn in checks:
        print(f"\n== {name}")
        try:
            print(f"PASS {name}: {fn()}")
        except Exception as exc:
            failed += 1
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
