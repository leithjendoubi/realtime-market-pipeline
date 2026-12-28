"""Count trades that never reached Kafka, from holes in Coinbase's consecutive trade ids.

    uv run python -m scripts.trade_holes --from 2026-12-28T03:22:00Z --to 2026-12-28T03:35:00Z

Reads market.trades.v1 between two message times with a throwaway consumer group and no commits.
Injected `drill-` trades are ignored. Only works while the messages are still on the topic (7 days).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from collections import defaultdict
from itertools import pairwise

from confluent_kafka import Consumer, TopicPartition

from common.settings import load_settings
from scripts.measure import parse_ts


def holes(trades: dict[int, str]) -> list[tuple[int, str, str]]:
    """(missing ids, event_time before, event_time after) for every hole."""
    ids = sorted(trades)
    return [(b - a - 1, trades[a], trades[b]) for a, b in pairwise(ids) if b - a > 1]


def read(start: dt.datetime, end: dt.datetime) -> dict[str, dict[int, str]]:
    s = load_settings()
    consumer = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap_servers,
            "group.id": "trade-holes",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
        }
    )
    found: dict[str, dict[int, str]] = defaultdict(dict)
    try:
        meta = consumer.list_topics(s.topic_trades, timeout=10).topics[s.topic_trades]

        def offsets(at: dt.datetime) -> dict[int, int]:
            ms = int(at.timestamp() * 1000)
            asked = [TopicPartition(s.topic_trades, p, ms) for p in meta.partitions]
            return {tp.partition: tp.offset for tp in consumer.offsets_for_times(asked, 10)}

        first, last = offsets(start), offsets(end)
        for p, offset in first.items():
            low, high = consumer.get_watermark_offsets(TopicPartition(s.topic_trades, p), 10)
            stop = last[p] if last[p] >= 0 else high
            if offset < 0 or offset >= stop:
                continue
            consumer.assign([TopicPartition(s.topic_trades, p, max(offset, low))])
            while True:
                msg = consumer.poll(10)
                if msg is None:
                    raise RuntimeError(f"partition {p}: no message within 10 s before {stop}")
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                trade = json.loads(msg.value())
                if not trade["trade_id"].startswith("drill-"):
                    found[trade["product_id"]][int(trade["trade_id"])] = trade["event_time"]
                if msg.offset() >= stop - 1:
                    break
    finally:
        consumer.close()
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=parse_ts, required=True)
    parser.add_argument("--to", dest="end", type=parse_ts, required=True)
    args = parser.parse_args()
    for product, trades in sorted(read(args.start, args.end).items()):
        found = holes(trades)
        print(f"{product}: {len(trades)} trades on the topic, {sum(h[0] for h in found)} missing")
        for missing, before, after in found:
            print(f"   {missing} missing between {before} and {after}")


if __name__ == "__main__":
    main()
