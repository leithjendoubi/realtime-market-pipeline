"""Integration (spec §7): fixture -> Kafka -> candles_1m query (availableNow) -> TimescaleDB.

Runs in the Spark image against the Compose stack (make up; make test). Uses a throwaway topic,
checkpoint and table, so it never touches the live pipeline's data.
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import uuid
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

pytest.importorskip("pyspark", reason="runs in the Spark image: make test")

from common.settings import load_settings
from producer.kafka_producer import TradePublisher, make_confluent_sink
from producer.normalise import build_validator, process_raw
from streaming.jobs import candles_1m

pytestmark = pytest.mark.integration

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "coinbase_market_trades.jsonl"
INGEST = dt.datetime(2026, 12, 6, 13, 0, tzinfo=dt.UTC)
COLUMNS = [
    "product_id",
    "bucket_start",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "trade_count",
    "last_event_time",
    "last_ingest_time",
]


def fixture_events(products) -> list[dict]:
    validator = build_validator(products)
    events, seen = [], set()
    for line in FIXTURE.read_text(encoding="utf-8").splitlines():
        for e in process_raw(line, INGEST, validator).events:
            key = (e["product_id"], e["trade_id"])
            if key not in seen:  # the producer's dedupe; the fixture has no duplicates anyway
                seen.add(key)
                events.append(e)
    return events


def expected_candles(events: list[dict]) -> dict[tuple, dict]:
    """Independent pure-Python reference implementation of spec §5's candle definitions."""
    ctx = decimal.Context(prec=80)
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for e in events:
        t = dt.datetime.fromisoformat(e["event_time"].replace("Z", "+00:00"))
        groups[(e["product_id"], t.replace(second=0, microsecond=0))].append({**e, "t": t})
    out = {}
    for key, rows in groups.items():
        order = sorted(rows, key=lambda r: (r["t"], len(r["trade_id"]), r["trade_id"]))
        prices = [Decimal(r["price"]) for r in rows]
        volume = sum((Decimal(r["size"]) for r in rows), Decimal(0))
        notional = sum(
            (ctx.multiply(Decimal(r["price"]), Decimal(r["size"])) for r in rows), Decimal(0)
        )
        out[key] = {
            "open": Decimal(order[0]["price"]),
            "high": max(prices),
            "low": min(prices),
            "close": Decimal(order[-1]["price"]),
            "volume": volume,
            "vwap": ctx.divide(notional, volume).quantize(Decimal("1e-10"), decimal.ROUND_HALF_UP),
            "trade_count": len(rows),
            "last_event_time": max(r["t"] for r in rows),
            "last_ingest_time": INGEST,
        }
    return out


@pytest.fixture
def scratch(tmp_path):
    from confluent_kafka.admin import AdminClient, NewTopic

    s = load_settings()
    suffix = uuid.uuid4().hex[:8]
    topic, table = f"it.trades.{suffix}", f"it_candles_{suffix}"
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap_servers})
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(30)
    with psycopg.connect(s.postgres_dsn, autocommit=True) as conn:
        conn.execute(f"create table {table} (like candles_1m including all)")
    try:
        yield s, topic, table, tmp_path
    finally:
        admin.delete_topics([topic])[topic].result(30)
        with psycopg.connect(s.postgres_dsn, autocommit=True) as conn:
            conn.execute(f"drop table if exists {table}")


def read_table(s, table: str) -> dict[tuple, dict]:
    with psycopg.connect(s.postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute(f"select {', '.join(COLUMNS)} from {table}")
        rows = cur.fetchall()
    out = {}
    for r in rows:
        d = dict(zip(COLUMNS, r, strict=True))
        out[(d.pop("product_id"), d.pop("bucket_start"))] = d
    return out


def run_once(spark, s, topic: str, table: str, checkpoint: Path) -> None:
    q = candles_1m.start(
        spark,
        s,
        topic=topic,
        checkpoint=str(checkpoint),
        table=table,
        available_now=True,
        query_name=f"it_{uuid.uuid4().hex[:6]}",
        alerts=False,  # alert rules have their own integration test (test_alerts.py)
    )
    q.awaitTermination(600)
    assert q.exception() is None


def test_fixture_candles_land_in_timescale_exactly_and_idempotently(spark, scratch) -> None:
    s, topic, table, tmp = scratch
    events = fixture_events(s.products)
    publisher = TradePublisher(make_confluent_sink(s.kafka_bootstrap_servers), topic, "unused")
    for e in events:
        publisher.publish_trade(e)
    assert publisher.flush(60) == 0
    assert publisher.delivered == len(events) == 16_813

    expected = expected_candles(events)
    run_once(spark, s, topic, table, tmp / "chk1")
    first = read_table(s, table)
    assert set(first) == set(expected)
    mismatches = {k: (first[k], expected[k]) for k in expected if first[k] != expected[k]}
    assert not mismatches, list(mismatches.items())[:2]

    # Re-process everything from scratch (fresh checkpoint = every batch re-run): the upsert
    # must leave exactly the same rows, no duplicates.
    run_once(spark, s, topic, table, tmp / "chk2")
    assert read_table(s, table) == first
    with psycopg.connect(s.postgres_dsn) as conn:
        dupes = conn.execute(
            f"select count(*) from (select 1 from {table} group by product_id, bucket_start "
            "having count(*) > 1) d"
        ).fetchone()
    assert dupes == (0,)
    print(json.dumps({"events": len(events), "candles": len(first)}))
