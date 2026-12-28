"""Price checker against real TimescaleDB, on throwaway tables with fake Kafka. Needs `make up`."""

from __future__ import annotations

import datetime as dt
import json
import uuid
from decimal import Decimal

import psycopg
import pytest

from common.settings import load_settings
from tests.unit.conftest import FakeSink
from treasury import store
from treasury.checker import Checker
from treasury.contracts import FeedGap, Sale, sale_validator
from treasury.kafka import DeliveryError, Record, Sender
from treasury.store import Tables

pytestmark = pytest.mark.integration

T0 = dt.datetime(2026, 12, 28, 10, 0, tzinfo=dt.UTC)


def at(seconds: float) -> dt.datetime:
    return T0 + dt.timedelta(seconds=seconds)


class FakeSales:
    def __init__(self) -> None:
        self.batches: list[list[Record]] = []
        self.commits = 0

    def poll(self) -> list[Record]:
        return self.batches.pop(0) if self.batches else []

    def commit(self) -> None:
        self.commits += 1


class FakeGaps:
    def __init__(self) -> None:
        self.queued: list[FeedGap] = []
        self.on_read = lambda: None

    def read_to_end(self) -> list[FeedGap]:
        self.on_read()
        out, self.queued = self.queued, []
        return out


class Env:
    def __init__(self, conn: psycopg.Connection, tables: Tables) -> None:
        self.conn, self.tables = conn, tables
        self.sales, self.gaps, self.sink = FakeSales(), FakeGaps(), FakeSink()
        self.checker = Checker(
            conn,
            self.sales,
            self.gaps,
            Sender(self.sink),
            sale_validator(("BTC-USD", "ETH-USD")),
            topic_dlq="dlq",
            topic_alerts="alerts",
            limit_bps=Decimal("25"),
            min_trades=5,
            tables=tables,
        )

    def candle(self, minute: int, vwap: str = "100000", trades: int = 50, last_s: int = 59) -> None:
        start = at(minute * 60)
        v = Decimal(vwap)
        self.conn.execute(
            f"insert into {self.tables.candles} (product_id, bucket_start, open, high, low, close,"
            " volume, vwap, trade_count, last_event_time, last_ingest_time)"
            " values ('BTC-USD', %s, %s, %s, %s, %s, 1, %s, %s, %s, %s)",
            (start, v, v + 100, v - 100, v, v, trades, *[start + dt.timedelta(seconds=last_s)] * 2),
        )

    def send(self, *events: dict | bytes) -> None:
        self.sales.batches.append(
            [Record(e if isinstance(e, bytes) else json.dumps(e).encode()) for e in events]
        )

    def rows(self) -> dict[str, tuple]:
        got = self.conn.execute(
            f"select sale_id, status, reason, loss_bps from {self.tables.checks}"
        ).fetchall()
        return {r[0]: r[1:] for r in got}

    def count(self, table: str) -> int:
        return self.conn.execute(f"select count(*) from {table}").fetchone()[0]


@pytest.fixture
def env():
    suffix = uuid.uuid4().hex[:8]
    t = Tables(*(f"it_{n}_{suffix}" for n in ("candles", "sales", "checks", "gaps")))
    live = Tables()
    with psycopg.connect(load_settings().postgres_dsn, autocommit=True) as conn:
        for name in ("candles", "sales", "checks", "gaps"):
            conn.execute(
                f"create table {getattr(t, name)} (like {getattr(live, name)} including all)"
            )
        try:
            yield Env(conn, t)
        finally:
            for name in ("candles", "sales", "checks", "gaps"):
                conn.execute(f"drop table if exists {getattr(t, name)}")


def event(sale_id: str, seconds: float, price: str = "99990", quantity: str = "0.5") -> dict:
    return Sale(
        sale_id,
        "demo-broker",
        "BTC-USD",
        Decimal(quantity),
        Decimal(price),
        at(seconds),
        "synthetic",
    ).to_event()


def test_open_minute_gets_no_verdict_until_it_is_final(env: Env) -> None:
    env.candle(0)
    env.candle(1, last_s=29)  # newest trade 10:01:29 -> cutoff 10:00:59: minute 0 is still open
    env.send(event("a", 30, "99700"))
    env.checker.cycle()
    assert env.rows() == {}
    assert store.pending_stats(env.conn, env.tables) == (1, at(30))
    assert env.sales.commits == 1  # the sale itself is stored, so its offset can move

    # One more second of market data makes minute 0 final. No new sale arrives.
    env.conn.execute(
        f"update {env.tables.candles} set last_event_time = %s where bucket_start = %s",
        (at(90), at(60)),
    )
    env.checker.cycle()
    assert env.rows() == {"a": ("bad_price", None, Decimal("30.0000"))}
    [alert] = env.sink.on("alerts")
    assert alert.key == b"a"
    assert (alert.json["loss_bps"], alert.json["loss_usd"]) == ("30.0000", "150.00000000")
    assert alert.json["data_label"] == "synthetic"


def test_running_a_batch_again_adds_nothing(env: Env) -> None:
    env.candle(0)
    env.candle(2)
    batch = [event("bad", 10, "99000"), event("ok", 20)]
    env.send(*batch)
    env.checker.cycle()
    before = env.conn.execute(f"select * from {env.tables.checks} order by 1").fetchall()
    assert len(before) == 2
    env.send(*batch)  # as after a crash between the database commit and the offset commit
    assert not env.checker.cycle()
    assert env.conn.execute(f"select * from {env.tables.checks} order by 1").fetchall() == before
    assert env.count(env.tables.sales) == 2
    assert len(env.sink.on("alerts")) == 1  # nothing new, so nothing is published again
    assert env.sink.on("dlq") == []


def test_failed_alert_publish_rolls_the_verdict_back(env: Env) -> None:
    env.candle(0)
    env.candle(2)
    env.send(event("bad", 10, "99000"), event("ok", 20))
    env.sink.fail_with = "broker down"
    with pytest.raises(DeliveryError):
        env.checker.cycle()
    assert env.rows() == {}
    assert env.count(env.tables.sales) == 0
    assert env.sales.commits == 0

    env.sink.fail_with = None  # Kafka is back and re-delivers the uncommitted batch
    env.send(event("bad", 10, "99000"), event("ok", 20))
    env.checker.cycle()
    assert {k: v[0] for k, v in env.rows().items()} == {"bad": "bad_price", "ok": "fair"}
    assert env.sales.commits == 1


def test_conflicting_duplicate_goes_to_the_dlq_and_the_first_version_stays(env: Env) -> None:
    env.candle(0)
    env.candle(2)
    env.send(event("a", 10, "99990"), event("a", 10, "50000"), event("a", 10, "99990.00"))
    env.checker.cycle()
    [dlq] = env.sink.on("dlq")
    assert dlq.headers["error_reason"].startswith(b"conflicting_duplicate")
    assert dlq.json["price"] == "50000"
    assert env.rows()["a"][0] == "fair"
    assert env.count(env.tables.sales) == 1


def test_invalid_sales_go_to_the_dlq_and_the_rest_is_judged(env: Env) -> None:
    env.candle(0)
    env.candle(2)
    env.send(b"{not json", {**event("x", 10), "price": "-1"}, event("ok", 20))
    env.checker.cycle()
    reasons = [m.headers["error_reason"].split(b":")[0] for m in env.sink.on("dlq")]
    assert reasons == [b"invalid_json", b"schema_violation"]
    assert set(env.rows()) == {"ok"}


def test_every_unverifiable_reason(env: Env) -> None:
    env.candle(0)
    env.candle(1, trades=4)
    env.candle(3)
    env.candle(5)
    env.gaps.queued = [FeedGap(at(170), at(190), Decimal(20), "reconnect")]  # minutes 2 and 3
    env.send(*(event(f"m{m}", m * 60 + 5, "90000") for m in range(4)))
    env.checker.cycle()
    assert {k: v[:2] for k, v in env.rows().items()} == {
        "m0": ("bad_price", None),
        "m1": ("unverifiable", "thin_market"),
        "m2": ("unverifiable", "feed_gap"),  # there is no candle either: the gap comes first
        "m3": ("unverifiable", "feed_gap"),
    }


def test_cutoff_is_read_before_the_gaps(env: Env) -> None:
    """Market data that lands while the gaps are read must not be judged in this cycle: its gap
    may have been published after the read."""
    env.candle(0, last_s=20)
    env.send(event("a", 10, "99000"))
    env.gaps.on_read = lambda: env.candle(2)  # would make minute 0 final if it were read again
    env.checker.cycle()
    assert env.rows() == {}
    env.gaps.on_read = lambda: None
    env.gaps.queued = [FeedGap(at(20), at(125), Decimal(105), "restart")]
    env.checker.cycle()
    assert env.rows()["a"][:2] == ("unverifiable", "feed_gap")


def test_no_market_data_at_all_keeps_sales_pending(env: Env) -> None:
    env.send(event("a", 10))
    env.checker.cycle()
    assert env.rows() == {}
    assert store.pending_stats(env.conn, env.tables).count == 1


def test_stored_verdicts_recheck_without_differences(env: Env) -> None:
    from treasury.recheck import recheck_rows

    env.candle(0, vwap="87654.3210987654")
    env.candle(1, trades=2)
    env.candle(3)
    env.send(event("a", 10, "87600.1234567891", "0.12345678"), event("b", 70), event("c", 125))
    env.checker.cycle()
    rows = store.judged_between(env.conn, env.tables, at(0), at(180))
    assert len(rows) == 3
    assert recheck_rows(rows, [], 5) == []
