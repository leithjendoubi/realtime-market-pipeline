"""Feed gaps are acknowledged by Kafka before the next trade is handled (ADR-009)."""

import asyncio
import datetime as dt
import json

import pytest

from producer.gaps import GapNotPublishedError, GapPublisher, gap_event
from producer.warmup import Warmup, newest_ingest_time
from producer.ws_client import WsClient
from tests.unit.test_producer_ws import FakeConnect
from treasury.contracts import feed_gap_validator, parse_feed_gap

pytestmark = pytest.mark.unit

T0 = dt.datetime(2026, 12, 28, 12, 0, tzinfo=dt.UTC)
TOPIC = "market.feed_gaps.v1"


def at(seconds: float) -> dt.datetime:
    return T0 + dt.timedelta(seconds=seconds)


class OrderedSink:
    """Fake Kafka producer that writes produce and ack events into a shared journal."""

    def __init__(self, journal: list, fail_first: int = 0, ack: bool = True) -> None:
        self.journal, self.fail_first, self.ack = journal, fail_first, ack
        self.pending: list = []

    def produce(self, topic, value, key=None, headers=None, on_delivery=None) -> None:
        self.pending.append((topic, json.loads(value), on_delivery))

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = -1) -> int:
        if not self.ack:
            return len(self.pending)
        for topic, value, cb in self.pending:
            err = "broker down" if self.fail_first > 0 else None
            self.fail_first -= 1
            self.journal.append(("nack" if err else "ack", topic, value))
            cb(err, None)
        self.pending = []
        return 0


def run_client(sessions: list, sink: OrderedSink, journal: list, restart_from=None) -> WsClient:
    """Wall clock: +1 s for each message handled, +10 s for each backoff sleep."""
    now = [0.0]

    async def sleep(_s: float) -> None:
        now[0] += 10

    def on_message(raw, _ts) -> None:
        journal.append(("message", raw))
        now[0] += 1

    client = WsClient(
        "wss://x",
        ["BTC-USD"],
        on_message,
        connect=FakeConnect(sessions),
        clock=lambda: now[0],
        sleep=sleep,
        on_gap=GapPublisher(sink, TOPIC).publish,
        restart_from=restart_from,
        utcnow=lambda: at(now[0]),
    )
    asyncio.run(client.run(max_connections=len(sessions)))
    return client


def test_reconnect_gap_is_acknowledged_before_the_next_message() -> None:
    journal: list = []
    run_client([["a", "b"], ["c", "d"]], OrderedSink(journal), journal)
    assert [e[:2] if e[0] == "message" else e[0] for e in journal] == [
        ("message", "a"),
        ("message", "b"),
        "ack",
        ("message", "c"),
        ("message", "d"),
    ]
    # From the last message before the drop ("b" at 1 s) to the first one after it (at 12 s).
    assert journal[2][2] == gap_event(at(1), at(12), "reconnect")


def test_restart_gap_is_acknowledged_before_the_first_message() -> None:
    journal: list = []
    run_client([["a", "b"]], OrderedSink(journal), journal, restart_from=at(-300))
    assert [e[0] for e in journal] == ["ack", "message", "message"]
    assert journal[0][2] == gap_event(at(-300), at(0), "restart")


def test_restart_gap_covers_failed_connection_attempts() -> None:
    journal: list = []
    run_client([OSError("dns"), ["a"]], OrderedSink(journal), journal, restart_from=at(-300))
    assert [e[0] for e in journal] == ["ack", "message"]
    assert journal[0][2] == gap_event(at(-300), at(10), "restart")


def test_no_gap_on_a_first_start_with_an_empty_topic() -> None:
    journal: list = []
    run_client([["a", "b"]], OrderedSink(journal), journal)
    assert [e[0] for e in journal] == ["message", "message"]


def test_unacknowledged_gap_blocks_the_message_and_stays_open() -> None:
    journal: list = []
    client = run_client([["a"], ["lost"], ["b"]], OrderedSink(journal, fail_first=1), journal)
    assert [e[0] for e in journal] == ["message", "nack", "ack", "message"]
    assert ("message", "lost") not in journal
    # The second attempt reports one longer gap that still starts at the last good message.
    assert journal[2][2] == gap_event(at(0), at(21), "reconnect")
    assert client.gaps == [21.0]  # the monotonic metric counts the outage once


def test_long_silence_without_a_disconnect_is_a_gap() -> None:
    """A frozen process wakes up and first reads messages that were buffered before the drop."""
    journal: list = []
    now = [0.0]
    client = WsClient(
        "wss://x",
        ["BTC-USD"],
        lambda raw, _ts: journal.append(("message", raw)),
        stale_after_s=15,
        on_gap=GapPublisher(OrderedSink(journal), TOPIC).publish,
        utcnow=lambda: at(now[0]),
    )
    for seconds, raw in ((0, "a"), (14, "b"), (134, "buffered"), (135, "c")):
        now[0] = seconds
        client._on_raw(raw)
    assert [e[1] if e[0] == "message" else e[0] for e in journal] == [
        "a",
        "b",
        "ack",
        "buffered",
        "c",
    ]
    assert journal[2][2] == gap_event(at(14), at(134), "reconnect")


def test_missing_ack_raises() -> None:
    publisher = GapPublisher(OrderedSink([], ack=False), TOPIC, timeout_s=0)
    with pytest.raises(GapNotPublishedError, match="no ack"):
        publisher.publish(at(0), at(5), "reconnect")


def test_full_queue_raises() -> None:
    class Full(OrderedSink):
        def produce(self, *a, **k) -> None:
            raise BufferError

    with pytest.raises(GapNotPublishedError, match="queue"):
        GapPublisher(Full([]), TOPIC).publish(at(0), at(5), "reconnect")


def test_backwards_clock_publishes_nothing() -> None:
    journal: list = []
    GapPublisher(OrderedSink(journal), TOPIC).publish(at(5), at(0), "restart")
    assert journal == []


def test_gap_event_satisfies_the_contract() -> None:
    event = gap_event(at(0.25), at(130.75), "restart")
    gap = parse_feed_gap(json.dumps(event).encode(), feed_gap_validator())
    assert (gap.started_at, gap.ended_at, gap.cause) == (at(0.25), at(130.75), "restart")
    assert float(gap.gap_s) == 130.5


def _trade(trade_id: str, seconds: float) -> bytes:
    stamp = at(seconds).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return json.dumps({"trade_id": trade_id, "ingest_time": stamp}).encode()


def test_newest_ingest_time_ignores_drill_trades_and_garbage() -> None:
    values = [_trade("1", 5), _trade("2", 3), _trade("drill-1-20s-ab", 99), b"{", None, b"[]"]
    assert newest_ingest_time(values) == at(5)
    assert newest_ingest_time([_trade("drill-1-20s-ab", 99)]) is None


def test_gap_unknown_only_when_records_exist_without_a_time() -> None:
    assert not Warmup(topic_empty=True).gap_unknown
    assert not Warmup(5, at(0)).gap_unknown
    assert Warmup(5, None).gap_unknown
    assert Warmup().gap_unknown  # warm-up switched off
