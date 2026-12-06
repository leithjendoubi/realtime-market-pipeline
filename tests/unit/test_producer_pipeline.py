import datetime as dt
import json

import pytest

from producer.dedupe import RecentIds
from producer.kafka_producer import TradePublisher, producer_config
from producer.normalise import (
    INVALID_JSON,
    SCHEMA_VIOLATION,
    UNKNOWN_PRODUCT,
    build_validator,
)
from producer.partitioning import murmur2, partition_for
from producer.pipeline import Pipeline
from producer.warmup import ids_from_values

from .conftest import PRODUCTS, FakeSink

pytestmark = pytest.mark.unit

NOW = dt.datetime(2026, 12, 6, 12, 0, tzinfo=dt.UTC)
TRADES, DLQ = "market.trades.v1", "market.trades.dlq"


def make_pipeline(sink: FakeSink, cache: int = 50_000, clock=None) -> Pipeline:
    publisher = TradePublisher(sink, TRADES, DLQ)
    kwargs = {"clock": clock} if clock else {}
    return Pipeline(build_validator(PRODUCTS), publisher, RecentIds(cache), **kwargs)


def test_fixture_produces_every_trade_once_keyed_by_product(
    fixture_lines: list[str], fake_sink: FakeSink
) -> None:
    pipe = make_pipeline(fake_sink)
    for line in fixture_lines:
        pipe.handle(line, NOW)
    trades = fake_sink.on(TRADES)
    assert len(trades) == 16_813
    assert fake_sink.on(DLQ) == []
    assert all(m.key == m.json["product_id"].encode() for m in trades)
    assert len({(m.json["product_id"], m.json["trade_id"]) for m in trades}) == 16_813
    assert pipe.publisher.delivered == 16_813  # delivery callbacks served via poll()


def test_snapshot_replayed_after_reconnect_is_dropped(
    fixture_lines: list[str], fake_sink: FakeSink
) -> None:
    pipe = make_pipeline(fake_sink)
    for line in fixture_lines:
        pipe.handle(line, NOW)
    before = len(fake_sink.on(TRADES))
    # Simulated reconnect: the server re-sends the subscribe snapshots (3 x 100 trades).
    snapshots = [ln for ln in fixture_lines if '"type":"snapshot"' in ln]
    assert len(snapshots) == 3
    for line in snapshots:
        pipe.handle(line, NOW)
    assert len(fake_sink.on(TRADES)) == before
    assert pipe.duplicates == 300


def test_realistic_reconnect_snapshot_of_latest_trades_is_dropped(
    fixture_lines: list[str], fake_sink: FakeSink
) -> None:
    """What the server really sends on reconnect: the latest 100 trades per product."""
    pipe = make_pipeline(fake_sink)
    for line in fixture_lines:
        pipe.handle(line, NOW)
    before = len(fake_sink.on(TRADES))
    for product in PRODUCTS:
        latest = [m.json for m in fake_sink.on(TRADES) if m.json["product_id"] == product][-100:]
        trades = [
            {
                "product_id": e["product_id"],
                "trade_id": e["trade_id"],
                "price": e["price"],
                "size": e["size"],
                "time": e["event_time"],
                "side": e["side"],
            }
            for e in reversed(latest)
        ]
        snapshot = {"channel": "market_trades", "events": [{"type": "snapshot", "trades": trades}]}
        pipe.handle(json.dumps(snapshot), NOW)
    assert len(fake_sink.on(TRADES)) == before
    assert pipe.duplicates == 300


def test_snapshot_after_gap_keeps_only_the_missed_trades(fake_sink: FakeSink) -> None:
    def msg(kind: str, ids: list[int]) -> str:
        trades = [
            {
                "product_id": "BTC-USD",
                "trade_id": str(i),
                "price": "45000.5",
                "size": "0.1",
                "time": "2026-12-06T12:00:00.000001Z",
                "side": "BUY",
            }
            for i in sorted(ids, reverse=True)
        ]
        return json.dumps(
            {"channel": "market_trades", "events": [{"type": kind, "trades": trades}]}
        )

    pipe = make_pipeline(fake_sink)
    pipe.handle(msg("update", [1, 2, 3]), NOW)
    pipe.handle(msg("snapshot", [2, 3, 4, 5]), NOW)  # 4 and 5 happened during the outage
    assert [m.json["trade_id"] for m in fake_sink.on(TRADES)] == ["3", "2", "1", "5", "4"]
    assert pipe.duplicates == 2


def test_three_kinds_of_bad_message_reach_the_dlq_with_reason(fake_sink: FakeSink) -> None:
    pipe = make_pipeline(fake_sink)
    good = {
        "product_id": "ETH-USD",
        "trade_id": "1",
        "price": "1404.96",
        "size": "0.5",
        "time": "2026-12-06T12:09:08.406464Z",
        "side": "SELL",
    }

    def wrap(t: dict) -> str:
        return json.dumps(
            {"channel": "market_trades", "events": [{"type": "update", "trades": [t]}]}
        )

    pipe.handle("this is not json", NOW)
    pipe.handle(wrap({**good, "price": "-3"}), NOW)
    pipe.handle(wrap({**good, "product_id": "DOGE-USD"}), NOW)
    dlq = fake_sink.on(DLQ)
    assert [m.headers["error_code"].decode() for m in dlq] == [
        INVALID_JSON,
        SCHEMA_VIOLATION,
        UNKNOWN_PRODUCT,
    ]
    assert all(m.key is None for m in dlq)
    assert dlq[0].value == b"this is not json"
    assert dlq[1].headers["error_reason"].decode().startswith("schema_violation: price")
    assert fake_sink.on(TRADES) == []
    assert pipe.dlq == 3


def test_handler_never_raises_even_on_internal_errors(fake_sink: FakeSink) -> None:
    pipe = make_pipeline(fake_sink)

    def boom(*_a, **_k):
        raise RuntimeError("bug")

    pipe.recent_ids.seen = boom  # type: ignore[method-assign]
    line = json.dumps(
        {
            "channel": "market_trades",
            "events": [
                {
                    "type": "update",
                    "trades": [
                        {
                            "product_id": "BTC-USD",
                            "trade_id": "1",
                            "price": "1",
                            "size": "1",
                            "time": "2026-12-06T12:00:00Z",
                            "side": "BUY",
                        }
                    ],
                }
            ],
        }
    )
    pipe.handle(line, NOW)  # must not raise
    assert [m.headers["error_code"] for m in fake_sink.on(DLQ)] == [b"internal_error"]


def test_seconds_since_last_trade() -> None:
    t = [100.0]
    pipe = make_pipeline(FakeSink(), clock=lambda: t[0])
    assert pipe.seconds_since_last_trade() != pipe.seconds_since_last_trade()  # NaN before trades
    pipe.handle(
        json.dumps(
            {
                "channel": "market_trades",
                "events": [
                    {
                        "type": "update",
                        "trades": [
                            {
                                "product_id": "BTC-USD",
                                "trade_id": "1",
                                "price": "1",
                                "size": "1",
                                "time": "2026-12-06T12:00:00Z",
                                "side": "BUY",
                            }
                        ],
                    }
                ],
            }
        ),
        NOW,
    )
    t[0] = 112.5
    assert pipe.seconds_since_last_trade() == 12.5


def test_delivery_failures_are_counted_not_raised() -> None:
    sink = FakeSink(fail_with="broker down")
    pub = TradePublisher(sink, TRADES, DLQ)
    pub.publish_trade({"product_id": "BTC-USD", "trade_id": "1"})
    pub.poll()
    assert (pub.delivered, pub.failed) == (0, 1)


def test_buffer_full_is_retried_after_poll() -> None:
    class FullOnce(FakeSink):
        calls = 0

        def produce(self, *a, **k):
            self.calls += 1
            if self.calls == 1:
                raise BufferError("queue full")
            super().produce(*a, **k)

    sink = FullOnce()
    TradePublisher(sink, TRADES, DLQ).publish_trade({"product_id": "BTC-USD", "trade_id": "1"})
    assert len(sink.sent) == 1


# ---------------------------------------------------------------- dedupe
def test_recent_ids_is_bounded_per_product() -> None:
    r = RecentIds(maxsize=2)
    assert not r.seen("BTC-USD", "1")
    assert not r.seen("BTC-USD", "2")
    assert not r.seen("ETH-USD", "1")  # per product: same id, other product is new
    assert r.seen("BTC-USD", "1")
    assert not r.seen("BTC-USD", "3")  # evicts the oldest (2; 1 was refreshed)
    assert r.size("BTC-USD") == 2
    assert not r.seen("BTC-USD", "2")
    with pytest.raises(ValueError, match="maxsize"):
        RecentIds(0)


def test_warmup_parses_values_and_skips_garbage() -> None:
    values = [b'{"product_id":"BTC-USD","trade_id":"7"}', b"garbage", None, b'{"x":1}']
    assert list(ids_from_values(values)) == [("BTC-USD", "7")]


# ---------------------------------------------------------------- kafka config / partitioning
def test_producer_config_meets_fr03() -> None:
    cfg = producer_config("kafka:9092")
    assert cfg["acks"] == "all"
    assert cfg["enable.idempotence"] is True
    assert cfg["compression.type"] == "zstd"
    assert cfg["partitioner"] == "murmur2_random"
    assert cfg["delivery.timeout.ms"] >= 120_000


@pytest.mark.parametrize(
    ("key", "want"),
    [  # test vectors from Kafka's own UtilsTest.testMurmur2
        ("21", -973932308),
        ("foobar", -790332482),
        ("a-little-bit-long-string", -985981536),
        ("a-little-bit-longer-string", -1486304829),
        ("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
        ("abc", 479470107),
    ],
)
def test_murmur2_matches_kafka(key: str, want: int) -> None:
    assert murmur2(key.encode()) == want


def test_documented_partition_mapping() -> None:
    # ADR-001: two products share a partition; nothing may assume one product per partition.
    assert {p: partition_for(p, 3) for p in PRODUCTS} == {"BTC-USD": 0, "ETH-USD": 2, "SOL-USD": 2}
