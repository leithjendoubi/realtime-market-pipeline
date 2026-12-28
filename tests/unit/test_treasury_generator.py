import datetime as dt
import json
import random
from decimal import Decimal

import pytest

from tests.unit.conftest import FakeSink
from treasury.contracts import parse_sale, sale_validator
from treasury.generator import make_sale, publish, update_latest
from treasury.kafka import DeliveryError, Sender

pytestmark = pytest.mark.unit

NOW = dt.datetime(2026, 12, 28, 12, 0, 30, 123456, tzinfo=dt.UTC)


def trade(price: str, second: int, trade_id: str = "1", product: str = "BTC-USD") -> bytes:
    return json.dumps(
        {
            "trade_id": trade_id,
            "product_id": product,
            "price": price,
            "event_time": f"2026-12-28T12:00:{second:02d}.000000Z",
        }
    ).encode()


@pytest.mark.parametrize(("planted_bad", "low", "high"), [(False, 0, 5), (True, 60, 150)])
@pytest.mark.parametrize("market", ["87654.32", "2950.01", "123.456", "0.0001234"])
def test_sales_follow_the_contract_and_the_ranges(planted_bad, low, high, market) -> None:
    rng, validator = random.Random(7), sale_validator(("BTC-USD",))
    for _ in range(200):
        planted = make_sale(rng, "BTC-USD", Decimal(market), planted_bad, NOW)
        assert low <= planted.bps <= high
        event = planted.sale.to_event()
        assert parse_sale(json.dumps(event).encode(), validator) == planted.sale
        assert Decimal("499") < planted.sale.quantity * planted.sale.price < Decimal("20001")
        assert planted.sale.price <= Decimal(market)


def test_event_does_not_reveal_the_answer_key() -> None:
    rng = random.Random(1)
    bad = make_sale(rng, "BTC-USD", Decimal("100"), True, NOW).sale.to_event()
    good = make_sale(rng, "BTC-USD", Decimal("100"), False, NOW).sale.to_event()
    assert set(bad) == set(good)
    same = ("schema_version", "broker_id", "product_id", "side", "executed_at", "data_label")
    assert all(bad[k] == good[k] for k in same)
    assert "bad" not in json.dumps(bad)
    assert "plant" not in json.dumps(bad)


def test_a_seed_repeats_the_choices() -> None:
    a, b = (make_sale(random.Random(3), "X-Y", Decimal(9), False, NOW).sale for _ in range(2))
    assert (a.price, a.quantity) == (b.price, b.quantity)
    assert a.sale_id != b.sale_id  # ids stay unique across restarts, even with a seed


def test_latest_price_uses_exchange_time_and_ignores_drills_and_garbage() -> None:
    latest: dict = {}
    for value in (
        trade("100", 5),
        trade("90", 3),  # arrives later but is older: a message lists its trades newest first
        trade("1", 9, trade_id="drill-1-20s-ab"),
        b"{",
        None,
        b"[]",
        trade("abc", 9),
        trade("200", 1, product="ETH-USD"),
    ):
        update_latest(latest, value)
    assert {k: v.price for k, v in latest.items()} == {
        "BTC-USD": Decimal("100"),
        "ETH-USD": Decimal("200"),
    }


def test_answer_key_is_written_before_the_sale_is_published() -> None:
    journal: list[str] = []

    class Conn:
        def execute(self, _sql, params) -> None:
            journal.append(f"key {params[0]}")

    class Sink(FakeSink):
        def produce(self, topic, value, key=None, headers=None, on_delivery=None) -> None:
            journal.append(f"sale {key.decode()}")
            super().produce(topic, value, key, headers, on_delivery)

    planted = make_sale(random.Random(1), "BTC-USD", Decimal("100"), True, NOW)
    publish(Conn(), Sender(Sink()), "sales", planted)  # type: ignore[arg-type]
    assert journal == [f"key {planted.sale.sale_id}", f"sale {planted.sale.sale_id}"]
    with pytest.raises(DeliveryError):
        publish(Conn(), Sender(FakeSink(fail_with="down")), "sales", planted)  # type: ignore[arg-type]


def test_sender_forgets_old_errors_after_raising() -> None:
    sink = FakeSink(fail_with="down")
    sender = Sender(sink)
    sender.send("t", b"1")
    with pytest.raises(DeliveryError, match="down"):
        sender.flush()
    sink.fail_with = None
    sender.send("t", b"2")
    sender.flush()
