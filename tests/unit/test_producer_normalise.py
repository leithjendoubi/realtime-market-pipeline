import datetime as dt
import json
from decimal import Decimal

import pytest

from producer.normalise import (
    BAD_EVENT_TIME,
    INVALID_JSON,
    MISSING_FIELD,
    SCHEMA_VIOLATION,
    UNEXPECTED_SHAPE,
    UNKNOWN_PRODUCT,
    build_validator,
    format_utc,
    normalise_time,
    process_raw,
)

from .conftest import PRODUCTS

pytestmark = pytest.mark.unit

NOW = dt.datetime(2026, 12, 6, 12, 0, 0, 123456, tzinfo=dt.UTC)
VALIDATOR = build_validator(PRODUCTS)


def _trades_msg(*trades: dict, kind: str = "update") -> str:
    return json.dumps(
        {
            "channel": "market_trades",
            "timestamp": "2026-12-06T12:09:08.457188493Z",
            "sequence_num": 9,
            "events": [{"type": kind, "trades": list(trades)}],
        }
    )


GOOD = {
    "product_id": "ETH-USD",
    "trade_id": "861492720",
    "price": "1404.96",
    "size": "0.003786",
    "time": "2026-12-06T12:09:08.406464Z",
    "side": "SELL",
}


def test_every_fixture_trade_normalises_and_validates(fixture_lines: list[str]) -> None:
    raw_trades = 0
    events = []
    for line in fixture_lines:
        msg = json.loads(line)
        if msg["channel"] == "market_trades":
            raw_trades += sum(len(e["trades"]) for e in msg["events"])
        result = process_raw(line, NOW, VALIDATOR)
        assert result.rejects == [], result.rejects[:3]
        events.extend(result.events)
    assert raw_trades == 16_813  # docs/fixture-notes.md
    assert len(events) == raw_trades
    assert {e["product_id"] for e in events} == set(PRODUCTS)
    assert {e["side"] for e in events} == {"BUY", "SELL"}
    assert all(e["schema_version"] == 1 for e in events)
    assert all(e["ingest_time"] == "2026-12-06T12:00:00.123456Z" for e in events)
    # price/size are passed through as the exact strings received, and parse as positive decimals
    assert all(isinstance(e["price"], str) and Decimal(e["price"]) > 0 for e in events)
    assert all(isinstance(e["size"], str) and Decimal(e["size"]) > 0 for e in events)


def test_trade_maps_to_trade_event_v1_exactly() -> None:
    result = process_raw(_trades_msg(GOOD), NOW, VALIDATOR)
    assert result.channel == "market_trades"
    assert result.event_types == ["update"]
    assert result.events == [
        {
            "schema_version": 1,
            "trade_id": "861492720",
            "product_id": "ETH-USD",
            "price": "1404.96",
            "size": "0.003786",
            "side": "SELL",
            "event_time": "2026-12-06T12:09:08.406464Z",
            "ingest_time": "2026-12-06T12:00:00.123456Z",
        }
    ]


@pytest.mark.parametrize(
    ("raw", "want"),
    [
        ("2026-12-06T12:09:08.406464Z", "2026-12-06T12:09:08.406464Z"),
        ("2026-12-06T12:09:08.4Z", "2026-12-06T12:09:08.400000Z"),  # 1-6 digits in the fixture
        ("2026-12-06T12:09:08Z", "2026-12-06T12:09:08.000000Z"),
        ("2026-12-06T12:09:08.088874265Z", "2026-12-06T12:09:08.088874Z"),  # ns truncated
        ("2026-12-06T13:09:08.5+01:00", "2026-12-06T12:09:08.500000Z"),
    ],
)
def test_normalise_time(raw: str, want: str) -> None:
    assert normalise_time(raw) == want


def test_format_utc_rejects_naive_datetimes() -> None:
    with pytest.raises(ValueError, match="naive"):
        format_utc(dt.datetime(2026, 1, 1))  # noqa: DTZ001 - testing the guard itself


def test_heartbeats_and_subscriptions_produce_nothing(fixture_lines: list[str]) -> None:
    for line in fixture_lines:
        if '"heartbeats"' in line[:40] or '"subscriptions"' in line[:40]:
            r = process_raw(line, NOW, VALIDATOR)
            assert (r.events, r.rejects) == ([], [])


@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        ("{not json", INVALID_JSON),
        (b"\xff\xfe", INVALID_JSON),
        ("[1, 2]", UNEXPECTED_SHAPE),
        (json.dumps({"channel": "market_trades", "events": "x"}), UNEXPECTED_SHAPE),
        (
            json.dumps({"channel": "market_trades", "events": [{"type": "update"}]}),
            UNEXPECTED_SHAPE,
        ),
        (_trades_msg("not-an-object"), UNEXPECTED_SHAPE),
        (_trades_msg({k: v for k, v in GOOD.items() if k != "price"}), MISSING_FIELD),
        (_trades_msg({k: v for k, v in GOOD.items() if k != "time"}), MISSING_FIELD),
        (_trades_msg({**GOOD, "product_id": "DOGE-USD"}), UNKNOWN_PRODUCT),
        (_trades_msg({**GOOD, "price": "0"}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "price": "0.000"}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "price": "-1.5"}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "size": "0"}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "size": "1e-5"}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "price": 1404.96}), SCHEMA_VIOLATION),  # float, not string
        (_trades_msg({**GOOD, "price": "1.12345678901"}), SCHEMA_VIOLATION),  # > DECIMAL(38,10)
        (_trades_msg({**GOOD, "size": "1234567890123"}), SCHEMA_VIOLATION),  # > 12 int digits
        (_trades_msg({**GOOD, "side": "buy"}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "trade_id": 861492720}), SCHEMA_VIOLATION),
        (_trades_msg({**GOOD, "time": "yesterday"}), BAD_EVENT_TIME),
        (_trades_msg({**GOOD, "time": 1733486948}), BAD_EVENT_TIME),
    ],
)
def test_bad_input_is_rejected_with_reason(raw: str | bytes, reason: str) -> None:
    result = process_raw(raw, NOW, VALIDATOR)
    assert result.events == []
    assert [r.reason for r in result.rejects] == [reason]
    assert result.rejects[0].header.startswith(f"{reason}: ")


def test_one_bad_trade_does_not_reject_its_neighbours() -> None:
    bad = {**GOOD, "trade_id": "861492721", "price": "0"}
    result = process_raw(_trades_msg(GOOD, bad), NOW, VALIDATOR)
    assert [e["trade_id"] for e in result.events] == ["861492720"]
    assert [r.reason for r in result.rejects] == [SCHEMA_VIOLATION]
    # the DLQ payload is the offending trade object, as received
    assert json.loads(result.rejects[0].payload) == bad


def test_whole_raw_message_is_kept_for_message_level_rejects() -> None:
    raw = "{not json"
    assert process_raw(raw, NOW, VALIDATOR).rejects[0].payload == raw.encode()


def test_validator_uses_configured_products() -> None:
    only_btc = build_validator(["BTC-USD"])
    r = process_raw(_trades_msg(GOOD), NOW, only_btc)
    assert [x.reason for x in r.rejects] == [UNKNOWN_PRODUCT]
