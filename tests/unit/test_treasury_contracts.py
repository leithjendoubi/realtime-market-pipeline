import datetime as dt
import json
import re
from decimal import Decimal
from pathlib import Path

import pytest

from scripts.migrate import MIGRATIONS, SQL_DIR
from treasury.contracts import (
    ContractError,
    feed_gap_validator,
    parse_feed_gap,
    parse_sale,
    sale_validator,
)

pytestmark = pytest.mark.unit

VALIDATOR = sale_validator(("BTC-USD", "ETH-USD"))
SALE = {
    "schema_version": 1,
    "sale_id": "sale-1798459200000-0a1b2c3d",
    "broker_id": "demo-broker",
    "product_id": "BTC-USD",
    "side": "SELL",
    "quantity": "0.50000000",
    "price": "99700.00",
    "executed_at": "2026-12-28T12:00:59.999999Z",
    "data_label": "synthetic",
}
GAP = {
    "schema_version": 1,
    "started_at": "2026-12-28T12:00:10.000000Z",
    "ended_at": "2026-12-28T12:02:20.500000Z",
    "gap_s": 130.5,
    "cause": "reconnect",
}


def raw(event: object) -> bytes:
    return json.dumps(event).encode()


def test_sale_round_trip_keeps_decimals_and_utc() -> None:
    sale = parse_sale(raw(SALE), VALIDATOR)
    assert (sale.quantity, sale.price) == (Decimal("0.50000000"), Decimal("99700.00"))
    assert sale.executed_at.tzinfo is not None
    assert sale.bucket_start == dt.datetime(2026, 12, 28, 12, 0, tzinfo=dt.UTC)
    assert sale.to_event() == SALE


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"price": "0"}, "schema_violation"),
        ({"price": "-5"}, "schema_violation"),
        ({"price": 99700.0}, "schema_violation"),  # a JSON number is not accepted as money
        ({"quantity": "1e3"}, "schema_violation"),
        ({"side": "BUY"}, "schema_violation"),
        ({"data_label": "real"}, "schema_violation"),
        ({"broker_id": "other"}, "schema_violation"),
        ({"schema_version": 2}, "schema_violation"),
        ({"executed_at": "2026-12-28T12:00:59Z"}, "schema_violation"),
        ({"executed_at": "2026-13-28T12:00:59.000000Z"}, "bad_timestamp"),
        ({"product_id": "DOGE-USD"}, "unknown_product"),
        ({"is_bad": True}, "schema_violation"),  # nothing may hint at the answer key
    ],
)
def test_invalid_sales_are_rejected_with_a_reason(change: dict, reason: str) -> None:
    with pytest.raises(ContractError) as err:
        parse_sale(raw({**SALE, **change}), VALIDATOR)
    assert err.value.reason == reason


@pytest.mark.parametrize("field", sorted(SALE))
def test_every_sale_field_is_required(field: str) -> None:
    with pytest.raises(ContractError) as err:
        parse_sale(raw({k: v for k, v in SALE.items() if k != field}), VALIDATOR)
    assert err.value.reason == "missing_field"


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b"{", "invalid_json"),
        (b"\xff\xfe", "invalid_json"),
        (None, "invalid_json"),
        (b"[]", "unexpected_shape"),
        (b"NaN", "unexpected_shape"),
        (b"[" * 200_000, "invalid_json"),  # RecursionError in the JSON parser
        (b'{"price":1e99999999999999999999999}', "invalid_json"),  # decimal.InvalidOperation
        (b'{"sale_id":"\\ud800"}', "missing_field"),
    ],
)
def test_unreadable_messages(value: bytes | None, reason: str) -> None:
    with pytest.raises(ContractError) as err:
        parse_sale(value, VALIDATOR)
    assert err.value.reason == reason
    str(err.value).encode()  # must fit into a Kafka header


def test_feed_gap() -> None:
    gap = parse_feed_gap(raw(GAP), feed_gap_validator())
    assert gap.gap_s == Decimal("130.5")
    assert gap.ended_at - gap.started_at == dt.timedelta(seconds=130.5)
    for bad in ({"cause": "other"}, {"gap_s": 0}, {"ended_at": GAP["started_at"]}):
        with pytest.raises(ContractError):
            parse_feed_gap(raw({**GAP, **bad}), feed_gap_validator())


def test_migrations_are_idempotent_sql() -> None:
    """Every create must tolerate an existing object, and nothing may be dropped or emptied."""
    for name in MIGRATIONS:
        sql = re.sub(r"--.*", "", (SQL_DIR / name).read_text(encoding="utf-8")).lower()
        creates = re.findall(r"create\s+(?:table|index|schema)\s+(\S+\s+\S+\s+\S+)", sql)
        assert creates
        assert all(c == "if not exists" for c in creates)
        assert not re.search(r"\b(drop|truncate|delete|update)\b", sql)


def test_treasury_never_imports_spark() -> None:
    for path in Path("treasury").glob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"^\s*(from|import)\s+(pyspark|streaming)", text, re.M), path
