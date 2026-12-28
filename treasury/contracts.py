"""Sale v1 and FeedGap v1: JSON Schema validation and parsing. No I/O except reading the schemas.

Anything that does not satisfy the contract raises `ContractError` with a reason code, which
becomes the `error_reason` header on treasury.sales.dlq.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from producer.normalise import (
    INVALID_JSON,
    SCHEMA_VIOLATION,
    UNEXPECTED_SHAPE,
    format_utc,
    validation_error,
)

SCHEMA_DIR = Path(__file__).parent / "schemas"
SCHEMA_VERSION = 1
BAD_TIMESTAMP = "bad_timestamp"
CONFLICTING_DUPLICATE = "conflicting_duplicate"


class ContractError(ValueError):
    """A message that breaks its contract: reason code plus detail."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(f"{reason}: {detail}"[:500])
        self.reason = reason


@dataclass(frozen=True, slots=True)
class Sale:
    sale_id: str
    broker_id: str
    product_id: str
    quantity: Decimal
    price: Decimal
    executed_at: dt.datetime
    data_label: str

    @property
    def bucket_start(self) -> dt.datetime:
        """The UTC minute of the sale: the join key to candles_1m."""
        return self.executed_at.replace(second=0, microsecond=0)

    def to_event(self) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "sale_id": self.sale_id,
            "broker_id": self.broker_id,
            "product_id": self.product_id,
            "side": "SELL",
            "quantity": f"{self.quantity:f}",
            "price": f"{self.price:f}",
            "executed_at": format_utc(self.executed_at),
            "data_label": self.data_label,
        }


@dataclass(frozen=True, slots=True)
class FeedGap:
    started_at: dt.datetime
    ended_at: dt.datetime
    gap_s: Decimal
    cause: str


def _schema(name: str) -> dict[str, Any]:
    return json.loads((SCHEMA_DIR / name).read_text(encoding="utf-8"))


def sale_validator(products: Iterable[str]) -> Draft202012Validator:
    """Validator for Sale v1 with the configured products as an enum."""
    schema = _schema("sale_v1.json")
    schema["properties"]["product_id"]["enum"] = sorted(products)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def feed_gap_validator() -> Draft202012Validator:
    schema = _schema("feed_gap_v1.json")
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def _load(raw: bytes | None, validator: Draft202012Validator) -> dict[str, Any]:
    try:
        event = json.loads((raw or b"").decode("utf-8"), parse_float=Decimal)
    except (ValueError, ArithmeticError, RecursionError) as exc:
        # ValueError: bad JSON or bad UTF-8. ArithmeticError: a number like 1e999999999999999999999.
        # RecursionError: thousands of nested brackets. Any of them left uncaught would crash the
        # checker again after every restart, because the message is still there.
        raise ContractError(INVALID_JSON, f"{type(exc).__name__}: {exc}") from exc
    if not isinstance(event, dict):
        raise ContractError(UNEXPECTED_SHAPE, f"message is {type(event).__name__}, not an object")
    problem = validation_error(validator, event)
    if problem:
        raise ContractError(*problem)
    return event


def _time(event: dict[str, Any], field: str) -> dt.datetime:
    try:  # the pattern admits impossible dates such as month 13
        return dt.datetime.fromisoformat(event[field])
    except ValueError as exc:
        raise ContractError(BAD_TIMESTAMP, f"{field}: {event[field]!r} is not a date") from exc


def parse_sale(raw: bytes | None, validator: Draft202012Validator) -> Sale:
    event = _load(raw, validator)
    return Sale(
        sale_id=event["sale_id"],
        broker_id=event["broker_id"],
        product_id=event["product_id"],
        quantity=Decimal(event["quantity"]),
        price=Decimal(event["price"]),
        executed_at=_time(event, "executed_at"),
        data_label=event["data_label"],
    )


def parse_feed_gap(raw: bytes | None, validator: Draft202012Validator) -> FeedGap:
    event = _load(raw, validator)
    gap = FeedGap(
        started_at=_time(event, "started_at"),
        ended_at=_time(event, "ended_at"),
        gap_s=Decimal(event["gap_s"]),
        cause=event["cause"],
    )
    if gap.ended_at <= gap.started_at:
        raise ContractError(SCHEMA_VIOLATION, "ended_at is not after started_at")
    return gap
