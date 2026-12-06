"""Raw Coinbase `market_trades` message -> TradeEvent v1 (spec §5, FR-02).

Field names and formats come only from the recorded fixture (docs/fixture-notes.md). Nothing here
does I/O: `process_raw` turns one raw WebSocket message into valid events plus rejects, and never
raises for bad input. Price and size stay strings end to end.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

SCHEMA_VERSION = 1
SCHEMA_PATH = Path(__file__).parent / "schemas" / "trade_event_v1.json"

# DLQ reason codes (the `error_reason` header starts with one of these).
INVALID_JSON = "invalid_json"
UNEXPECTED_SHAPE = "unexpected_shape"
MISSING_FIELD = "missing_field"
UNKNOWN_PRODUCT = "unknown_product"
BAD_EVENT_TIME = "bad_event_time"
SCHEMA_VIOLATION = "schema_violation"
INTERNAL_ERROR = "internal_error"

TRADE_FIELDS = ("trade_id", "product_id", "price", "size", "side")

_RFC3339 = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$")

TradeEvent = dict[str, Any]


@dataclass(frozen=True, slots=True)
class Rejected:
    """Something that goes to the DLQ: reason code, human detail, and the payload as received."""

    reason: str
    detail: str
    payload: bytes

    @property
    def header(self) -> str:
        return f"{self.reason}: {self.detail}"[:500]


@dataclass(slots=True)
class MessageResult:
    channel: str | None = None
    event_types: list[str] = field(default_factory=list)
    events: list[TradeEvent] = field(default_factory=list)
    rejects: list[Rejected] = field(default_factory=list)


def format_utc(ts: dt.datetime) -> str:
    """RFC 3339 UTC with exactly 6 fractional digits, e.g. 2026-12-06T12:09:08.406464Z."""
    if ts.tzinfo is None:
        raise ValueError("naive datetime")
    return ts.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def normalise_time(raw: object) -> str:
    """Normalise an exchange timestamp to RFC 3339 UTC with microseconds.

    The fixture has 1-6 fractional digits and a `Z` suffix; up to 9 digits (nanoseconds, as in the
    envelope timestamp) are truncated to microseconds. Raises ValueError for anything else.
    """
    if not isinstance(raw, str):
        raise ValueError(f"time is {type(raw).__name__}, not a string")
    m = _RFC3339.fullmatch(raw)
    if not m:
        raise ValueError(f"time {raw!r} is not RFC 3339")
    base, frac, tz = m.group(1), (m.group(2) or ""), m.group(3)
    micros = (frac + "000000")[:6]
    parsed = dt.datetime.fromisoformat(f"{base}.{micros}{'+00:00' if tz == 'Z' else tz}")
    return format_utc(parsed)


@cache
def _schema() -> dict[str, Any]:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def build_validator(products: Iterable[str]) -> Draft202012Validator:
    """JSON Schema validator for TradeEvent v1 with the configured products as an enum."""
    schema = json.loads(json.dumps(_schema()))  # deep copy
    schema["properties"]["product_id"]["enum"] = sorted(products)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def validation_error(validator: Draft202012Validator, event: TradeEvent) -> tuple[str, str] | None:
    """Return (reason, detail) for the first schema error, or None if the event is valid."""
    errors = sorted(validator.iter_errors(event), key=lambda e: list(e.absolute_path))
    if not errors:
        return None
    err = errors[0]
    path = ".".join(str(p) for p in err.absolute_path) or "<root>"
    if err.validator == "required":
        return MISSING_FIELD, err.message
    if path == "product_id" and err.validator == "enum":
        return UNKNOWN_PRODUCT, f"product_id {event.get('product_id')!r} not in PRODUCTS"
    value = err.instance if not isinstance(err.instance, dict) else "<object>"
    return SCHEMA_VIOLATION, f"{path}: {value!r} fails {err.validator}"


def normalise_trade(trade: object, ingest_time: str) -> TradeEvent:
    """Map one fixture trade object to a TradeEvent dict (not yet validated).

    Missing fields stay missing so validation reports them as `missing_field`.
    Raises ValueError (-> bad_event_time) if `time` is present but unparseable.
    """
    if not isinstance(trade, dict):
        raise TypeError(f"trade is {type(trade).__name__}, not an object")
    event: TradeEvent = {"schema_version": SCHEMA_VERSION}
    for key in TRADE_FIELDS:
        if key in trade:
            event[key] = trade[key]
    if "time" in trade:
        event["event_time"] = normalise_time(trade["time"])
    event["ingest_time"] = ingest_time
    return event


def decode(raw: str | bytes) -> object:
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    return json.loads(text)


def _as_bytes(raw: str | bytes) -> bytes:
    return raw if isinstance(raw, bytes) else raw.encode("utf-8", errors="replace")


def process_raw(
    raw: str | bytes, received_at: dt.datetime, validator: Draft202012Validator
) -> MessageResult:
    """Turn one raw WebSocket message into valid TradeEvents and DLQ rejects. Never raises."""
    result = MessageResult()
    try:
        msg = decode(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        result.rejects.append(Rejected(INVALID_JSON, str(exc), _as_bytes(raw)))
        return result
    if not isinstance(msg, dict):
        result.rejects.append(
            Rejected(UNEXPECTED_SHAPE, f"message is {type(msg).__name__}", _as_bytes(raw))
        )
        return result
    channel = msg.get("channel")
    result.channel = channel if isinstance(channel, str) else None
    if channel != "market_trades":
        return result  # heartbeats, subscriptions, ...: not trades, nothing to produce

    events = msg.get("events")
    if not isinstance(events, list):
        result.rejects.append(Rejected(UNEXPECTED_SHAPE, "events is not a list", _as_bytes(raw)))
        return result

    ingest_time = format_utc(received_at)
    for ev in events:
        trades = ev.get("trades") if isinstance(ev, dict) else None
        if not isinstance(trades, list):
            payload = json.dumps(ev).encode("utf-8")
            result.rejects.append(Rejected(UNEXPECTED_SHAPE, "event has no trades list", payload))
            continue
        result.event_types.append(str(ev.get("type")))
        for trade in trades:
            payload = json.dumps(trade, separators=(",", ":")).encode("utf-8")
            try:
                event = normalise_trade(trade, ingest_time)
            except TypeError as exc:
                result.rejects.append(Rejected(UNEXPECTED_SHAPE, str(exc), payload))
                continue
            except ValueError as exc:
                result.rejects.append(Rejected(BAD_EVENT_TIME, str(exc), payload))
                continue
            problem = validation_error(validator, event)
            if problem:
                result.rejects.append(Rejected(problem[0], problem[1], payload))
            else:
                result.events.append(event)
    return result
