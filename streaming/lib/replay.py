"""Replay diff (FR-09, drill T6): pure Python, no Spark, so it is unit-tested on the host.

Both sides are normalised to the same exact representation before comparing:
- prices, sizes and vwap as `Decimal` (equality is numeric: 100.5 == 100.5000000000), never float;
- timestamps as integer microseconds since the epoch (UTC), so naive/aware or session time zones
  can never make two equal instants differ.
The comparison is a full outer join on (product_id, bucket_start) over every candle column, with
no tolerance.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any

KEY = ("product_id", "bucket_start")
VALUE_COLUMNS = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "trade_count",
    "last_event_time",
    "last_ingest_time",
)
CANDLE_KEYS_SQL_COLUMNS = ", ".join((*KEY, *VALUE_COLUMNS))
TIME_COLUMNS = ("bucket_start", "last_event_time", "last_ingest_time")
DECIMAL_COLUMNS = ("open", "high", "low", "close", "volume", "vwap")

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)

Row = dict[str, Any]


def to_micros(value: dt.datetime | int) -> int:
    """Aware datetime (or already-micros int) -> microseconds since the epoch. Naive is refused."""
    if isinstance(value, int):
        return value
    if value.tzinfo is None:
        raise ValueError(f"naive datetime {value!r}: refusing to guess its time zone")
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def normalise(row: Mapping[str, Any]) -> Row:
    out: Row = {"product_id": row["product_id"]}
    for c in TIME_COLUMNS:
        out[c] = to_micros(row[c])
    for c in DECIMAL_COLUMNS:
        v = row[c]
        if isinstance(v, float):
            raise TypeError(f"{c} is a float; the price path must stay Decimal")
        out[c] = Decimal(v)
    out["trade_count"] = int(row["trade_count"])
    return out


def micros_to_iso(us: int) -> str:
    t = _EPOCH + dt.timedelta(microseconds=us)
    return t.isoformat().replace("+00:00", "Z")


def diff_candles(
    replayed: Iterable[Mapping[str, Any]], live: Iterable[Mapping[str, Any]]
) -> list[Row]:
    """Full outer join on the key; one diff row per key whose candles differ in any column.

    Each diff row: product_id, bucket_start (ISO), side ('both' | 'replay_only' | 'live_only') and
    `columns` = {column: (replay value, live value)} for the columns that differ.
    """
    r = {(x["product_id"], x["bucket_start"]): x for x in map(normalise, replayed)}
    lv = {(x["product_id"], x["bucket_start"]): x for x in map(normalise, live)}
    diffs: list[Row] = []
    for key in sorted(r.keys() | lv.keys()):
        a, b = r.get(key), lv.get(key)
        side = "both" if a and b else ("replay_only" if a else "live_only")
        cols = {
            c: (a.get(c) if a else None, b.get(c) if b else None)
            for c in VALUE_COLUMNS
            if not (a and b) or a[c] != b[c]
        }
        if cols:
            diffs.append(
                {
                    "product_id": key[0],
                    "bucket_start": micros_to_iso(key[1]),
                    "side": side,
                    "columns": cols,
                }
            )
    return diffs


def closed_cutoff(to: dt.datetime, *max_event_times: dt.datetime | None) -> dt.datetime:
    """Last instant (exclusive) of whole minutes that are closed on every side being compared.

    A minute is closed once the live watermark (max event time seen - 30 s, ADR-004 §1) has passed
    its end; later live updates are impossible. Pass the live table's and bronze's max event time:
    bronze commits every 15 s, so it may not yet hold the newest trades the live table counted.
    The result is min(TO, each max - 30 s), floored to the minute.
    """
    cut = to
    for t in max_event_times:
        if t is not None:
            cut = min(cut, t - dt.timedelta(seconds=30))
    return cut.replace(second=0, microsecond=0)


def parse_utc(value: str) -> dt.datetime:
    """'2026-12-06T12:00:00Z' -> aware UTC datetime. Refuses inputs without a zone."""
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError(f"{value!r} has no time zone; use ...Z")
    return t.astimezone(dt.UTC)
