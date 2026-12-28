"""All SQL of the price checker. Functions run inside the caller's transaction and never commit.

Table names come from `Tables`, so integration tests can use throwaway tables.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable
from dataclasses import astuple, dataclass, fields
from typing import Any, NamedTuple

import psycopg
from psycopg import sql

from treasury.contracts import FeedGap, Sale
from treasury.rules import Candle, Verdict

NEW = "new"
DUPLICATE = "duplicate"
CONFLICT = "conflict"


@dataclass(frozen=True, slots=True)
class Tables:
    candles: str = "candles_1m"
    sales: str = "treasury.sales"
    checks: str = "treasury.sale_checks"
    gaps: str = "ops.feed_gaps"


class PendingStats(NamedTuple):
    count: int
    oldest_executed_at: dt.datetime | None


class Judged(NamedTuple):
    """A stored verdict together with everything needed to compute it again."""

    sale: Sale
    candle: Candle | None
    stored: Verdict


SALE_COLUMNS = (
    "sale_id",
    "broker_id",
    "product_id",
    "quantity",
    "price",
    "executed_at",
    "data_label",
)
VERDICT_COLUMNS = tuple(f.name for f in fields(Verdict))
_SALE_SELECT = ", ".join(f"s.{c}" for c in SALE_COLUMNS)
_CANDLE_SELECT = "c.vwap, c.low, c.high, c.trade_count"


def _q(text: str, tables: Tables) -> sql.Composed:
    names = {f.name: sql.Identifier(*getattr(tables, f.name).split(".")) for f in fields(Tables)}
    return sql.SQL(text).format(**names)


def _candle(values: tuple[Any, ...]) -> Candle | None:
    return Candle(*values) if values[0] is not None else None


def read_cutoff(conn: psycopg.Connection, tables: Tables) -> dt.datetime | None:
    """A minute is final when it ends at or before this instant (the watermark of ADR-004)."""
    query = "select max(last_event_time) - interval '30 seconds' from {candles}"
    return conn.execute(_q(query, tables)).fetchone()[0]


def insert_gaps(conn: psycopg.Connection, tables: Tables, gaps: Iterable[FeedGap]) -> int:
    query = _q(
        "insert into {gaps} (started_at, ended_at, gap_s, cause) values (%s, %s, %s, %s) "
        "on conflict (started_at, ended_at) do nothing",
        tables,
    )
    return sum(conn.execute(query, astuple(g)).rowcount for g in gaps)


def insert_sale(conn: psycopg.Connection, tables: Tables, sale: Sale) -> str:
    """NEW, DUPLICATE (same content again) or CONFLICT (same id, other content; first one stays)."""
    values = tuple(getattr(sale, c) for c in SALE_COLUMNS)
    inserted = conn.execute(
        _q(
            "insert into {sales} (sale_id, broker_id, product_id, quantity, price, executed_at, "
            "data_label, bucket_start) values (%s, %s, %s, %s, %s, %s, %s, %s) "
            "on conflict (sale_id) do nothing",
            tables,
        ),
        (*values, sale.bucket_start),
    ).rowcount
    if inserted:
        return NEW
    first = conn.execute(
        _q(f"select {_SALE_SELECT} from {{sales}} s where s.sale_id = %s", tables), (sale.sale_id,)
    ).fetchone()
    return DUPLICATE if Sale(*first) == sale else CONFLICT


def pending_final(
    conn: psycopg.Connection, tables: Tables, cutoff: dt.datetime, limit: int
) -> list[tuple[Sale, Candle | None]]:
    """Sales without a verdict in minutes that are final at `cutoff`, oldest first, with candle."""
    rows = conn.execute(
        _q(
            f"select {_SALE_SELECT}, {_CANDLE_SELECT} from {{sales}} s "
            "left join {candles} c on c.product_id = s.product_id "
            "and c.bucket_start = s.bucket_start "
            "where s.bucket_start <= %(cutoff)s - interval '1 minute' "
            "and not exists (select 1 from {checks} k where k.sale_id = s.sale_id) "
            "order by s.bucket_start, s.sale_id limit %(limit)s",
            tables,
        ),
        {"cutoff": cutoff, "limit": limit},
    ).fetchall()
    n = len(SALE_COLUMNS)
    return [(Sale(*r[:n]), _candle(r[n:])) for r in rows]


def gaps_between(
    conn: psycopg.Connection, tables: Tables, start: dt.datetime, end: dt.datetime
) -> list[FeedGap]:
    """Every gap that shares time with [start, end)."""
    rows = conn.execute(
        _q(
            "select started_at, ended_at, gap_s, cause from {gaps} "
            "where started_at < %s and ended_at > %s order by 1",
            tables,
        ),
        (end, start),
    ).fetchall()
    return [FeedGap(*r) for r in rows]


def insert_verdict(
    conn: psycopg.Connection, tables: Tables, sale_id: str, verdict: Verdict
) -> bool:
    """True if this call stored the verdict; False if the sale already had one."""
    row = conn.execute(
        _q(
            f"insert into {{checks}} (sale_id, {', '.join(VERDICT_COLUMNS)}) "
            f"values (%s, {', '.join(['%s'] * len(VERDICT_COLUMNS))}) "
            "on conflict (sale_id) do nothing returning sale_id",
            tables,
        ),
        (sale_id, *astuple(verdict)),
    ).fetchone()
    return row is not None


def pending_stats(conn: psycopg.Connection, tables: Tables) -> PendingStats:
    row = conn.execute(
        _q(
            "select count(*), min(s.executed_at) from {sales} s "
            "where not exists (select 1 from {checks} k where k.sale_id = s.sale_id)",
            tables,
        )
    ).fetchone()
    return PendingStats(*row)


def judged_between(
    conn: psycopg.Connection, tables: Tables, start: dt.datetime, end: dt.datetime
) -> list[Judged]:
    """Stored verdicts of sales in the minutes [start, end), with the candle as it is now."""
    verdict = ", ".join(f"k.{c}" for c in VERDICT_COLUMNS)
    rows = conn.execute(
        _q(
            f"select {_SALE_SELECT}, {_CANDLE_SELECT}, {verdict} from {{checks}} k "
            "join {sales} s on s.sale_id = k.sale_id "
            "left join {candles} c on c.product_id = s.product_id "
            "and c.bucket_start = s.bucket_start "
            "where s.bucket_start >= %s and s.bucket_start < %s order by s.bucket_start, s.sale_id",
            tables,
        ),
        (start, end),
    ).fetchall()
    n = len(SALE_COLUMNS)
    return [Judged(Sale(*r[:n]), _candle(r[n : n + 4]), Verdict(*r[n + 4 :])) for r in rows]


def pending_between(
    conn: psycopg.Connection, tables: Tables, start: dt.datetime, end: dt.datetime
) -> int:
    return conn.execute(
        _q(
            "select count(*) from {sales} s where s.bucket_start >= %s and s.bucket_start < %s "
            "and not exists (select 1 from {checks} k where k.sale_id = s.sale_id)",
            tables,
        ),
        (start, end),
    ).fetchone()[0]
