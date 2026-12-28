"""Compute stored verdicts again and compare every column (make recheck).

    uv run python -m treasury.recheck --from 2026-12-28T12:00:00Z --to 2026-12-28T13:00:00Z

Reads the sales, feed gaps and candles as they are stored now, runs the same `judge()` with each
row's own `limit_bps`, and diffs the result with treasury.sale_checks, with no tolerance. It writes
nothing. Exit code: 0 if everything matches, 1 on any difference, 2 if the range has no verdict.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from collections import Counter
from dataclasses import asdict
from typing import Any

import psycopg

from common.settings import load_settings
from treasury import store
from treasury.contracts import FeedGap
from treasury.rules import Verdict, in_feed_gap, judge
from treasury.store import Judged, Tables


def parse_utc(value: str) -> dt.datetime:
    t = dt.datetime.fromisoformat(value)
    if t.tzinfo is None:
        raise argparse.ArgumentTypeError(f"{value!r} has no time zone; use ...Z")
    return t.astimezone(dt.UTC)


def diff_verdict(stored: Verdict, again: Verdict) -> dict[str, tuple[Any, Any]]:
    """{column: (stored, recomputed)} for the columns that differ."""
    a, b = asdict(stored), asdict(again)
    return {k: (a[k], b[k]) for k in a if a[k] != b[k]}


def recheck_rows(
    rows: list[Judged], gaps: list[FeedGap], min_trades: int
) -> list[tuple[str, dict[str, tuple[Any, Any]]]]:
    out = []
    for row in rows:
        near = [g for g in gaps if in_feed_gap(row.sale.bucket_start, [g])]
        again = judge(row.sale, row.candle, near, row.stored.limit_bps, min_trades)
        if diff := diff_verdict(row.stored, again):
            out.append((row.sale.sale_id, diff))
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=parse_utc, required=True)
    parser.add_argument("--to", dest="end", type=parse_utc, required=True)
    args = parser.parse_args()
    s, tables = load_settings(), Tables()
    with psycopg.connect(s.postgres_dsn, connect_timeout=10) as conn:
        rows = store.judged_between(conn, tables, args.start, args.end)
        gaps = store.gaps_between(conn, tables, args.start, args.end)
        pending = store.pending_between(conn, tables, args.start, args.end)
    diffs = recheck_rows(rows, gaps, s.sale_min_trades)
    for sale_id, diff in diffs[:50]:
        print(f"DIFF {sale_id} " + " ".join(f"{c}={a}->{b}" for c, (a, b) in diff.items()))
    summary = {
        "from": args.start.isoformat(),
        "to": args.end.isoformat(),
        "verdicts": len(rows),
        "by_status": dict(sorted(Counter(r.stored.status for r in rows).items())),
        "feed_gaps": len(gaps),
        "pending": pending,
        "differences": len(diffs),
    }
    print("RECHECK " + json.dumps(summary))
    if not rows:
        print("no verdicts in this range: nothing was checked", file=sys.stderr)
        sys.exit(2)
    sys.exit(1 if diffs else 0)


if __name__ == "__main__":
    main()
