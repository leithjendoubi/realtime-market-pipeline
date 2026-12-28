"""Check the loss limit against normal sales only (ADR-010).

    uv run python -m scripts.calibrate_sales --from 2026-12-28T02:00:00Z --to 2026-12-28T04:00:00Z

Uses the answer key to leave out every sale that was planted as bad: a limit tuned on planted sales
would only prove that the generator and the limit agree with each other. Prints the SQL with its
results and saves the same text to docs/calibration.txt. Percentiles are percentile_disc, so every
number is the loss of a real row, not an interpolation.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from decimal import Decimal
from pathlib import Path

import psycopg

from common.settings import load_settings
from scripts.measure import parse_ts

OUT = Path(__file__).resolve().parents[1] / "docs" / "calibration.txt"
MIN_HOURS = 2

NORMAL_SQL = """with normal as (
  select s.product_id, k.status, k.reason, k.loss_bps, k.market_trade_count
  from treasury.sales s
  join treasury.sale_checks k using (sale_id)
  join ops.planted_sales p using (sale_id)
  where not p.planted_bad and s.executed_at >= %(from)s and s.executed_at < %(to)s
)"""
LOSS_SQL = (
    NORMAL_SQL
    + """
select coalesce(product_id, 'all') as product,
       count(*) as sales,
       percentile_disc(0.5) within group (order by loss_bps) as median,
       percentile_disc(0.95) within group (order by loss_bps) as p95,
       percentile_disc(0.99) within group (order by loss_bps) as p99,
       min(loss_bps) as min, max(loss_bps) as max,
       count(*) filter (where loss_bps > %(limit)s) as over_limit
from normal where status <> 'unverifiable'
group by rollup (product_id) order by grouping(product_id), 1"""
)
LIMITS_SQL = (
    NORMAL_SQL
    + """
select l.limit_bps, count(n.loss_bps) filter (where n.loss_bps > l.limit_bps) as flagged,
       count(n.loss_bps) as judged
from unnest(array[5, 10, 15, 20, 25, 30, 40, 50]::numeric[]) l(limit_bps)
cross join normal n group by 1 order by 1"""
)
TRADES_SQL = (
    NORMAL_SQL
    + """
select product_id as product, count(*) as sales,
       count(*) filter (where reason = 'thin_market') as thin_market,
       count(*) filter (where reason = 'no_candle') as no_candle,
       count(*) filter (where reason = 'feed_gap') as feed_gap,
       min(market_trade_count) as min_trades,
       percentile_disc(0.05) within group (order by market_trade_count) as p05_trades,
       percentile_disc(0.5) within group (order by market_trade_count) as median_trades
from normal group by 1 order by 1"""
)
SCOPE_SQL = """select count(*) filter (where p.planted_bad) as planted_bad,
       count(*) filter (where not p.planted_bad) as normal,
       count(*) filter (where not p.planted_bad and k.sale_id is null) as normal_pending,
       min(s.executed_at) as first_sale, max(s.executed_at) as last_sale
from treasury.sales s join ops.planted_sales p using (sale_id)
left join treasury.sale_checks k using (sale_id)
where s.executed_at >= %(from)s and s.executed_at < %(to)s"""


def table(names: list[str], rows: list[tuple]) -> list[str]:
    cells = [names] + [["" if v is None else str(v) for v in r] for r in rows]
    widths = [max(len(r[i]) for r in cells) for i in range(len(names))]
    return ["  ".join(c.rjust(w) for c, w in zip(r, widths, strict=True)) for r in cells]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=parse_ts, required=True)
    parser.add_argument("--to", dest="end", type=parse_ts, required=True)
    parser.add_argument("--limit", type=Decimal, default=None, help="default SALE_LOSS_LIMIT_BPS")
    args = parser.parse_args()
    s = load_settings()
    limit = args.limit if args.limit is not None else s.sale_loss_limit_bps
    params = {"from": args.start, "to": args.end, "limit": limit}
    hours = (args.end - args.start) / dt.timedelta(hours=1)
    lines = [
        "# Calibration of SALE_LOSS_LIMIT_BPS on normal (not planted) synthetic sales",
        f"command: python -m scripts.calibrate_sales --from {args.start:%Y-%m-%dT%H:%M:%SZ} "
        f"--to {args.end:%Y-%m-%dT%H:%M:%SZ} --limit {limit}",
        f"window: {hours:.2f} h, limit checked: {limit} bps, minimum trades: {s.sale_min_trades}",
    ]
    with psycopg.connect(s.postgres_dsn) as conn:
        for title, sql in (
            ("sales in the window", SCOPE_SQL),
            ("loss_bps of judged normal sales", LOSS_SQL),
            ("normal sales that other limits would flag", LIMITS_SQL),
            ("market trades in the minute of the sale, and unverifiable sales", TRADES_SQL),
        ):
            cur = conn.execute(sql, params)
            names, rows = [c.name for c in cur.description], cur.fetchall()
            lines += ["", f"== {title}", sql, "=>", *table(names, rows)]
            if sql is SCOPE_SQL:
                normal = rows[0][1]
    text = "\n".join(lines) + "\n"
    print(text)
    if hours < MIN_HOURS or not normal:
        print(f"not saved: needs at least {MIN_HOURS} h with normal sales", file=sys.stderr)
        sys.exit(1)
    OUT.write_text(text, encoding="utf-8", newline="\n")
    print(f"saved to {OUT.name}")


if __name__ == "__main__":
    main()
