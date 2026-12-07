"""M4 gate / drill evidence for candles_1m (evidence SQL). Runs on the host.

    uv run python -m scripts.check_candles [--max-age 15]

Prints, with the SQL used: freshness of the newest upsert, duplicate candles, invariant
violations and a per-product summary. Exits 1 if the newest updated_at is older than --max-age
seconds or any duplicate / invariant row exists. Last line: `CHECK_CANDLES {json}`.
"""

from __future__ import annotations

import argparse
import json
import sys

import psycopg

from common.settings import load_settings

FRESHNESS_SQL = "select extract(epoch from now() - max(updated_at))::float from candles_1m"
DUPLICATES_SQL = """select product_id, bucket_start, count(*) from candles_1m
group by 1,2 having count(*) > 1"""
INVARIANTS_SQL = """select * from candles_1m where not (low <= least(open, close)
  and greatest(open, close) <= high and low <= vwap and vwap <= high and volume > 0)"""
SUMMARY_SQL = """select product_id, count(*) candles, min(bucket_start), max(bucket_start),
  sum(trade_count) trades from candles_1m group by 1 order by 1"""


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-age", type=float, default=15.0)
    args = parser.parse_args()
    s = load_settings()
    with psycopg.connect(s.postgres_dsn) as conn:
        age = conn.execute(FRESHNESS_SQL).fetchone()[0]
        dups = conn.execute(DUPLICATES_SQL).fetchall()
        bad = conn.execute(INVARIANTS_SQL).fetchall()
        summary = conn.execute(SUMMARY_SQL).fetchall()
    print(f"-- freshness\n{FRESHNESS_SQL}\n=> newest updated_at is {age:.1f} s old")
    print(
        f"\n-- duplicate candles (must be 0 rows)\n{DUPLICATES_SQL}\n=> {len(dups)} rows {dups[:5]}"
    )
    print(
        f"\n-- candle invariants (must be 0 rows)\n{INVARIANTS_SQL}\n=> {len(bad)} rows {bad[:5]}"
    )
    print(f"\n-- summary\n{SUMMARY_SQL}")
    for row in summary:
        print("   ", " | ".join(str(v) for v in row))
    ok = age is not None and age < args.max_age and not dups and not bad
    print(
        "CHECK_CANDLES "
        + json.dumps(
            {"age_s": age, "duplicates": len(dups), "invariant_violations": len(bad), "ok": ok}
        )
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
