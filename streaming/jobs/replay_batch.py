"""Replay (FR-09, drill T6): recompute candles for [FROM, TO) from bronze and diff them against
candles_1m. Runs in the Spark image:

    make replay FROM=2026-12-06T12:00:00Z TO=2026-12-06T13:00:00Z

1. Read bronze (Delta) for the range, keep parsable trades, dedupe EXACTLY on
   (product_id, trade_id) - the live stream relies on the producer's dedupe instead.
2. build_candles() without a watermark (static data; the same pure function as the live stream).
3. Read candles_1m for the range with psycopg (no JDBC jar).
4. Full outer join on (product_id, bucket_start), exact comparison of every column, closed minutes
   only (streaming.lib.replay). Print the diff rows; exit 1 if there are any.

Expected differences by design: events the live stream dropped as too late (beyond the 30 s
watermark) ARE in bronze, so replay counts them; run T6 on an hour with 0 dropped rows.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys

import psycopg

from common.settings import load_settings
from streaming.lib.replay import (
    CANDLE_KEYS_SQL_COLUMNS,
    closed_cutoff,
    diff_candles,
    parse_utc,
)

LIVE_MAX_EVENT_SQL = "select max(last_event_time) from candles_1m"
LIVE_SQL = f"""select {CANDLE_KEYS_SQL_COLUMNS} from candles_1m
where bucket_start >= %(from)s and bucket_start + interval '1 minute' <= %(cutoff)s
order by product_id, bucket_start"""
DROPPED_SQL = """select coalesce(sum(rows_dropped_by_watermark), 0) from ops.stream_progress
where query_name = 'candles_1m' and recorded_at >= %(from)s
  and recorded_at < %(to)s + interval '10 minutes'"""


def bronze_max_event_time(spark, bronze_path: str, start: dt.datetime) -> dt.datetime | None:
    """Newest parsable event time in bronze from `start`'s date on (as aware UTC)."""
    from pyspark.sql import functions as F

    row = (
        spark.read.format("delta")
        .load(bronze_path)
        .where((F.col("event_date") >= F.lit(start.date())) & F.col("parse_ok"))
        .agg(F.unix_micros(F.max("event_time")).alias("us"))
        .first()
    )
    if row is None or row["us"] is None:
        return None
    return dt.datetime(1970, 1, 1, tzinfo=dt.UTC) + dt.timedelta(microseconds=row["us"])


def replay_rows(spark, bronze_path: str, start: dt.datetime, cutoff: dt.datetime) -> list[dict]:
    from pyspark.sql import functions as F

    from streaming.lib.candles import CANDLE_COLUMNS, build_candles
    from streaming.lib.schema import valid_trades

    trades = (
        spark.read.format("delta")
        .load(bronze_path)
        # partition pruning on event_date, then the exact range
        .where(F.col("event_date").between(F.lit(start.date()), F.lit(cutoff.date())))
        .where((F.col("event_time") >= F.lit(start)) & (F.col("event_time") < F.lit(cutoff)))
    )
    deduped = valid_trades(trades).dropDuplicates(["product_id", "trade_id"])
    candles = build_candles(deduped, watermark=None).where(
        F.col("bucket_start") + F.expr("interval 1 minute") <= F.lit(cutoff)
    )
    # Timestamps leave Spark as integer micros: no session/driver time-zone conversion involved.
    out = candles.select(
        *[
            F.unix_micros(c).alias(c)
            if c in ("bucket_start", "last_event_time", "last_ingest_time")
            else F.col(c)
            for c in CANDLE_COLUMNS
        ]
    )
    return [r.asDict() for r in out.collect()]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    args = parser.parse_args()
    start, end = parse_utc(args.start), parse_utc(args.end)
    if start.second or start.microsecond or end.second or end.microsecond or end <= start:
        sys.exit("FROM/TO must be whole minutes with FROM < TO")

    s = load_settings()
    from streaming.lib.spark import build_spark

    spark = build_spark("replay_batch", s)
    bronze_max = bronze_max_event_time(spark, s.bronze_path, start)
    with psycopg.connect(s.postgres_dsn) as conn:
        live_max = conn.execute(LIVE_MAX_EVENT_SQL).fetchone()[0]
        cutoff = closed_cutoff(end, live_max, bronze_max)  # whole closed minutes only
        cur = conn.execute(LIVE_SQL, {"from": start, "cutoff": cutoff})
        names = [c.name for c in cur.description]
        live = [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
        dropped = conn.execute(DROPPED_SQL, {"from": start, "to": end}).fetchone()[0]

    replayed = replay_rows(spark, s.bronze_path, start, cutoff)
    spark.stop()
    print(f"live max(last_event_time)={live_max} bronze max(event_time)={bronze_max}")

    diffs = diff_candles(replayed, live)
    print(f"range [{start.isoformat()}, {end.isoformat()}) closed up to {cutoff.isoformat()}")
    print(f"-- live candles\n{LIVE_SQL}\n=> {len(live)} rows")
    print(f"-- replayed candles (bronze, dedupe on product_id+trade_id) => {len(replayed)} rows")
    print(f"-- rows dropped by watermark around the range\n{DROPPED_SQL}\n=> {dropped}")
    print(f"-- diff rows (full outer join, every column, exact) => {len(diffs)}")
    for d in diffs[:200]:
        print("DIFF " + json.dumps(d, default=str))
    summary = {
        "from": args.start,
        "to": args.end,
        "closed_until": cutoff.isoformat(),
        "live_rows": len(live),
        "replay_rows": len(replayed),
        "diff_rows": len(diffs),
        "dropped_by_watermark": int(dropped),
    }
    print("REPLAY " + json.dumps(summary))
    sys.exit(1 if diffs else 0)


if __name__ == "__main__":
    main()
