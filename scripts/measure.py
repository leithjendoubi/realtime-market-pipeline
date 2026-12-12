"""Measure end-to-end latency (NFR-01) and throughput, printing the queries that produced them.

    uv run python -m scripts.measure [--minutes 60]
    uv run python -m scripts.measure --from 2026-12-12T21:10:00Z --to 2026-12-12T22:10:00Z

The window is [from, to): by default the last --minutes up to now; a fixed window makes a number
reproducible, e.g. a clean hour without failure drills in it.

Numbers in README/LinkedIn come only from this output.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

import psycopg

from common.settings import load_settings

LATENCY_SQL = Path(__file__).resolve().parents[1] / "sql" / "queries" / "latency.sql"
THROUGHPUT_SQL = """select query_name,
       count(*) as batches,
       round(sum(input_rows)::numeric
             / nullif(extract(epoch from max(recorded_at) - min(recorded_at)), 0), 1)
         as events_per_s,
       round(avg(batch_duration_ms)) as avg_batch_ms,
       max(max_offsets_behind_latest) as max_lag
from ops.stream_progress
where recorded_at >= %(from)s and recorded_at < %(to)s
group by 1 order by 1"""
PROMQL = 'sum(rate(kafka_topic_partition_current_offset{{topic="market.trades.v1"}}[{minutes}m]))'


def parse_ts(value: str) -> dt.datetime:
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise argparse.ArgumentTypeError(f"timestamp needs a timezone, e.g. Z: {value}")
    return t.astimezone(dt.UTC)


def window(
    minutes: int, start: dt.datetime | None, end: dt.datetime | None, now: dt.datetime
) -> tuple[dt.datetime, dt.datetime]:
    """[from, to): explicit bounds win; otherwise the last `minutes` before `to` (default now)."""
    end = end or now
    start = start or end - dt.timedelta(minutes=minutes)
    if start >= end:
        raise ValueError(f"empty window: from {start} is not before to {end}")
    return start, end


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--from", dest="start", type=parse_ts, default=None)
    parser.add_argument("--to", dest="end", type=parse_ts, default=None)
    args = parser.parse_args()
    s = load_settings()
    start, end = window(args.minutes, args.start, args.end, dt.datetime.now(dt.UTC))
    minutes = round((end - start).total_seconds() / 60)
    params = {"from": start, "to": end}
    promql = PROMQL.format(minutes=minutes)
    label = f"from={start.isoformat()} to={end.isoformat()}"
    latency_sql = LATENCY_SQL.read_text(encoding="utf-8")
    with psycopg.connect(s.postgres_dsn) as conn:
        cur = conn.execute(latency_sql, params)
        lat = dict(zip([c.name for c in cur.description], cur.fetchone(), strict=True))
        cur = conn.execute(THROUGHPUT_SQL, params)
        cols = [c.name for c in cur.description]
        thr = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    url = f"{s.prometheus_url}/api/v1/query?" + urllib.parse.urlencode(
        {"query": promql, "time": f"{end.timestamp():.3f}"}
    )
    with urllib.request.urlopen(url, timeout=10) as resp:
        result = json.load(resp)["data"]["result"]
    prom_rate = float(result[0]["value"][1]) if result else None

    print(f"-- latency ({LATENCY_SQL.relative_to(LATENCY_SQL.parents[2])}, {label})")
    print(latency_sql.strip())
    print(f"=> {lat}\n")
    print(f"-- throughput from ops.stream_progress ({label})\n{THROUGHPUT_SQL}")
    for row in thr:
        print(f"=> {row}")
    print(
        f"\n-- throughput into Kafka (PromQL, evaluated at to)\n{promql}\n=> {prom_rate} events/s"
    )
    summary = {
        "from": start.isoformat(),
        "to": end.isoformat(),
        "minutes": minutes,
        "candles": lat["candles"],
        "latency_p50_s": float(lat["p50_s"]) if lat["p50_s"] is not None else None,
        "latency_p95_s": float(lat["p95_s"]) if lat["p95_s"] is not None else None,
        "kafka_events_per_s": round(prom_rate, 2) if prom_rate is not None else None,
        "spark_events_per_s": {r["query_name"]: float(r["events_per_s"] or 0) for r in thr},
    }
    print("MEASURE " + json.dumps(summary))
    ok = lat["candles"] and prom_rate is not None and prom_rate > 0 and thr
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
