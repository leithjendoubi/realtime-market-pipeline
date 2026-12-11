"""Measure end-to-end latency (NFR-01) and throughput, printing the queries that produced them.

    uv run python -m scripts.measure [--minutes 60]

Numbers in README/LinkedIn come only from this output.
"""

from __future__ import annotations

import argparse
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
where recorded_at >= now() - make_interval(mins => %(minutes)s)
group by 1 order by 1"""
PROMQL = 'sum(rate(kafka_topic_partition_current_offset{topic="market.trades.v1"}[5m]))'


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=60)
    args = parser.parse_args()
    s = load_settings()
    params = {"minutes": args.minutes}
    latency_sql = LATENCY_SQL.read_text(encoding="utf-8")
    with psycopg.connect(s.postgres_dsn) as conn:
        cur = conn.execute(latency_sql, params)
        lat = dict(zip([c.name for c in cur.description], cur.fetchone(), strict=True))
        cur = conn.execute(THROUGHPUT_SQL, params)
        cols = [c.name for c in cur.description]
        thr = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    url = f"{s.prometheus_url}/api/v1/query?" + urllib.parse.urlencode({"query": PROMQL})
    with urllib.request.urlopen(url, timeout=10) as resp:
        result = json.load(resp)["data"]["result"]
    prom_rate = float(result[0]["value"][1]) if result else None

    print(f"-- latency ({LATENCY_SQL.relative_to(LATENCY_SQL.parents[2])}, minutes={args.minutes})")
    print(latency_sql.strip())
    print(f"=> {lat}\n")
    print(f"-- throughput from ops.stream_progress (minutes={args.minutes})\n{THROUGHPUT_SQL}")
    for row in thr:
        print(f"=> {row}")
    print(f"\n-- throughput into Kafka (PromQL)\n{PROMQL}\n=> {prom_rate} events/s")
    summary = {
        "minutes": args.minutes,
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
