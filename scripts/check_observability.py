"""M5 gate: dashboards, datasources, stream progress and throughput. Runs on the host.

uv run python -m scripts.check_observability
"""

from __future__ import annotations

import json
import sys
import urllib.parse

import psycopg

from common.settings import Settings, load_settings
from scripts.check_stack import _get_json, check_grafana, require

DASHBOARDS = {"rmp-market": "Real-time market", "rmp-health": "Pipeline health"}
PROGRESS_SQL = """select query_name, count(*) as rows_last_minute,
       count(max_offsets_behind_latest) as rows_with_lag,
       max(recorded_at) as newest, max(max_offsets_behind_latest) as max_lag
from ops.stream_progress where recorded_at >= now() - interval '1 minute'
group by 1 order by 1"""
PROMQL = 'sum(rate(kafka_topic_partition_current_offset{topic="market.trades.v1"}[1m]))'


def check_dashboards(s: Settings) -> str:
    auth = (s.grafana_admin_user, s.grafana_admin_password)
    found = _get_json(f"{s.grafana_url}/api/search?type=dash-db", auth)
    uids = {d["uid"]: d["title"] for d in found}  # type: ignore[union-attr]
    print(f"/api/search -> {uids}")
    for uid, title in DASHBOARDS.items():
        require(uids.get(uid) == title, f"dashboard {uid} missing")
        dash = _get_json(f"{s.grafana_url}/api/dashboards/uid/{uid}", auth)
        meta = dash["meta"]  # type: ignore[index]
        print(
            f"  {uid}: provisioned={meta.get('provisioned')} panels="
            f"{len(dash['dashboard']['panels'])}"
        )  # type: ignore[index]
        require(meta.get("provisioned"), f"{uid} is not provisioned from files")
    return "both dashboards provisioned"


def check_progress(s: Settings) -> str:
    with psycopg.connect(s.postgres_dsn) as conn:
        cur = conn.execute(PROGRESS_SQL)
        cols = [c.name for c in cur.description]
        rows = {r[0]: dict(zip(cols, r, strict=True)) for r in cur.fetchall()}
    print(PROGRESS_SQL)
    for r in rows.values():
        print(f"=> {r}")
    for q in ("bronze_ingest", "candles_1m"):
        require(q in rows, f"no progress rows for {q} in the last minute")
        require(rows[q]["rows_with_lag"] > 0, f"{q}: lag is null")
    return "progress rows with lag for both queries"


def check_throughput(s: Settings) -> str:
    url = f"{s.prometheus_url}/api/v1/query?" + urllib.parse.urlencode({"query": PROMQL})
    data = _get_json(url)
    result = data["data"]["result"]  # type: ignore[index]
    value = float(result[0]["value"][1]) if result else 0.0
    print(f"{PROMQL} => {value}")
    require(value > 0, "throughput is 0")
    return f"{value:.1f} events/s"


def main() -> None:
    s = load_settings()
    checks = [
        ("grafana + datasources", check_grafana),
        ("dashboards", check_dashboards),
        ("stream progress", check_progress),
        ("throughput", check_throughput),
    ]
    failed = 0
    for name, fn in checks:
        print(f"\n== {name}")
        try:
            print(f"PASS {name}: {fn(s)}")
        except Exception as exc:
            failed += 1
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    print(
        "CHECK_OBSERVABILITY " + json.dumps({"passed": len(checks) - failed, "total": len(checks)})
    )
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
