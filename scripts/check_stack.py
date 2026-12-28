"""M1 gate checks for the infrastructure stack. Prints evidence; exits 1 if any check fails.

uv run python -m scripts.check_stack
"""

from __future__ import annotations

import base64
import json
import re
import subprocess
import sys
import urllib.request
from collections.abc import Callable

import psycopg
from psycopg import sql

from common.settings import Settings, load_settings
from scripts.s3sig import signed_get

DAY_MS = 86_400_000
EXPECTED_TABLES = (
    "public.candles_1m",
    "public.alerts",
    "ops.stream_progress",
    "ops.feed_gaps",
    "ops.planted_sales",
    "treasury.sales",
    "treasury.sale_checks",
)


class CheckFailedError(AssertionError):
    """A gate check did not hold."""


def require(cond: object, message: str = "check failed") -> None:
    """Like assert, but never stripped by `python -O`."""
    if not cond:
        raise CheckFailedError(message)


def expected_topics(s: Settings) -> dict[str, tuple[int, int]]:
    """topic -> (partitions, retention.ms), spec §5."""
    return {
        s.topic_trades: (3, 7 * DAY_MS),
        s.topic_dlq: (1, 14 * DAY_MS),
        s.topic_alerts: (1, 7 * DAY_MS),
        s.topic_sales: (1, 7 * DAY_MS),
        s.topic_sales_dlq: (1, 14 * DAY_MS),
        s.topic_price_alerts: (1, 7 * DAY_MS),
        s.topic_feed_gaps: (1, 7 * DAY_MS),
    }


def parse_describe(text: str) -> dict[str, tuple[int, int | None]]:
    """Parse `kafka-topics.sh --describe` summary lines into topic -> (partitions, retention.ms)."""
    out: dict[str, tuple[int, int | None]] = {}
    for line in text.splitlines():
        m = re.match(r"^Topic:\s*(\S+)\s+TopicId:.*PartitionCount:\s*(\d+)", line)
        if m:
            r = re.search(r"retention\.ms=(\d+)", line)
            out[m.group(1)] = (int(m.group(2)), int(r.group(1)) if r else None)
    return out


def check_topics(s: Settings) -> str:
    res = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
            "--exclude-internal",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    print(res.stdout.strip())
    found = parse_describe(res.stdout)
    for topic, want in expected_topics(s).items():
        require(found.get(topic) == want, f"{topic}: want {want}, got {found.get(topic)}")
    return f"{len(expected_topics(s))} topics with expected partitions and retention"


def check_bucket(s: Settings) -> str:
    status, body = signed_get(s.s3_endpoint, "/", s.s3_access_key, s.s3_secret_key, s.s3_region)
    require(status == 200, f"ListBuckets HTTP {status}: {body[:300]!r}")
    names = re.findall(rb"<Name>([^<]+)</Name>", body)
    print(f"ListBuckets -> {[n.decode() for n in names]}")
    status, body = signed_get(
        s.s3_endpoint,
        f"/{s.lake_bucket}",
        s.s3_access_key,
        s.s3_secret_key,
        s.s3_region,
        query={"list-type": "2"},
    )
    require(status == 200, f"ListObjectsV2 {s.lake_bucket} HTTP {status}: {body[:300]!r}")
    return f"bucket {s.lake_bucket} listable via S3 API"


def check_tables(s: Settings) -> str:
    with psycopg.connect(s.postgres_dsn, connect_timeout=5) as conn:
        tables = conn.execute(
            "select table_schema || '.' || table_name from information_schema.tables "
            "where table_schema in ('public','ops','treasury') order by 1"
        ).fetchall()
        hyper = conn.execute(
            "select hypertable_name from timescaledb_information.hypertables"
        ).fetchall()
        role = conn.execute("select rolname from pg_roles where rolname = 'grafana_ro'").fetchall()
    tables_l = [t[0] for t in tables]
    print(f"tables={tables_l} hypertables={[h[0] for h in hyper]} roles={[r[0] for r in role]}")
    for t in EXPECTED_TABLES:
        require(t in tables_l, f"missing table {t}")
    require(("candles_1m",) in hyper, "candles_1m is not a hypertable")
    require(role, "role grafana_ro missing")
    with psycopg.connect(
        host=s.postgres_host,
        port=s.postgres_port,
        dbname=s.postgres_db,
        user="grafana_ro",
        password=s.grafana_db_password,
        connect_timeout=5,
    ) as conn:
        for t in EXPECTED_TABLES:
            conn.execute(sql.SQL("select 1 from {} limit 1").format(sql.Identifier(*t.split("."))))
    return f"{len(EXPECTED_TABLES)} tables readable by grafana_ro, candles_1m is a hypertable"


def _get_json(url: str, auth: tuple[str, str] | None = None, body: object = None) -> object:
    """GET, or POST `body` as JSON if there is one."""
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data)
    if data:
        req.add_header("Content-Type", "application/json")
    if auth:
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def check_grafana(s: Settings) -> str:
    health = _get_json(f"{s.grafana_url}/api/health")
    print(f"grafana /api/health -> {health}")
    require(isinstance(health, dict) and health.get("database") == "ok", "grafana db")
    auth = (s.grafana_admin_user, s.grafana_admin_password)
    sources = _get_json(f"{s.grafana_url}/api/datasources", auth)
    require(isinstance(sources, list))
    for ds in sources:
        res = _get_json(f"{s.grafana_url}/api/datasources/uid/{ds['uid']}/health", auth)
        print(f"datasource {ds['name']} ({ds['type']}) -> {res}")
        require(isinstance(res, dict) and res.get("status") == "OK", f"{ds['name']} unhealthy")
    require({d["uid"] for d in sources} >= {"prometheus", "timescaledb"})
    return f"grafana ok, {len(sources)} datasources healthy"


def check_prometheus(s: Settings, jobs: tuple[str, ...] = ("kafka-exporter",)) -> str:
    data = _get_json(f"{s.prometheus_url}/api/v1/targets")
    require(isinstance(data, dict))
    targets = data["data"]["activeTargets"]
    health = {t["labels"]["job"]: t["health"] for t in targets}
    print(f"prometheus targets -> {health}")
    for job in jobs:
        require(health.get(job) == "up", f"target {job} is {health.get(job)}")
    return f"targets up: {', '.join(jobs)}"


def main() -> None:
    s = load_settings()
    checks: list[tuple[str, Callable[[Settings], str]]] = [
        ("kafka topics", check_topics),
        ("s3 bucket", check_bucket),
        ("timescale schema", check_tables),
        ("grafana", check_grafana),
        ("prometheus", check_prometheus),
    ]
    failed = 0
    for name, fn in checks:
        print(f"\n== {name}")
        try:
            print(f"PASS {name}: {fn(s)}")
        except Exception as exc:  # report every check, then fail
            failed += 1
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
