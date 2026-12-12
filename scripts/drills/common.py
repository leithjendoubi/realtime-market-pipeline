"""Shared helpers for the failure drills: evidence log, docker compose, SQL, Kafka, metrics.

Every drill prints its evidence and saves the same text to docs/drills/<T>.txt. Nothing here
invents numbers: every line comes from a command, a query or a metric scrape that is printed with
its result.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
import sys
import time
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg

from common.settings import Settings

REPO = Path(__file__).resolve().parents[2]
DRILL_DIR = REPO / "docs" / "drills"

DUPLICATES_SQL = """select product_id, bucket_start, count(*) from candles_1m
group by 1,2 having count(*) > 1"""
INVARIANTS_SQL = """select product_id, bucket_start from candles_1m
where not (low <= least(open, close)
  and greatest(open, close) <= high and low <= vwap and vwap <= high and volume > 0)"""
MISSING_SQL = """select p.product_id, m as missing_minute
from unnest(%(products)s::text[]) p(product_id)
cross join generate_series(%(from)s::timestamptz, %(to)s::timestamptz - interval '1 minute',
                           interval '1 minute') m
where not exists (select 1 from candles_1m c
                  where c.product_id = p.product_id and c.bucket_start = m)
order by 1, 2"""
PROGRESS_SQL = """select recorded_at, query_name, run_id, batch_id, input_rows,
       max_offsets_behind_latest as lag, rows_dropped_by_watermark as dropped
from ops.stream_progress
where recorded_at >= %(since)s and query_name = any(%(queries)s)
order by recorded_at"""
FRESHNESS_SQL = "select extract(epoch from now() - max(updated_at))::float as age_s from candles_1m"


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def iso(t: dt.datetime) -> str:
    return t.astimezone(dt.UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def floor_minute(t: dt.datetime) -> dt.datetime:
    return t.replace(second=0, microsecond=0)


class Evidence:
    """Collects everything printed during a drill and saves it to docs/drills/<name>.txt."""

    def __init__(self, name: str, title: str, s: Settings) -> None:
        self.name, self.title, self.s = name, title, s
        self.lines: list[str] = []
        self.results: list[tuple[bool, str]] = []
        self.started = utcnow()
        self.log(f"# Drill {name}: {title}")
        self.log(f"started {iso(self.started)}")

    # ---------------------------------------------------------------- output
    def log(self, *parts: object) -> None:
        line = " ".join(str(p) for p in parts)
        print(line, flush=True)
        self.lines.append(line)

    def section(self, title: str) -> None:
        self.log(f"\n== {title}  [{iso(utcnow())}]")

    def check(self, ok: bool, msg: str) -> bool:
        self.results.append((bool(ok), msg))
        self.log(("PASS " if ok else "FAIL ") + msg)
        return bool(ok)

    @property
    def passed(self) -> bool:
        return bool(self.results) and all(ok for ok, _ in self.results)

    def save(self) -> Path:
        n_ok = sum(ok for ok, _ in self.results)
        self.log(f"\nfinished {iso(utcnow())}")
        self.log(
            f"RESULT {self.name} {'PASS' if self.passed else 'FAIL'} {n_ok}/{len(self.results)}"
        )
        DRILL_DIR.mkdir(parents=True, exist_ok=True)
        path = DRILL_DIR / f"{self.name}.txt"
        path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")
        print(f"evidence saved to {path.relative_to(REPO)}")
        return path

    # ---------------------------------------------------------------- commands
    def run(
        self, cmd: list[str], timeout: float = 900, tail: int | None = 40, quiet: bool = False
    ) -> subprocess.CompletedProcess[str]:
        self.log(f"$ {' '.join(cmd)}")
        proc = subprocess.run(
            cmd,
            cwd=REPO,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        )
        out = (proc.stdout + proc.stderr).rstrip().splitlines()
        if not quiet:
            shown = out if tail is None else out[-tail:]
            if tail is not None and len(out) > tail:
                self.log(f"   ... ({len(out) - tail} earlier lines omitted)")
            for line in shown:
                self.log(f"   {line}")
        self.log(f"   (exit {proc.returncode})")
        return proc

    def compose(self, *args: str, **kw: Any) -> subprocess.CompletedProcess[str]:
        return self.run(["docker", "compose", *args], **kw)

    def py(self, module: str, *args: str, **kw: Any) -> subprocess.CompletedProcess[str]:
        return self.run([sys.executable, "-m", module, *args], **kw)

    # ---------------------------------------------------------------- SQL
    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        with psycopg.connect(self.s.postgres_dsn) as conn:
            cur = conn.execute(sql, params or {})
            names = [c.name for c in cur.description]
            return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]

    def sql(
        self, label: str, sql: str, params: dict[str, Any] | None = None, show: int = 20
    ) -> list[dict[str, Any]]:
        rows = self.query(sql, params)
        self.log(f"-- {label}\n{sql}")
        if params:
            self.log(f"   params: {_fmt(params)}")
        self.log(f"=> {len(rows)} rows")
        for r in rows[:show]:
            self.log(f"   {_fmt(r)}")
        if len(rows) > show:
            self.log(f"   ... {len(rows) - show} more")
        return rows

    def candle_health(self, label: str) -> tuple[int, int]:
        dups = self.sql(f"{label}: duplicate candles (must be 0 rows)", DUPLICATES_SQL)
        bad = self.sql(f"{label}: candle invariants (must be 0 rows)", INVARIANTS_SQL)
        return len(dups), len(bad)

    def freshness(self) -> float | None:
        age = self.query(FRESHNESS_SQL)[0]["age_s"]
        self.log(f"-- freshness: {FRESHNESS_SQL} => {age if age is None else round(age, 1)} s")
        return age

    def progress(self, since: dt.datetime, queries: tuple[str, ...] = ("candles_1m",), show=40):
        return self.sql(
            "stream progress", PROGRESS_SQL, {"since": since, "queries": list(queries)}, show=show
        )

    # ---------------------------------------------------------------- replay
    def replay(self, start: dt.datetime, end: dt.datetime) -> dict[str, Any] | None:
        proc = self.compose(
            "--profile",
            "tools",
            "run",
            "--rm",
            "spark-tools",
            "python",
            "-m",
            "streaming.jobs.replay_batch",
            "--from",
            iso(start),
            "--to",
            iso(end),
            timeout=1200,
            tail=80,
        )
        m = re.search(r"^REPLAY (\{.*\})$", proc.stdout, re.M)
        return {**json.loads(m.group(1)), "exit": proc.returncode} if m else None


def _fmt(d: dict[str, Any]) -> str:
    def f(v: Any) -> str:
        if isinstance(v, dt.datetime):
            return iso(v) if v.microsecond == 0 else v.astimezone(dt.UTC).isoformat()
        return str(v)

    return "{" + ", ".join(f"{k}={f(v)}" for k, v in d.items()) + "}"


def wait_for(
    ev: Evidence,
    desc: str,
    pred: Callable[[], Any],
    timeout: float,
    interval: float = 5.0,
) -> Any:
    """Poll `pred` until it returns something truthy; log how long it took."""
    t0 = time.monotonic()
    while True:
        try:
            value = pred()
        except Exception as exc:  # a dependency may be restarting during a drill
            value = None
            last_error = exc
        else:
            last_error = None
        if value:
            ev.log(f"   waited {time.monotonic() - t0:.0f}s for: {desc}")
            return value
        if time.monotonic() - t0 > timeout:
            ev.log(
                f"   TIMEOUT after {timeout:.0f}s waiting for: {desc} (last error: {last_error})"
            )
            return None
        time.sleep(interval)


def end_offsets(s: Settings, topic: str) -> dict[int, int]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap_servers,
            "group.id": f"drill-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return {
            p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in sorted(parts)
        }
    finally:
        c.close()


def read_range(s: Settings, topic: str, start: dict[int, int], end: dict[int, int]) -> list[Any]:
    """Messages in [start, end) per partition (small ranges only)."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap_servers,
            "group.id": f"drill-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    want = {p: (start.get(p, 0), hi) for p, hi in end.items() if hi > start.get(p, 0)}
    out: list[Any] = []
    try:
        c.assign([TopicPartition(topic, p, lo) for p, (lo, _) in want.items()])
        deadline = time.monotonic() + 30
        done: set[int] = set()
        while len(done) < len(want) and time.monotonic() < deadline:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            p, o = msg.partition(), msg.offset()
            if o < want[p][1]:
                out.append(msg)
            if o >= want[p][1] - 1:
                done.add(p)
    finally:
        c.close()
    return out


def producer_metrics(s: Settings) -> dict[str, float]:
    """Scrape the producer's /metrics; sum each metric over its labels."""
    url = f"http://localhost:{s.producer_metrics_port}/metrics"
    with urllib.request.urlopen(url, timeout=5) as r:
        text = r.read().decode()
    out: dict[str, float] = {}
    for line in text.splitlines():
        if not line.startswith("producer_"):
            continue
        name_labels, _, value = line.rpartition(" ")
        name = name_labels.split("{", 1)[0]
        if name.endswith("_created"):
            continue
        out[name] = out.get(name, 0.0) + float(value)
    return out


METRIC_KEYS = (
    "producer_trades_received_total",
    "producer_duplicates_dropped_total",
    "producer_trades_produced_total",
    "producer_delivery_errors_total",
    "producer_dlq_total",
    "producer_reconnects_total",
    "producer_last_gap_seconds",
    "producer_gap_seconds_total",
    "producer_ws_connected",
    "producer_seconds_since_last_trade",
)


def log_metrics(ev: Evidence, label: str) -> dict[str, float]:
    m = producer_metrics(ev.s)
    ev.log(f"-- producer /metrics ({label})")
    for k in METRIC_KEYS:
        if k in m:
            ev.log(f"   {k} = {m[k]:g}")
    return m
