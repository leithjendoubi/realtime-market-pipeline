"""Failure drills T1-T6 (spec §7) and T7-T10 (spec §13).

Each takes an Evidence log and records PASS/FAIL checks.

Order: T6 first on a clean hour, then T7, T1, T2, T3, T5, T8, T9, T10, and T4 last (late
injections make their minutes differ in replay by design).
"""

from __future__ import annotations

import datetime as dt
import json
import random
import re
import time
import urllib.request
from decimal import Decimal

import psycopg

from scripts.drills.common import (
    MISSING_SQL,
    Evidence,
    end_offsets,
    floor_minute,
    iso,
    log_metrics,
    read_range,
    utcnow,
    wait_for,
)
from treasury.generator import MarketFeed, make_sale, publish
from treasury.kafka import Sender, make_sink

CAUGHT_UP_SQL = """select query_name, max(recorded_at) as newest,
       (array_agg(max_offsets_behind_latest order by recorded_at desc))[1] as latest_lag
from ops.stream_progress where recorded_at >= %(since)s group by 1 order by 1"""
DROPPED_TOTAL_SQL = """select coalesce(sum(rows_dropped_by_watermark), 0) as dropped
from ops.stream_progress where query_name = 'candles_1m' and recorded_at >= %(since)s"""


def _caught_up(ev: Evidence, since: dt.datetime, queries=("bronze_ingest", "candles_1m")):
    rows = {r["query_name"]: r for r in ev.query(CAUGHT_UP_SQL, {"since": since})}
    return all(q in rows and rows[q]["latest_lag"] == 0 for q in queries) and rows


def _wait_caught_up(ev: Evidence, since: dt.datetime, timeout: float = 300) -> bool:
    rows = wait_for(
        ev,
        "both queries report lag (maxOffsetsBehindLatest) = 0 in a batch after " + iso(since),
        lambda: _caught_up(ev, since),
        timeout,
    )
    if rows:
        for r in rows.values():
            ev.log(
                f"   {r['query_name']}: newest progress {iso(r['newest'])} lag={r['latest_lag']}"
            )
    return bool(rows)


def _missing(ev: Evidence, start: dt.datetime, end: dt.datetime) -> list[dict]:
    return ev.sql(
        "missing minutes per product (quiet minutes are gaps, never zero-filled)",
        MISSING_SQL,
        {"products": list(ev.s.products), "from": start, "to": end},
        show=60,
    )


def _replay_check(ev: Evidence, start: dt.datetime, end: dt.datetime, what: str) -> dict | None:
    """Wait until [start, end) is closed live and in bronze, then replay it and expect 0 diffs."""
    ready_at = end + dt.timedelta(seconds=150)  # watermark 30 s + bronze lag (seen ~85 s) + margin
    pause = (ready_at - utcnow()).total_seconds()
    if pause > 0:
        ev.log(f"   waiting {pause:.0f}s until {iso(end)} is closed in candles_1m and in bronze")
        time.sleep(pause)
    result = ev.replay(start, end)
    ev.log(f"   replay summary: {result}")
    ok = (
        result is not None
        and result["exit"] == 0
        and result["diff_rows"] == 0
        and result["closed_until"].startswith(iso(end).rstrip("Z"))
        and result["live_rows"] > 0
    )
    ev.check(ok, f"replay of {what} [{iso(start)}, {iso(end)}) equals candles_1m: 0 diff rows")
    return result


# ------------------------------------------------------------------------------------------ T1
def _running_jobs(ui: str) -> list[int]:
    with urllib.request.urlopen(f"{ui}/api/v1/applications", timeout=3) as r:
        app = json.load(r)[0]["id"]
    url = f"{ui}/api/v1/applications/{app}/jobs?status=running"
    with urllib.request.urlopen(url, timeout=3) as r:
        return [j["jobId"] for j in json.load(r)]


def t1(ev: Evidence) -> None:
    """Kill spark-candles mid-batch, restart it: resumes from checkpoint, 0 dups, 0 gaps."""
    s = ev.s
    ev.section("before")
    ev.candle_health("before")
    ev.progress(utcnow() - dt.timedelta(seconds=30))

    ev.section("kill spark-candles while a micro-batch is running")
    jobs = wait_for(
        ev,
        f"a running Spark job on {s.spark_candles_ui_url} (= a micro-batch in flight)",
        lambda: _running_jobs(s.spark_candles_ui_url),
        timeout=120,
        interval=0.3,
    )
    ev.log(f"   running Spark job ids at kill time: {jobs}")
    killed_at = utcnow()
    ev.compose("kill", "spark-candles")
    ev.check(bool(jobs), "killed while a Spark job (micro-batch) was running")
    ev.compose("ps", "-a", "spark-candles")
    ev.log("   stream down for 30 s while trades keep arriving in Kafka")
    time.sleep(30)

    ev.section("restart")
    restarted_at = utcnow()
    ev.compose("start", "spark-candles")
    ev.check(_wait_caught_up(ev, restarted_at, timeout=300), "restarted query caught up (lag 0)")
    rows = ev.progress(killed_at - dt.timedelta(seconds=20))
    runs = list(dict.fromkeys(r["run_id"] for r in rows))
    after = [r["batch_id"] for r in rows if r["recorded_at"] > restarted_at]
    before = [r["batch_id"] for r in rows if r["recorded_at"] <= killed_at]
    ev.log(f"   run ids: {runs}")
    ev.log(
        f"   last batch before kill: {max(before) if before else None}; "
        f"first batch after restart: {min(after) if after else None}"
    )
    ev.check(
        len(runs) >= 2 and bool(before) and bool(after) and min(after) <= max(before) + 2,
        "new run resumed from the checkpoint (batch ids continue, no restart from 0)",
    )

    ev.section("after")
    window_start = floor_minute(killed_at) - dt.timedelta(minutes=2)
    window_end = floor_minute(restarted_at) + dt.timedelta(minutes=2)
    wait_s = (window_end + dt.timedelta(seconds=45) - utcnow()).total_seconds()
    if wait_s > 0:
        ev.log(f"   waiting {wait_s:.0f}s until the minutes around the kill are closed")
        time.sleep(wait_s)
    dups, bad = ev.candle_health("after")
    ev.check(dups == 0, "0 duplicate candles")
    ev.check(bad == 0, "0 invariant violations")
    missing = _missing(ev, window_start, window_end)
    btc_missing = [m for m in missing if m["product_id"] == s.products[0]]
    ev.check(not btc_missing, f"0 missing minutes for {s.products[0]} around the kill")
    _replay_check(ev, window_start, window_end, "the minutes around the kill")


# ------------------------------------------------------------------------------------------ T2
def t2(ev: Evidence, outage_s: int = 120) -> None:
    """Stop (freeze) the producer for 2 min: gap visible + logged, lag back to 0."""
    ev.section("before")
    m0 = log_metrics(ev, "before")
    ev.freshness()

    ev.section(f"pause the producer for {outage_s} s")
    ev.log(
        "   `docker compose pause` freezes the process (SIGSTOP via cgroup freezer): no trades are "
        "read or produced, and the Coinbase socket goes stale, exactly like a hung producer."
    )
    paused_at = utcnow()
    ev.compose("pause", "producer")
    time.sleep(outage_s)
    resumed_at = utcnow()
    ev.compose("unpause", "producer")

    ev.section("recovery")
    m1 = wait_for(
        ev,
        "producer reconnected and logged the gap (reconnects counter grew)",
        lambda: (
            (m := log_metrics(ev, "polling"))
            and m.get("producer_reconnects_total", 0) > m0.get("producer_reconnects_total", 0)
            and m.get("producer_ws_connected") == 1
            and m
        ),
        timeout=180,
        interval=10,
    ) or log_metrics(ev, "after")
    logs = ev.compose(
        "logs",
        "--no-color",
        "--since",
        iso(paused_at - dt.timedelta(seconds=5)),
        "producer",
        tail=None,
        quiet=True,
    )
    lines = [
        ln
        for ln in logs.stdout.splitlines()
        if re.search(r"disconnected|reconnected|subscribed", ln)
    ]
    for ln in lines[:20]:
        ev.log(f"   log: {ln}")
    gaps = [float(x) for x in re.findall(r"event=reconnected gap_s=([\d.]+)", logs.stdout)]
    ev.check(
        bool(gaps) and max(gaps) >= outage_s * 0.8,
        f"reconnect logged with its gap duration (gap_s={gaps}, outage {outage_s} s)",
    )
    ev.check(
        m1.get("producer_reconnects_total", 0) > m0.get("producer_reconnects_total", 0),
        "producer_reconnects_total increased (visible on the Pipeline health dashboard)",
    )
    ev.log(
        "   duplicates dropped during recovery (snapshot replay):",
        m1.get("producer_duplicates_dropped_total", 0)
        - m0.get("producer_duplicates_dropped_total", 0),
    )
    ev.check(_wait_caught_up(ev, resumed_at, timeout=300), "lag returned to 0 for both queries")

    ev.section("gap in the candles")
    end = floor_minute(resumed_at) + dt.timedelta(minutes=2)
    wait_s = (end + dt.timedelta(seconds=45) - utcnow()).total_seconds()
    if wait_s > 0:
        time.sleep(wait_s)
    start = floor_minute(paused_at) - dt.timedelta(minutes=1)
    missing = _missing(ev, start, end)
    ev.log(
        "   Note: on re-subscribe Coinbase sends a snapshot of recent trades; trades from the "
        "outage that it contains are produced (late, deduplicated) and may fill outage minutes. "
        "Minutes listed above are real gaps and stay gaps (never zero-filled)."
    )
    ev.sql(
        "candles over the outage window",
        """select product_id, bucket_start, trade_count, last_event_time, updated_at
from candles_1m where bucket_start >= %(from)s and bucket_start < %(to)s order by 1, 2""",
        {"from": start, "to": end},
        show=60,
    )
    dups, bad = ev.candle_health("after")
    ev.check(dups == 0 and bad == 0, "0 duplicate candles and 0 invariant violations")
    ev.log(f"   {len(missing)} missing product-minutes in [{iso(start)}, {iso(end)})")


# ------------------------------------------------------------------------------------------ T3
def t3(ev: Evidence, rounds: int = 2) -> None:
    """Inject malformed messages: DLQ with error_reason; pipeline keeps running."""
    s = ev.s
    ev.section("before")
    dlq0 = end_offsets(s, s.topic_dlq)
    ev.log(f"   {s.topic_dlq} end offsets: {dlq0}")
    ev.freshness()

    ev.section("inject")
    proc = ev.py("scripts.inject", "malformed", "--count", str(rounds))
    ev.check(proc.returncode == 0, "inject script delivered every malformed message to the DLQ")

    ev.section("after")
    dlq1 = end_offsets(s, s.topic_dlq)
    added = sum(dlq1.values()) - sum(dlq0.values())
    ev.log(f"   {s.topic_dlq} end offsets: {dlq1} (+{added})")
    msgs = read_range(s, s.topic_dlq, dlq0, dlq1)
    reasons = []
    for msg in msgs:
        headers = {k: v.decode() for k, v in (msg.headers() or [])}
        reasons.append(headers.get("error_reason"))
        ev.log(
            f"   dlq p{msg.partition()}@{msg.offset()} headers={headers} "
            f"value={msg.value()[:100]!r}"
        )
    ev.check(added == 4 * rounds, f"{4 * rounds} new DLQ messages")
    ev.check(all(reasons) and len(reasons) == added, "every DLQ message has an error_reason header")
    time.sleep(20)
    age = ev.freshness()
    ev.check(age is not None and age < 15, "candles keep updating (newest upsert < 15 s old)")
    ps = ev.compose(
        "ps",
        "--format",
        "{{.Service}} {{.State}} {{.Status}}",
        "producer",
        "spark-bronze",
        "spark-candles",
    )
    ev.check(ps.stdout.count("running") == 3, "producer and both Spark jobs still running")
    dups, bad = ev.candle_health("after")
    ev.check(dups == 0 and bad == 0, "0 duplicate candles and 0 invariant violations")


# ------------------------------------------------------------------------------------------ T4
def t4(ev: Evidence, product: str | None = None) -> None:
    """Inject events 20 s and 5 min late: first counted, second dropped and counted as dropped."""
    s = ev.s
    product = product or s.products[0]
    ev.section("before")
    since = utcnow() - dt.timedelta(seconds=5)
    d0 = ev.sql(
        "rows dropped by watermark so far",
        DROPPED_TOTAL_SQL,
        {"since": since - dt.timedelta(hours=24)},
    )[0]["dropped"]

    ev.section("inject")
    proc = ev.py("scripts.inject", "late", "--delay", "20", "--delay", "300", "--product", product)
    ev.check(proc.returncode == 0, "both late events delivered to market.trades.v1")
    events = [json.loads(m) for m in re.findall(r"event=(\{.*\})$", proc.stdout, re.M)]
    by_delay = {}
    for e in events:
        delay = int(e["trade_id"].split("-")[2].rstrip("s"))
        by_delay[delay] = e
    on_time, too_late = by_delay[20], by_delay[300]
    t_on = dt.datetime.fromisoformat(on_time["event_time"].replace("Z", "+00:00"))
    t_late = dt.datetime.fromisoformat(too_late["event_time"].replace("Z", "+00:00"))

    ev.section("dropped-rows metric")
    rows = wait_for(
        ev,
        "a candles_1m progress row with rows_dropped_by_watermark > 0 after the injection",
        lambda: ev.query(DROPPED_TOTAL_SQL, {"since": since})[0]["dropped"],
        timeout=120,
    )
    ev.progress(since)
    ev.check(
        bool(rows) and rows >= 1,
        f"numRowsDroppedByWatermark counted the 5-min-late event (since injection: {rows}; "
        f"total before: {d0})",
    )

    ev.section("replay: which late event made it into the live candle")
    start = floor_minute(min(t_on, t_late))
    end = floor_minute(max(t_on, t_late)) + dt.timedelta(minutes=1)
    ready_at = end + dt.timedelta(seconds=150)
    pause = (ready_at - utcnow()).total_seconds()
    if pause > 0:
        ev.log(f"   waiting {pause:.0f}s until {iso(end)} is closed live and in bronze")
        time.sleep(pause)
    result = ev.replay(start, end)
    ev.log(f"   replay summary: {result}")
    diffs = [json.loads(m.group(1)) for ln in ev.lines if (m := re.search(r"DIFF (\{.*\})$", ln))]
    late_minute = iso(floor_minute(t_late))
    on_minute = iso(floor_minute(t_on))
    late_diff = [
        d for d in diffs if d["product_id"] == product and d["bucket_start"] == late_minute
    ]
    on_diff = [d for d in diffs if d["product_id"] == product and d["bucket_start"] == on_minute]
    ev.log(f"   diff for the 5-min-late minute {late_minute}: {late_diff}")
    ev.log(f"   diff for the 20-s-late minute {on_minute}: {on_diff}")
    ev.check(not on_diff, f"20-s-late event is in the live candle {on_minute} (replay == live)")
    expected_vol = Decimal(too_late["size"])
    ok_late = False
    if len(late_diff) == 1 and late_diff[0]["side"] == "both":
        cols = late_diff[0]["columns"]
        tc, vol = cols.get("trade_count"), cols.get("volume")
        ok_late = (
            tc is not None
            and vol is not None
            and int(tc[0]) - int(tc[1]) == 1
            and Decimal(vol[0]) - Decimal(vol[1]) == expected_vol
        )
    ok_late = ok_late and (result or {}).get("diff_rows") == 1
    ev.check(
        ok_late,
        f"5-min-late event is NOT in the live candle {late_minute}: replay (from bronze) "
        f"differs by exactly that one trade (trade_count +1, volume +{expected_vol})",
    )
    ev.log(
        "   By design: bronze keeps every event, the live stream drops events older than its "
        "watermark, so a replay of this minute differs from candles_1m (see docs/drills.md)."
    )


# ------------------------------------------------------------------------------------------ T5
def t5(ev: Evidence) -> None:
    """Restart the Kafka broker: producer retries, offsets continue, nothing lost."""
    s = ev.s
    ev.section("before")
    off0 = end_offsets(s, s.topic_trades)
    ev.log(f"   {s.topic_trades} end offsets: {off0}")
    m0 = log_metrics(ev, "before")

    ev.section("restart kafka")
    t_restart = utcnow()
    ev.compose("restart", "kafka", timeout=300)
    up = wait_for(
        ev,
        "kafka healthy",
        lambda: (
            "healthy" in ev.compose("ps", "--format", "{{.Status}}", "kafka", quiet=True).stdout
        ),
        timeout=180,
    )
    ev.check(bool(up), "kafka back and healthy")
    t_up = utcnow()

    ev.section("after")
    off1 = wait_for(
        ev,
        "end offsets grow past the pre-restart offsets",
        lambda: (
            (o := end_offsets(s, s.topic_trades)) and sum(o.values()) > sum(off0.values()) and o
        ),
        timeout=120,
    )
    ev.log(f"   {s.topic_trades} end offsets: {off1}")
    ev.check(
        bool(off1) and all(off1[p] >= off0[p] for p in off0),
        "offsets continue from where they were (no reset, no truncation)",
    )
    time.sleep(30)
    m1 = log_metrics(ev, "after")
    logs = ev.compose(
        "logs",
        "--no-color",
        "--since",
        iso(t_restart - dt.timedelta(seconds=2)),
        "producer",
        tail=None,
        quiet=True,
    )
    for ln in [
        x for x in logs.stdout.splitlines() if re.search(r"(?i)kafka|broker|error|retry|deliver", x)
    ][:15]:
        ev.log(f"   log: {ln}")
    errs = m1.get("producer_delivery_errors_total", 0) - m0.get("producer_delivery_errors_total", 0)
    recv = m1.get("producer_trades_received_total", 0) - m0.get("producer_trades_received_total", 0)
    dup = m1.get("producer_duplicates_dropped_total", 0) - m0.get(
        "producer_duplicates_dropped_total", 0
    )
    prod = m1.get("producer_trades_produced_total", 0) - m0.get("producer_trades_produced_total", 0)
    ev.log(
        f"   during the drill: received={recv:g} duplicates_dropped={dup:g} "
        f"produced(acked)={prod:g} delivery_errors={errs:g}"
    )
    ev.check(
        errs == 0, "0 messages finally failed delivery (librdkafka retried through the outage)"
    )
    ev.check(prod > 0, "producer kept producing after the restart")
    ev.compose(
        "ps",
        "--format",
        "{{.Service}} {{.State}} {{.Status}}",
        "producer",
        "spark-bronze",
        "spark-candles",
    )
    ev.check(_wait_caught_up(ev, t_up, timeout=420), "both Spark queries caught up (lag 0)")
    proc = ev.compose(
        "--profile",
        "tools",
        "run",
        "--rm",
        "spark-tools",
        "python",
        "-m",
        "scripts.check_bronze",
        timeout=900,
        tail=30,
    )
    ev.check(proc.returncode == 0, "bronze: 0 duplicate and 0 missing (partition, offset) pairs")
    start = floor_minute(t_restart) - dt.timedelta(minutes=2)
    end = floor_minute(t_up) + dt.timedelta(minutes=2)
    dups, bad = ev.candle_health("after")
    ev.check(dups == 0 and bad == 0, "0 duplicate candles and 0 invariant violations")
    _replay_check(ev, start, end, "the minutes around the broker restart")


# ------------------------------------------------------------------------------------------ T6
def t6(ev: Evidence, start: dt.datetime | None = None, end: dt.datetime | None = None) -> None:
    """Replay one closed hour from bronze: equal to candles_1m, 0 diff rows."""
    if end is None:
        end = floor_minute(utcnow() - dt.timedelta(minutes=2))
    if start is None:
        start = end - dt.timedelta(hours=1)
    ev.section("preconditions")
    first = ev.sql(
        "first candle and first progress row",
        """select
  (select min(bucket_start) from candles_1m) as first_candle,
  (select min(recorded_at) from ops.stream_progress) as first_progress""",
    )[0]
    ev.check(
        first["first_candle"] is not None and first["first_candle"] <= start,
        f"live candles cover the whole hour from {iso(start)}",
    )
    dropped = ev.sql(
        "rows dropped by watermark in the hour",
        """select
  coalesce(sum(rows_dropped_by_watermark), 0) as dropped
from ops.stream_progress where query_name = 'candles_1m'
  and recorded_at >= %(from)s and recorded_at < %(to)s + interval '2 minutes'""",
        {"from": start, "to": end},
    )[0]["dropped"]
    ev.check(dropped == 0, "0 rows dropped by the watermark in that hour (a clean hour)")
    _missing(ev, start, end)
    ev.section("replay")
    _replay_check(ev, start, end, "one hour")


# ------------------------------------------------------------------ T7-T10: sale price check
# Every sale in these drills is synthetic, like all sales in this project.
SALE_SERVICES = ("sales-generator", "price-checker")
VERDICTS_SQL = """select s.sale_id, s.product_id, s.bucket_start, k.status, k.reason, k.loss_bps
from treasury.sales s left join treasury.sale_checks k using (sale_id)
where s.sale_id = any(%(ids)s) order by s.executed_at"""
WRONG_FLAG_SQL = """select s.sale_id, k.status, k.limit_bps,
       round((c.vwap - s.price) / c.vwap * 10000, 4) as loss_bps_again
from treasury.sales s join treasury.sale_checks k using (sale_id)
left join candles_1m c on c.product_id = s.product_id and c.bucket_start = s.bucket_start
where s.sale_id = any(%(ids)s) and k.status <> 'unverifiable'
  and (k.status = 'bad_price')
      is distinct from (round((c.vwap - s.price) / c.vwap * 10000, 4) > k.limit_bps)"""
PENDING_SQL = """select count(*) as pending,
       coalesce(extract(epoch from now() - min(s.executed_at)), 0)::int as oldest_s
from treasury.sales s
where not exists (select 1 from treasury.sale_checks k where k.sale_id = s.sale_id)"""


def _sale_services_running(ev: Evidence) -> None:
    ps = ev.compose("ps", "--format", "{{.Service}} {{.State}} {{.Status}}", *SALE_SERVICES)
    ev.check(ps.stdout.count("running") == 2, "sales-generator and price-checker are running")


def _send_sales(ev: Evidence, kinds: list[bool], pause_s: float) -> dict[str, bool]:
    """Publish one synthetic sale per entry (True = planted bad). Returns sale_id -> planted."""
    s, rng = ev.s, random.Random()
    feed = MarketFeed(s)
    sender = Sender(make_sink(s.kafka_bootstrap_servers, "drill-sales"))
    sent: dict[str, bool] = {}
    try:
        with psycopg.connect(s.postgres_dsn, autocommit=True) as conn:
            for i, bad in enumerate(kinds):
                product = s.products[i % len(s.products)]
                price = feed.refresh()[product].price
                planted = make_sale(rng, product, price, bad, utcnow())
                publish(conn, sender, s.topic_sales, planted)
                sent[planted.sale.sale_id] = bad
                time.sleep(pause_s)
    finally:
        feed.close()
    ev.log(f"   sent {len(sent)} synthetic sales, {sum(sent.values())} of them planted as bad")
    return sent


def _verdicts(ev: Evidence, ids: list[str], timeout: float = 300) -> list[dict]:
    """Wait until every sale has a verdict (its minute must become final), then return them."""
    wait_for(
        ev,
        f"a verdict for each of {len(ids)} sales",
        lambda: (
            len(r := ev.query(VERDICTS_SQL, {"ids": ids})) == len(ids)
            and all(x["status"] for x in r)
        ),
        timeout,
    )
    return ev.query(VERDICTS_SQL, {"ids": ids})


def _alert_keys(ev: Evidence, start: dict[int, int]) -> list[str]:
    topic = ev.s.topic_price_alerts
    return [m.key().decode() for m in read_range(ev.s, topic, start, end_offsets(ev.s, topic))]


def _recheck(ev: Evidence, start: dt.datetime, end: dt.datetime) -> None:
    proc = ev.py("treasury.recheck", "--from", iso(start), "--to", iso(end))
    ev.check(proc.returncode == 0, "recheck recomputes every verdict in the range: 0 differences")


# ------------------------------------------------------------------------------------------ T7
def t7(ev: Evidence, bad: int = 20, normal: int = 40) -> None:
    """Planted bad sales among normal ones: every one with market data is found."""
    ev.section("before")
    _sale_services_running(ev)
    alerts0 = end_offsets(ev.s, ev.s.topic_price_alerts)

    ev.section(f"sell: {bad} planted bad sales among {normal} normal ones")
    kinds = [True] * bad + [False] * normal
    random.Random().shuffle(kinds)
    sent = _send_sales(ev, kinds, pause_s=1.0)
    ids = list(sent)

    ev.section("verdicts")
    rows = _verdicts(ev, ids)
    for r in rows:
        ev.log(
            f"   {r['sale_id']} {r['product_id']} planted={sent[r['sale_id']]} "
            f"status={r['status']} reason={r['reason']} loss_bps={r['loss_bps']}"
        )
    ev.check(len(rows) == len(ids) and all(r["status"] for r in rows), "every sale has a verdict")
    planted = [r for r in rows if sent[r["sale_id"]]]
    judged = [r for r in planted if r["status"] != "unverifiable"]
    found = [r for r in judged if r["status"] == "bad_price"]
    ev.check(
        bool(judged) and len(found) == len(judged),
        f"{len(found)} of {len(judged)} planted sales with market data are bad_price "
        f"({len(planted) - len(judged)} of {len(planted)} planted sales were unverifiable)",
    )
    wrong = ev.sql(
        "verdicts that a separate SQL calculation disagrees with (must be 0 rows)",
        WRONG_FLAG_SQL,
        {"ids": ids},
    )
    ev.check(not wrong, "every flagged sale is over the limit in a separate SQL check, no other is")
    ok = [r for r in rows if not sent[r["sale_id"]]]
    flagged = [r for r in ok if r["status"] == "bad_price"]
    ev.log(
        f"   REPORTED, not judged: {len(flagged)} of {len(ok)} normal sales were flagged "
        f"as bad_price: {[(r['sale_id'], str(r['loss_bps'])) for r in flagged]}"
    )
    keys = set(_alert_keys(ev, alerts0))
    bad_ids = {r["sale_id"] for r in rows if r["status"] == "bad_price"}
    ev.check(bad_ids <= keys, f"all {len(bad_ids)} bad_price verdicts are on the alerts topic")


# ------------------------------------------------------------------------------------------ T8
def t8(ev: Evidence, outage_s: int = 180) -> None:
    """Stop the producer while sales go on: nobody guesses, everything affected is unverifiable."""
    since_sql = """select count(*) as sales, count(k.sale_id) as with_verdict
from treasury.sales s left join treasury.sale_checks k using (sale_id)
where s.executed_at >= %(since)s"""
    ev.section("before")
    _sale_services_running(ev)
    ev.sql("pending sales", PENDING_SQL)

    ev.section(f"stop the producer for {outage_s} s; sales go on at the last known price")
    stop_from = utcnow()
    ev.compose("stop", "producer")
    stopped_at = utcnow()
    for _ in range(3):
        time.sleep(outage_s / 3)
        ev.sql("pending sales during the outage", PENDING_SQL)
    during = ev.sql("sales since the stop", since_sql, {"since": stopped_at})[0]
    ev.check(during["sales"] > 0, f"{during['sales']} sales arrived during the outage")
    ev.check(during["with_verdict"] == 0, "every sale of the outage stayed pending")
    start_from = utcnow()
    ev.compose("start", "producer")

    ev.section("after")
    gap_sql = """select started_at, ended_at, gap_s, cause from ops.feed_gaps
where ended_at >= %(from)s and started_at <= %(to)s order by started_at"""
    window = {"from": start_from, "to": stopped_at}
    wait_for(ev, "the feed gap to be stored", lambda: ev.query(gap_sql, window), timeout=120)
    gaps = ev.sql("feed gap that covers the outage", gap_sql, window)
    slack = dt.timedelta(seconds=5)
    ev.check(
        len(gaps) == 1
        and gaps[0]["cause"] == "restart"
        and stop_from - slack <= gaps[0]["started_at"] <= stopped_at,
        "one gap with cause restart is recorded, from the last trade before the stop",
    )
    first = floor_minute(gaps[0]["started_at"])
    last = floor_minute(gaps[0]["ended_at"]) + dt.timedelta(minutes=1)
    ev.check(
        bool(
            wait_for(
                ev,
                "no sale pending for more than 3 minutes",
                lambda: (
                    ev.query(PENDING_SQL)[0]["oldest_s"] <= 180
                    and utcnow() > last + dt.timedelta(minutes=1)
                ),
                timeout=420,
            )
        ),
        "pending returned to normal",
    )
    ev.sql("pending sales", PENDING_SQL)
    rows = ev.sql(
        "verdicts of the affected minutes",
        """select s.bucket_start, coalesce(k.status, 'pending') as status, k.reason,
       count(*) as sales
from treasury.sales s left join treasury.sale_checks k using (sale_id)
where s.bucket_start >= %(from)s and s.bucket_start < %(to)s group by 1, 2, 3 order by 1""",
        {"from": first, "to": last},
    )
    ev.check(
        bool(rows) and all(r["status"] == "unverifiable" for r in rows),
        f"all {sum(r['sales'] for r in rows)} sales in the minutes [{iso(first)}, {iso(last)}) "
        "are unverifiable, none is fair or bad_price",
    )


# ------------------------------------------------------------------------------------------ T9
def t9(ev: Evidence) -> None:
    """Kill the checker while sales arrive: no sale lost, no second verdict, same results."""
    s = ev.s
    ev.section("before")
    _sale_services_running(ev)
    sales0 = end_offsets(s, s.topic_sales)
    alerts0 = end_offsets(s, s.topic_price_alerts)
    start = floor_minute(utcnow())

    ev.section("kill price-checker while sales arrive")
    sent = _send_sales(ev, [True, False] * 5, pause_s=0.5)
    ev.compose("kill", "price-checker")
    ev.compose("ps", "-a", "price-checker")
    sent |= _send_sales(ev, [True, False] * 10, pause_s=3.0)  # one minute without a checker

    ev.section("restart")
    ev.compose("start", "price-checker")
    messages = read_range(s, s.topic_sales, sales0, end_offsets(s, s.topic_sales))
    ids = sorted({m.key().decode() for m in messages})
    ev.log(f"   {s.topic_sales}: {len(messages)} messages, {len(ids)} different sales since start")
    ev.check(set(sent) <= set(ids), "the drill's own sales are all on the topic")
    rows = _verdicts(ev, ids)

    ev.section("after")
    stored = {r["sale_id"] for r in rows}
    ev.check(stored == set(ids), f"0 of {len(ids)} sales lost")
    ev.check(all(r["status"] for r in rows), "every sale has a verdict")
    doubles = ev.sql(
        "sales with more than one verdict (must be 0 rows)",
        "select sale_id, count(*) from treasury.sale_checks group by 1 having count(*) > 1",
    )
    ev.check(not doubles, "no sale has two verdicts")
    keys = _alert_keys(ev, alerts0)
    bad = {r["sale_id"] for r in rows if r["status"] == "bad_price"}
    ev.check(bad <= set(keys), f"all {len(bad)} bad_price verdicts are on the alerts topic")
    ev.log(f"   alerts published more than once (allowed, same key): {len(keys) - len(set(keys))}")
    _recheck(ev, start, floor_minute(utcnow()))


# ------------------------------------------------------------------------------------------ T10
def t10(ev: Evidence) -> None:
    """Malformed and conflicting sales go to the DLQ with a reason; the checker keeps running."""
    s = ev.s
    inspect = ("inspect", "-f", "{{.State.StartedAt}} restarts={{.RestartCount}}")
    ev.section("before")
    _sale_services_running(ev)
    container = ev.compose("ps", "-q", "price-checker").stdout.strip()
    alive0 = ev.run(["docker", *inspect, container]).stdout
    dlq0 = end_offsets(s, s.topic_sales_dlq)

    ev.section("send")
    [first_id] = _send_sales(ev, [False], pause_s=0)
    stored_sql = "select sale_id, price from treasury.sales where sale_id = %(id)s"
    first = wait_for(
        ev, "the first version to be stored", lambda: ev.query(stored_sql, {"id": first_id}), 60
    )[0]
    base = make_sale(random.Random(), s.products[0], first["price"], False, utcnow())
    good = base.sale.to_event()
    [original] = [
        json.loads(m.value())
        for m in read_range(s, s.topic_sales, {0: 0}, end_offsets(s, s.topic_sales))
        if m.key() == first_id.encode()
    ]
    messages: list[tuple[str, bytes]] = [
        ("invalid_json", b'{"sale_id": "drill'),
        ("unexpected_shape", b"[1, 2, 3]"),
        ("schema_violation", json.dumps({**good, "price": "-1"}).encode()),
        ("schema_violation", json.dumps({**good, "comment": "extra field"}).encode()),
        ("unknown_product", json.dumps({**good, "product_id": "DRILL-USD"}).encode()),
        (
            "missing_field",
            json.dumps({k: v for k, v in good.items() if k != "quantity"}).encode(),
        ),
        (
            "bad_timestamp",
            json.dumps({**good, "executed_at": "2026-02-30T12:00:00.000000Z"}).encode(),
        ),
        ("conflicting_duplicate", json.dumps({**original, "price": "1.00"}).encode()),
    ]
    sender = Sender(make_sink(s.kafka_bootstrap_servers, "drill-sales"))
    for reason, value in messages:
        sender.send(s.topic_sales, value, key=b"drill")
        ev.log(f"   sent, expecting {reason}: {value[:110]!r}")
    sender.flush()

    ev.section("after")
    wait_for(
        ev,
        f"{len(messages)} new messages on {s.topic_sales_dlq}",
        lambda: (
            sum(end_offsets(s, s.topic_sales_dlq).values()) - sum(dlq0.values()) >= len(messages)
        ),
        timeout=60,
    )
    time.sleep(5)  # anything unexpected would arrive now
    got = read_range(s, s.topic_sales_dlq, dlq0, end_offsets(s, s.topic_sales_dlq))
    reasons = []
    for m in got:
        reason = dict(m.headers() or []).get("error_reason", b"").decode()
        reasons.append(reason.split(":")[0])
        ev.log(f"   dlq @{m.offset()} error_reason={reason!r}")
    ev.check(
        sorted(reasons) == sorted(r for r, _ in messages),
        f"all {len(messages)} are in the DLQ, each with the expected error_reason",
    )
    again = ev.sql("the first version of the conflicting sale", stored_sql, {"id": first_id})
    ev.check(again[0]["price"] == first["price"], "the first version stays")
    later = _send_sales(ev, [False], pause_s=0)
    rows = _verdicts(ev, [*later, first_id])
    ev.check(
        len(rows) == 2 and all(r["status"] for r in rows), "later sales still get their verdict"
    )
    alive1 = ev.run(["docker", *inspect, container]).stdout
    ev.check(bool(alive0) and alive0 == alive1, "price-checker kept running, without a restart")
