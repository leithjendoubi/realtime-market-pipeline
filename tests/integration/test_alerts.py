"""Alert SQL (ADR-004) against real TimescaleDB, on throwaway tables. Needs `make up`."""

from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import psycopg
import pytest

from common.settings import load_settings
from streaming.lib.alerts import AlertConfig, evaluate_alerts

pytestmark = pytest.mark.integration

T0 = dt.datetime(2026, 12, 7, 10, 0, tzinfo=dt.UTC)
CFG = AlertConfig(price_move_pct=0.25, volume_k=3, min_history=10, lookback_minutes=120)


@pytest.fixture
def tables():
    s = load_settings()
    suffix = uuid.uuid4().hex[:8]
    candles, alerts = f"it_candles_{suffix}", f"it_alerts_{suffix}"
    with psycopg.connect(s.postgres_dsn, autocommit=True) as conn:
        conn.execute(f"create table {candles} (like candles_1m including all)")
        conn.execute(f"create table {alerts} (like alerts including all)")
    try:
        yield s, candles, alerts
    finally:
        with psycopg.connect(s.postgres_dsn, autocommit=True) as conn:
            conn.execute(f"drop table if exists {candles}")
            conn.execute(f"drop table if exists {alerts}")


def insert(conn, table, minute: int, open_: str, close: str, volume: str, last_event_s: int = 59):
    start = T0 + dt.timedelta(minutes=minute)
    o, c = Decimal(open_), Decimal(close)
    conn.execute(
        f"insert into {table} (product_id, bucket_start, open, high, low, close, volume, vwap,"
        " trade_count, last_event_time, last_ingest_time) values"
        " ('BTC-USD', %s, %s, %s, %s, %s, %s, %s, 1, %s, %s)",
        (
            start,
            o,
            max(o, c),
            min(o, c),
            c,
            Decimal(volume),
            o,
            start + dt.timedelta(seconds=last_event_s),
            start + dt.timedelta(seconds=last_event_s),
        ),
    )


def test_rules_fire_once_on_finalised_minutes_only(tables) -> None:
    s, candles, alerts = tables
    with psycopg.connect(s.postgres_dsn) as conn:
        for m in range(30):  # quiet history: 0.01 % moves, volume 1
            insert(conn, candles, m, "100", "100.01", "1")
        insert(conn, candles, 30, "100", "100.5", "5")  # +0.5 % and 5x median volume
        insert(conn, candles, 31, "100", "101", "9", last_event_s=40)  # open minute (see below)
        # max(last_event_time) = 10:31:40 -> cutoff 10:31:10: minute 30 is final, 31 is not.
        new = evaluate_alerts(conn, CFG, candles, alerts)
        conn.commit()
        got = sorted((a["bucket_start"], a["alert_type"], a["metric_value"]) for a in new)
        assert got == [
            (T0 + dt.timedelta(minutes=30), "price_move", Decimal("0.500000")),
            (T0 + dt.timedelta(minutes=30), "volume_spike", Decimal("5.000000")),
        ]
        # Re-evaluating (a re-run batch) inserts nothing new: nothing is re-published.
        assert evaluate_alerts(conn, CFG, candles, alerts) == []
        # Once minute 31 is final it alerts too, exactly once.
        insert(conn, candles, 32, "101", "101", "1", last_event_s=45)
        later = evaluate_alerts(conn, CFG, candles, alerts)
        assert sorted((a["bucket_start"].minute, a["alert_type"]) for a in later) == [
            (31, "price_move"),
            (31, "volume_spike"),
        ]
        conn.commit()
        assert conn.execute(f"select count(*) from {alerts}").fetchone() == (4,)


def test_volume_rule_needs_history(tables) -> None:
    s, candles, alerts = tables
    with psycopg.connect(s.postgres_dsn) as conn:
        for m in range(5):  # only 5 candles of history < min_history 10
            insert(conn, candles, m, "100", "100", "1")
        insert(conn, candles, 5, "100", "100", "50")
        insert(conn, candles, 7, "100", "100", "1")  # pushes the cutoff past minute 5
        assert evaluate_alerts(conn, CFG, candles, alerts) == []
