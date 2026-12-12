import argparse
import datetime as dt

import pytest

from scripts import measure

pytestmark = pytest.mark.unit

NOW = dt.datetime(2026, 12, 12, 22, 40, 30, tzinfo=dt.UTC)


def test_default_window_is_last_minutes_until_now():
    assert measure.window(60, None, None, NOW) == (NOW - dt.timedelta(hours=1), NOW)


def test_explicit_window_wins():
    start = dt.datetime(2026, 12, 12, 21, 10, tzinfo=dt.UTC)
    end = dt.datetime(2026, 12, 12, 22, 10, tzinfo=dt.UTC)
    assert measure.window(5, start, end, NOW) == (start, end)


def test_only_to_counts_minutes_back_from_it():
    end = dt.datetime(2026, 12, 12, 22, 10, tzinfo=dt.UTC)
    assert measure.window(30, None, end, NOW) == (end - dt.timedelta(minutes=30), end)


def test_empty_window_is_rejected():
    with pytest.raises(ValueError, match="empty window"):
        measure.window(60, NOW, NOW, NOW)


def test_parse_ts_requires_timezone_and_normalises_to_utc():
    assert measure.parse_ts("2026-12-12T21:10:00Z") == dt.datetime(
        2026, 12, 12, 21, 10, tzinfo=dt.UTC
    )
    assert measure.parse_ts("2026-12-12T23:10:00+02:00").hour == 21
    with pytest.raises(argparse.ArgumentTypeError):
        measure.parse_ts("2026-12-12T21:10:00")


def test_promql_rate_range_follows_the_window():
    assert "[60m]" in measure.PROMQL.format(minutes=60)
    assert 'topic="market.trades.v1"' in measure.PROMQL.format(minutes=60)
