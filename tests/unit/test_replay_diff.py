import datetime as dt
from decimal import Decimal

import pytest

from streaming.lib.replay import (
    closed_cutoff,
    diff_candles,
    normalise,
    parse_utc,
    to_micros,
)

pytestmark = pytest.mark.unit

T0 = dt.datetime(2026, 12, 6, 12, 0, tzinfo=dt.UTC)


def candle(**over):
    base = {
        "product_id": "BTC-USD",
        "bucket_start": T0,
        "open": Decimal("100.5"),
        "high": Decimal("101"),
        "low": Decimal("100"),
        "close": Decimal("100.75"),
        "volume": Decimal("0.3"),
        "vwap": Decimal("100.6666666667"),
        "trade_count": 3,
        "last_event_time": T0 + dt.timedelta(seconds=59, microseconds=123456),
        "last_ingest_time": T0 + dt.timedelta(minutes=1, microseconds=7),
    }
    return {**base, **over}


def as_spark(row):
    """What the replay job collects from Spark: timestamps as micros, decimals at scale 10."""
    out = dict(row)
    for c in ("bucket_start", "last_event_time", "last_ingest_time"):
        out[c] = to_micros(row[c])
    for c in ("open", "high", "low", "close", "volume", "vwap"):
        out[c] = row[c].quantize(Decimal("1.0000000000"))
    return out


def test_identical_candles_give_no_diff_across_representations():
    assert diff_candles([as_spark(candle())], [candle()]) == []


def test_one_unit_in_the_last_decimal_is_a_diff():
    live = candle(vwap=Decimal("100.6666666668"))
    diffs = diff_candles([candle()], [live])
    assert len(diffs) == 1
    assert diffs[0]["side"] == "both"
    assert set(diffs[0]["columns"]) == {"vwap"}


def test_full_outer_join_reports_both_sides():
    other = candle(bucket_start=T0 + dt.timedelta(minutes=1))
    diffs = diff_candles([candle()], [other])
    assert [(d["bucket_start"], d["side"]) for d in diffs] == [
        ("2026-12-06T12:00:00Z", "replay_only"),
        ("2026-12-06T12:01:00Z", "live_only"),
    ]


def test_microsecond_difference_in_timestamps_is_a_diff():
    live = candle(last_ingest_time=candle()["last_ingest_time"] + dt.timedelta(microseconds=1))
    assert set(diff_candles([candle()], [live])[0]["columns"]) == {"last_ingest_time"}


def test_timezone_offset_is_the_same_instant():
    cet = dt.timezone(dt.timedelta(hours=1))
    live = candle(bucket_start=T0.astimezone(cet))
    assert diff_candles([candle()], [live]) == []


def test_floats_and_naive_datetimes_are_refused():
    with pytest.raises(TypeError):
        normalise(candle(open=100.5))
    with pytest.raises(ValueError, match="naive"):
        normalise(candle(bucket_start=T0.replace(tzinfo=None)))


def test_closed_cutoff_uses_live_watermark():
    to = T0 + dt.timedelta(hours=1)
    assert closed_cutoff(to, None) == to
    assert closed_cutoff(to, to + dt.timedelta(minutes=5)) == to
    live_max = T0 + dt.timedelta(minutes=30, seconds=10)
    assert closed_cutoff(to, live_max) == T0 + dt.timedelta(minutes=29)
    bronze_max = T0 + dt.timedelta(minutes=20, seconds=45)
    assert closed_cutoff(to, live_max, bronze_max) == T0 + dt.timedelta(minutes=20)
    assert closed_cutoff(to, None, bronze_max) == T0 + dt.timedelta(minutes=20)


def test_parse_utc_requires_zone():
    assert parse_utc("2026-12-06T12:00:00Z") == T0
    with pytest.raises(ValueError, match="no time zone"):
        parse_utc("2026-12-06T12:00:00")
