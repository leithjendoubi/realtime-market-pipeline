import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest

from treasury.contracts import FeedGap, Sale
from treasury.recheck import diff_verdict, recheck_rows
from treasury.rules import Candle, judge
from treasury.store import Judged

pytestmark = pytest.mark.unit

MINUTE_START = dt.datetime(2026, 12, 28, 12, 0, tzinfo=dt.UTC)
CANDLE = Candle(Decimal("100000"), Decimal("99800"), Decimal("100200"), 50)


def at(seconds: float) -> dt.datetime:
    return MINUTE_START + dt.timedelta(seconds=seconds)


def sale(price: str, quantity: str = "0.5", executed_at: dt.datetime | None = None) -> Sale:
    return Sale(
        sale_id="sale-1",
        broker_id="demo-broker",
        product_id="BTC-USD",
        quantity=Decimal(quantity),
        price=Decimal(price),
        executed_at=executed_at or at(30),
        data_label="synthetic",
    )


def gap(start: float, end: float) -> FeedGap:
    return FeedGap(at(start), at(end), Decimal(str(end - start)), "reconnect")


def check(s: Sale, candle: Candle | None = CANDLE, gaps=(), limit: str = "25"):
    return judge(s, candle, gaps, Decimal(limit), 5)


def test_worked_example() -> None:
    v = check(sale("99700"))
    assert str(v.loss_bps) == "30.0000"
    assert str(v.loss_usd) == "150.00000000"
    assert (v.status, v.reason, v.limit_bps) == ("bad_price", None, Decimal("25"))
    assert (v.market_vwap, v.market_low, v.market_high, v.market_trade_count) == (
        Decimal("100000"),
        Decimal("99800"),
        Decimal("100200"),
        50,
    )


def test_loss_exactly_at_the_limit_is_fair() -> None:
    v = check(sale("99750"))
    assert (v.loss_bps, v.status) == (Decimal("25.0000"), "fair")


def test_smallest_step_over_the_limit_is_bad() -> None:
    v = check(sale("99749.999"))
    assert (v.loss_bps, v.status) == (Decimal("25.0001"), "bad_price")


def test_the_rounded_loss_is_compared() -> None:
    # Exact loss 25.00004 bps rounds to 25.0000: the stored row must explain its own status.
    v = check(sale("99749.9996"))
    assert (v.loss_bps, v.status) == (Decimal("25.0000"), "fair")
    # 25.00005 bps rounds half up to 25.0001.
    v = check(sale("99749.9995"))
    assert (v.loss_bps, v.status) == (Decimal("25.0001"), "bad_price")


def test_negative_loss_keeps_its_sign() -> None:
    v = check(sale("100100"))
    assert (v.loss_bps, v.loss_usd, v.status) == (Decimal("-10.0000"), Decimal("-50"), "fair")


def test_large_values_stay_exact() -> None:
    big = Candle(Decimal("999999999999.9999999999"), Decimal("1"), Decimal("999999999999.99"), 9)
    v = check(sale("0.0000000001", "999999999999.9999999999"), big)
    # (10^12 - 10^-10 - 10^-10) * (10^12 - 10^-10), rounded half up to 8 decimals
    assert v.loss_usd == Decimal("999999999999999999999700.00000000")


def test_below_market_low_is_evidence_and_never_changes_the_status() -> None:
    narrow = Candle(Decimal("100000"), Decimal("99990"), Decimal("100010"), 50)
    v = check(sale("99980"), narrow)
    assert (v.below_market_low, v.status) == (True, "fair")
    wide = Candle(Decimal("100000"), Decimal("99000"), Decimal("100010"), 50)
    v = check(sale("99500"), wide)
    assert (v.below_market_low, v.status) == (False, "bad_price")
    assert check(sale("99800")).below_market_low is False  # equal to the low is not below it


@pytest.mark.parametrize(
    ("candle", "gaps", "reason"),
    [
        (CANDLE, [gap(10, 20)], "feed_gap"),
        (None, [], "no_candle"),
        (Candle(Decimal("100000"), Decimal("99800"), Decimal("100200"), 4), [], "thin_market"),
        # order: a gap wins over a missing candle and over a thin one
        (None, [gap(10, 20)], "feed_gap"),
        (
            Candle(Decimal("100000"), Decimal("99800"), Decimal("100200"), 1),
            [gap(1, 2)],
            "feed_gap",
        ),
    ],
)
def test_unverifiable_reasons_and_their_order(candle, gaps, reason: str) -> None:
    v = check(sale("90000"), candle, gaps)  # a price that would be bad if it were judged
    assert (v.status, v.reason, v.loss_bps, v.loss_usd) == ("unverifiable", reason, None, None)


def test_thin_market_limit_is_inclusive_and_keeps_the_market_values() -> None:
    assert check(sale("99990"), Candle(*[Decimal("100000")] * 3, 5)).status == "fair"
    thin = check(sale("99990"), Candle(*[Decimal("100000")] * 3, 4))
    assert (thin.market_trade_count, thin.market_vwap) == (4, Decimal("100000"))


@pytest.mark.parametrize("second", [0, 59.999999])
def test_first_and_last_microsecond_belong_to_the_minute(second: float) -> None:
    s = sale("99990", executed_at=at(second))
    assert s.bucket_start == MINUTE_START
    assert check(s).status == "fair"
    assert check(s, gaps=[gap(30, 31)]).reason == "feed_gap"


@pytest.mark.parametrize(
    ("start", "end", "affected"),
    [
        (-30, 0, False),  # ends exactly when the minute starts
        (60, 90, False),  # starts exactly when the minute ends
        (-30, 0.000001, True),
        (59.999999, 90, True),
        (-100, 100, True),
    ],
)
def test_gap_at_the_edge_of_a_minute(start: float, end: float, affected: bool) -> None:
    assert (check(sale("99990"), gaps=[gap(start, end)]).reason == "feed_gap") is affected


def test_recheck_finds_changes_and_uses_the_stored_limit() -> None:
    s = sale("99700")
    same = Judged(s, CANDLE, check(s))
    other_limit = Judged(s, CANDLE, check(s, limit="50"))  # fair under its own limit
    assert recheck_rows([same, other_limit], [], 5) == []
    moved = Candle(Decimal("99990"), CANDLE.low, CANDLE.high, 50)
    [(sale_id, diff)] = recheck_rows([Judged(s, moved, check(s))], [], 5)
    assert sale_id == "sale-1"
    assert set(diff) == {"market_vwap", "loss_bps", "loss_usd"}
    [(_, late_gap)] = recheck_rows([same], [gap(5, 6)], 5)
    assert late_gap["status"] == ("bad_price", "unverifiable")
    assert diff_verdict(same.stored, same.stored) == {}


@pytest.mark.parametrize("name", ["checker", "rules", "store", "recheck"])
def test_checker_code_never_mentions_the_answer_key(name: str) -> None:
    assert "planted" not in Path("treasury", f"{name}.py").read_text(encoding="utf-8").lower()
