"""The browser and treasury/rules.py give the same verdict.

Every test of tests/unit/test_treasury_rules.py runs here again. Each call of judge() in it is also
made in the browser, and both answers must be equal. A case that is added there is covered here.
"""

from __future__ import annotations

import datetime as dt
import json
import random
from decimal import Decimal

import pytest

import treasury.recheck
from producer.normalise import format_utc
from tests.unit import test_treasury_rules as rules_tests
from treasury.contracts import FeedGap, Sale
from treasury.rules import Candle, Verdict, judge

pytestmark = pytest.mark.web

for _name in dir(rules_tests):
    if _name.startswith("test_") and "answer_key" not in _name:
        globals()[_name] = getattr(rules_tests, _name)

RUN = """(async (cases) => {
  const r = await import(new URL('rules.js', location.href).href);
  return cases.map((c) => {
    const sale = { minute: c.minute, price: r.dec(c.price), quantity: r.dec(c.quantity) };
    const v = r.judge(sale, c.candle, c.gaps, c.limit, c.min_trades);
    return [v.status, v.reason, v.lossBps === null ? null : r.text(v.lossBps, r.BPS_SCALE),
            v.lossUsd === null ? null : r.text(v.lossUsd, r.USD_SCALE), v.belowMarketLow ?? null];
  });
})(%s)"""

Case = tuple[Sale, Candle | None, list[FeedGap], Decimal, int]


def as_json(case: Case) -> dict:
    sale, candle, gaps, limit, min_trades = case
    return {
        "minute": format_utc(sale.bucket_start),
        "price": f"{sale.price:f}",
        "quantity": f"{sale.quantity:f}",
        "candle": candle
        and {
            "vwap": f"{candle.vwap:f}",
            "low": f"{candle.low:f}",
            "high": f"{candle.high:f}",
            "trade_count": candle.trade_count,
        },
        "gaps": [
            {"started_at": format_utc(g.started_at), "ended_at": format_utc(g.ended_at)}
            for g in gaps
        ],
        "limit": f"{limit:f}",
        "min_trades": min_trades,
    }


def assert_same(page, cases: list[Case]) -> list[Verdict]:
    expected = [judge(*case) for case in cases]
    got = page.js(RUN % json.dumps([as_json(case) for case in cases]))
    assert len(got) == len(expected)
    for case, want, (status, reason, bps, usd, below) in zip(cases, expected, got, strict=True):
        assert (status, reason) == (want.status, want.reason), case
        assert (bps and Decimal(bps)) == want.loss_bps, case
        assert (usd and Decimal(usd)) == want.loss_usd, case
        if want.reason is None:
            assert below == want.below_market_low, case
    return expected


@pytest.fixture(autouse=True)
def both(page, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Replace judge() in the unit tests by one that also asks the browser."""
    if not page.js("location.protocol === 'http:'"):
        page.open()
    calls: list[int] = []

    def judge_twice(sale, candle, gaps, limit_bps, min_trades) -> Verdict:
        calls.append(1)
        return assert_same(page, [(sale, candle, list(gaps), limit_bps, min_trades)])[0]

    monkeypatch.setattr(rules_tests, "judge", judge_twice)
    monkeypatch.setattr(treasury.recheck, "judge", judge_twice)
    return calls


def test_the_unit_tests_really_ask_the_browser(both: list[int]) -> None:
    rules_tests.test_worked_example()
    assert both == [1]


def test_random_sales_around_the_limit(page) -> None:
    rng = random.Random(25)
    minute = dt.datetime(2026, 12, 6, 12, 18, tzinfo=dt.UTC)
    cases: list[Case] = []
    for _ in range(4000):
        vwap = Decimal(rng.randint(1, 10**15)).scaleb(-10)
        bps = Decimal(rng.randint(-600_000, 600_000)).scaleb(-4)
        if rng.random() < 0.5:  # close to the limit, where rounding decides
            bps = Decimal(25) + Decimal(rng.randint(-20, 20)).scaleb(-5)
        price = (vwap * (1 - bps / 10_000)).quantize(Decimal("1e-10"))
        if price <= 0:
            continue
        sale = Sale(
            sale_id="sale-1",
            broker_id="demo-broker",
            product_id="BTC-USD",
            quantity=Decimal(rng.randint(1, 10**14)).scaleb(-10),
            price=price,
            executed_at=minute,
            data_label="synthetic",
        )
        low = (vwap * Decimal("0.999")).quantize(Decimal("1e-10"))
        cases.append((sale, Candle(vwap, low, vwap, rng.randint(1, 9)), [], Decimal(25), 5))
    statuses = {v.status for v in assert_same(page, cases)}
    assert statuses == {"fair", "bad_price", "unverifiable"}
