"""The verdict rule (ADR-008): one pure function, no I/O, no clock, no database.

`judge()` compares the price of one sale with the market VWAP of the same minute. The caller must
pass only sales whose minute is final (ADR-004): a candle that can still change must not be judged.
"""

from __future__ import annotations

import datetime as dt
import decimal
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

from treasury.contracts import FeedGap, Sale

FAIR = "fair"
BAD_PRICE = "bad_price"
UNVERIFIABLE = "unverifiable"
STATUSES = (FAIR, BAD_PRICE, UNVERIFIABLE)

FEED_GAP = "feed_gap"
NO_CANDLE = "no_candle"
THIN_MARKET = "thin_market"
REASONS = (FEED_GAP, NO_CANDLE, THIN_MARKET)

MINUTE = dt.timedelta(minutes=1)
_BPS = Decimal("0.0001")  # loss_bps keeps 4 decimals
_USD = Decimal("0.00000001")  # loss_usd keeps 8 decimals


@dataclass(frozen=True, slots=True)
class Candle:
    """The columns of candles_1m that a verdict needs."""

    vwap: Decimal
    low: Decimal
    high: Decimal
    trade_count: int


@dataclass(frozen=True, slots=True)
class Verdict:
    """What treasury.sale_checks stores; the market values are the ones that were used."""

    status: str
    reason: str | None
    market_vwap: Decimal | None
    market_low: Decimal | None
    market_high: Decimal | None
    market_trade_count: int | None
    loss_bps: Decimal | None
    loss_usd: Decimal | None
    limit_bps: Decimal
    below_market_low: bool | None


def in_feed_gap(bucket_start: dt.datetime, gaps: Iterable[FeedGap]) -> bool:
    """True if any gap shares time with the minute; touching only its edge does not count."""
    bucket_end = bucket_start + MINUTE
    return any(g.started_at < bucket_end and g.ended_at > bucket_start for g in gaps)


def loss(sale: Sale, vwap: Decimal) -> tuple[Decimal, Decimal]:
    """(loss_bps, loss_usd) against the VWAP. Positive: money lost. Negative: better than market."""
    with decimal.localcontext(decimal.Context(prec=60, rounding=decimal.ROUND_HALF_UP)):
        per_unit = vwap - sale.price
        return (per_unit / vwap * 10_000).quantize(_BPS), (per_unit * sale.quantity).quantize(_USD)


def judge(
    sale: Sale,
    candle: Candle | None,
    gaps: Iterable[FeedGap],
    limit_bps: Decimal,
    min_trades: int,
) -> Verdict:
    """First match wins: feed_gap, no_candle, thin_market, bad_price, fair."""
    if in_feed_gap(sale.bucket_start, gaps):
        return _unverifiable(FEED_GAP, None, sale, limit_bps)
    if candle is None:
        return _unverifiable(NO_CANDLE, None, sale, limit_bps)
    if candle.trade_count < min_trades:
        return _unverifiable(THIN_MARKET, candle, sale, limit_bps)
    loss_bps, loss_usd = loss(sale, candle.vwap)
    # The rounded value is compared, so every stored row explains its own status.
    status = BAD_PRICE if loss_bps > limit_bps else FAIR
    return Verdict(
        status=status,
        reason=None,
        market_vwap=candle.vwap,
        market_low=candle.low,
        market_high=candle.high,
        market_trade_count=candle.trade_count,
        loss_bps=loss_bps,
        loss_usd=loss_usd,
        limit_bps=limit_bps,
        below_market_low=sale.price < candle.low,
    )


def _unverifiable(reason: str, candle: Candle | None, sale: Sale, limit_bps: Decimal) -> Verdict:
    return Verdict(
        status=UNVERIFIABLE,
        reason=reason,
        market_vwap=candle.vwap if candle else None,
        market_low=candle.low if candle else None,
        market_high=candle.high if candle else None,
        market_trade_count=candle.trade_count if candle else None,
        loss_bps=None,
        loss_usd=None,
        limit_bps=limit_bps,
        below_market_low=sale.price < candle.low if candle else None,
    )
