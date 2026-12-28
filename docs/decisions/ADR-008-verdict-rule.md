# ADR-008: The verdict rule, and why "unverifiable" exists

**Status:** accepted · 2026-12-28

## Context
A sale must be called fair or bad only when the market data can support it. The dangerous mistake is
not a missing verdict but a confident one that rests on half a minute of data.

## Decisions

**1. Judge only final minutes,** with the definition of ADR-004:

    bucket_start + 1 minute <= max(last_event_time over candles_1m) - 30 seconds

This clock is driven by market data. If the feed is down it stops, and sales stay **pending**. There is
no timeout that would judge them early; the dashboard shows the age of the oldest pending sale instead.
Pending is computed (a sale without a row in `sale_checks`), never stored.

**2. First match wins:**

| # | Condition | Status | Reason |
|---|---|---|---|
| 1 | the minute shares time with a feed gap (ADR-009) | `unverifiable` | `feed_gap` |
| 2 | no candle for that product and minute | `unverifiable` | `no_candle` |
| 3 | `trade_count < SALE_MIN_TRADES` | `unverifiable` | `thin_market` |
| 4 | `loss_bps > SALE_LOSS_LIMIT_BPS` | `bad_price` | |
| 5 | otherwise | `fair` | |

The gap comes first because a gap explains a missing or thin candle. A gap that only touches the edge
of a minute does not affect it: minutes and gaps are half-open intervals.

**3. Formulas,** in exact decimal arithmetic with 60 digits:

    loss_bps = (market_vwap - price) / market_vwap * 10000     rounded HALF_UP to 4 decimals
    loss_usd = (market_vwap - price) * quantity                rounded HALF_UP to 8 decimals

Positive means money was lost, negative means the broker beat the market. The **rounded** `loss_bps` is
compared with the limit, so each stored row explains its own status. Exactly at the limit is `fair`.

**4. A verdict stores what it used and never changes.** `market_*` holds the values of the candle, and
`limit_bps` the limit of that moment. For `feed_gap` and `no_candle` the market columns are null, because
no market value was used; `thin_market` keeps them, because the trade count is the reason.
`make recheck` recomputes stored verdicts from sales, gaps and candles and must find 0 differences.

**5. `below_market_low`** (`price < market_low`) is extra evidence: the price was worse than every trade
of that minute. It never changes the status.

## Consequences
- The limit and the minimum are settings. Changing `SALE_LOSS_LIMIT_BPS` affects only new verdicts, and
  recheck uses the limit stored in each row. `SALE_MIN_TRADES` is not stored per row, so after changing
  it, recheck reports older sales whose `thin_market` decision would now be different.
- A one-minute VWAP is an estimate of the market, not the price at that second. A sale at the start of a
  minute in which the market moves is measured against trades that happened later.
