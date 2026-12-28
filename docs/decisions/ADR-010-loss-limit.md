# ADR-010: The loss limit stays at 25 bps, checked against normal sales

**Status:** accepted · 2026-12-28

## Context
`SALE_LOSS_LIMIT_BPS=25` and `SALE_MIN_TRADES=5` started as guesses. A limit that is too low accuses the
broker of normal market movement; one that is too high hides real losses.

A normal synthetic sale is 0-5 bps below the latest market price. Its measured loss can still be larger,
because it is compared with the VWAP of the whole minute, and the price moves within that minute.

## Measurement
`scripts/calibrate_sales.py`, 2026-12-28 01:00 to 03:12 UTC, with `SALES_BAD_RATE=0` and one sale about
every 3 seconds. SQL and full output: [`docs/calibration.txt`](../calibration.txt).

| Product | Judged sales | Median | p95 | p99 | Max | Over 25 bps |
|---|---|---|---|---|---|---|
| BTC-USD | 649 | 2.0445 | 7.3059 | 10.4152 | 16.5341 | 0 |
| ETH-USD | 662 | 2.4136 | 8.3046 | 11.8910 | 15.5180 | 0 |
| SOL-USD | 640 | 1.3050 | 8.0230 | 13.0004 | 20.8810 | 0 |
| all | 1951 | 1.9535 | 7.9236 | 11.7761 | 20.8810 | 0 |

Other limits would have flagged these normal sales: 20 bps flags 1, 15 bps flags 6, 10 bps flags 42.

The window was extended from 2 h to 2 h 12 min **before** any loss was looked at. The laptop lost its
internet connection twice during the run (28 s and 423 s), and the 149 sales in the affected minutes are
`unverifiable`. The extra time replaces those minutes.

## Decisions
1. **The limit stays at 25 bps.** It is the lowest of the tested limits that flags no normal sale, and it
   is about twice the p99.
2. **One limit for all products.** Their p99 values differ by less than 3 bps, which does not justify three
   settings.
3. **`SALE_MIN_TRADES` stays at 5, but this run does not test it.** The quietest minute with a sale had 40
   trades, so the rule never applied. It is a guard for quiet markets, not a tuned value.

Planted sales were not used. A limit tuned on them would only show that the generator and the limit agree.

## Consequences
- **The margin is thin.** The largest normal loss was 20.9 bps, in a minute whose prices spanned 25 bps. In
  a more volatile market, normal sales will be flagged as `bad_price`. Two hours of one night do not cover
  such a market.
- Losses between a normal spread and 25 bps are not flagged per sale. They still count in the dashboard's
  net result against the market.
- These numbers describe synthetic sales. A real broker needs its own calibration with the same script.
