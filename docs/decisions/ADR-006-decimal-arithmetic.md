# ADR-006: Exact decimal arithmetic for candles and VWAP

**Status:** accepted · 2026-12-06

## Context
Prices and sizes are strings in JSON and `DECIMAL(38,10)` in Spark (spec §5). VWAP is
`Σ(price × size) / Σ size`. Spark's decimal rules make a naive implementation silently inexact:
`DECIMAL(38,10) × DECIMAL(38,10)` would need precision 77, so with
`spark.sql.decimalOperations.allowPrecisionLoss=true` (default) Spark *reduces the scale to 6*.
A trade of 0.00000003 BTC at 45,665.36 has a notional of 0.0013699608, which would become 0.001370.
Turning precision loss off instead makes the division overflow (`DECIMAL(38,38)`), which under
Spark 4's default ANSI mode raises and stops the query.

## Options
1. Accept scale 6 for notional: VWAP wrong in the 4th–6th decimal for small trades.
2. Use `double` for VWAP: forbidden on the price path, and not reproducible across replays.
3. **Bound the operands** with explicit casts chosen so Spark keeps the scale needed.

## Decision
Option 3, in `streaming/lib/candles.py`:

| Step | Type | Why |
|---|---|---|
| producer schema | price, size ≤ 12 integer + 10 fractional digits | makes the casts below safe |
| `price × size` | `DECIMAL(22,10) × DECIMAL(22,10)` → `DECIMAL(38,13)` | exact when price and size decimals add up to ≤ 13 (fixture: ≤ 11) |
| notional | `sum(...)` → `DECIMAL(38,13)` | exact sum |
| VWAP | `notional::DECIMAL(31,13) / volume::DECIMAL(38,10)` → `DECIMAL(38,10)` | quotient rounded HALF_UP to 10 decimals |

The casts cannot overflow while the per-minute notional per product is below 10^18.
`tests/spark/test_candles.py::test_vwap_is_exact_decimal` and the integration test compare
Spark's VWAP with an independent Python `Decimal` computation (60-digit context, quantised
HALF_UP to 10 decimals) and require equality.

## Consequences
- VWAP is deterministic and exact to 10 decimals, so replay (T6) can diff with no tolerance.
- A pair with prices or sizes ≥ 10^12 (some meme coins quoted in tiny units) is rejected by the
  producer schema into the DLQ, not silently mis-computed; supporting one means widening these
  types and re-deriving the scales (and a new checkpoint version, since the aggregation changes).
