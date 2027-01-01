# ADR-011: The web page is static and shows recorded minutes

**Status:** accepted · 2027-01-01

## Context
The page "Did you get a fair price?" (spec §14) lets a visitor describe one sale and gives the verdict of
ADR-008. It needs market data and a public address, and the stack runs only on one laptop.

## Options for the data
1. **A read-only API on the stack.** Live data, but the page is down whenever the laptop is off, and the
   laptop has to accept requests from the internet.
2. **A static page with a few exported minutes.** Works for every visitor at any time. The visitor can
   choose only from the minutes that were recorded.

## Decisions
1. **Option 2.** `scripts/export_page_data.py` writes `web/minutes.json` from two files that are already in
   the repository: the Coinbase recording (`tests/fixtures/coinbase_market_trades.jsonl`, nine complete
   minutes on 2026-12-06) and the evidence of drill T8 (`docs/drills/T8.txt`, the outage of 2026-12-28).
   The same input always gives the same file, and a unit test fails when the committed file is out of date.
   Running drill T8 again therefore also needs `make page-data`.
2. **Date and time are lists, not free text.** They offer only the minutes in that file.
3. **The candles must be those of the pipeline.** `build_candles()` runs only in Spark, so the script
   calculates the average itself, with the same rounding. `tests/spark/test_page_data.py` compares all 27
   candles with `build_candles()`.
4. **The rule exists twice, and a test holds both together.** Dragging needs the verdict in the browser, so
   `web/rules.js` ports `judge()` with exact decimals (`BigInt`). `tests/web/test_same_verdict.py` runs
   every unit test of `judge()` again and asks the browser the same question each time, plus 4,000 random
   sales around the limit.
5. **Cases that the recording cannot show are only tested.** No trades, too few trades and a minute that is
   not final do not occur in the stored minutes. Tests use changed copies of the data for them. The page
   never shows invented market data.
6. **No framework, no build step, no new dependency.** The browser tests drive an installed Chrome over its
   DevTools protocol with the `websockets` package that the producer already uses.
7. **Hosting: GitHub Pages**, from `.github/workflows/pages.yml`, started by hand. `web/` is the site.

## Consequences
- The page is not live, and it says nothing about today's prices.
- The limit (25 bps) and the minimum of 5 trades are exported from the defaults in `common/settings.py`. A
  changed default needs a new export, and the unit test says so.
- A change of `judge()` needs the same change in `web/rules.js`. The browser tests fail until it is there.
- The Spark image has no browser, so `make test` skips the page tests. `make test-page` and a CI job run
  them, and in CI a missing browser is a failure.
