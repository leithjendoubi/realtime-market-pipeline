# ADR-003: Latency columns on `candles_1m`

**Status:** accepted · 2026-12-06

## Context
NFR-01 asks for measured end-to-end p50/p95 latency "from trade time to candle upsert". The spec's
`candles_1m` table has `updated_at` but no trade time, and the Day-5 plan mentions
"ingest_time → upsert time". `ops.stream_progress` has batch-level numbers only, not per-candle ones.

## Options
1. Compute latency in Spark per batch and write it to `ops.stream_progress`: measures Spark's view,
   not what a dashboard reader sees in the table.
2. Log per-trade latency in the producer: misses Kafka, Spark and the sink entirely.
3. **Store `max(event_time)` and `max(ingest_time)` of each candle** in the same aggregation, and
   measure `updated_at − last_event_time` in SQL.

## Decision
Option 3. `candles_1m` gets two extra columns, computed with `max()` in the one stateful
aggregation (no extra operator):

- `last_event_time`: newest exchange time in the candle.
- `last_ingest_time`: newest producer time in the candle.

**Latency per upsert = `updated_at − last_event_time`** (trade on the exchange → row visible in
TimescaleDB). `last_ingest_time − last_event_time` splits off the WebSocket/producer leg.
`sql/queries/latency.sql` computes p50/p95; `scripts/measure.py` prints them with the query.

## Consequences
- Every upsert overwrites `updated_at = now()`, so the measurement is for the most recent update of
  each candle, which is what the dashboard shows. Older updates of the same row are not kept.
- The replay diff (T6) must exclude `updated_at` (wall clock) but includes both new columns, since
  they are deterministic functions of the trades in the window.
