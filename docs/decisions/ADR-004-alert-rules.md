# ADR-004: Alert rules

**Status:** accepted · 2026-12-07

## Context
FR-07: after each batch, evaluate "|1-min return| ≥ threshold" and "volume ≥ k × trailing 30-min
median", write to `alerts` and publish to `market.alerts.v1`. The spec leaves open which minutes are
evaluated, the exact return, the thresholds and how re-run batches stay duplicate-free.

## Decisions

**1. Only finalised minutes.** In update mode a minute's candle changes until the watermark passes
its end. A minute is final when

    bucket_start + 1 minute <= max(last_event_time over candles_1m) - 30 seconds

After the upsert of batch *n*, `max(last_event_time)` is the maximum event time Spark has seen up
to batch *n*, so the right-hand side is exactly the watermark Spark applies in batch *n+1*: every
later event for that minute is dropped, so an alerted candle can no longer change. (The watermark
is global across products, like Spark's.) Evaluating open minutes would alert on half-built
candles and, with `ON CONFLICT DO NOTHING`, freeze a wrong `metric_value`.

**2. Return = intrabar `(close − open) / open`** of that minute, in percent. Close-to-previous-close
would make a minute's alert depend on whether the previous minute exists; quiet minutes are real
gaps (never zero-filled), so a self-contained definition is deterministic and replayable.

**3. Volume spike:** `volume ≥ k × median(volume)` over the same product's candles in
`[bucket_start − 30 min, bucket_start)`, only when at least `ALERT_MIN_HISTORY` candles exist there
(missing minutes are not treated as zero volume). `metric_value` = volume / median.

**4. Thresholds (settings / `.env`):** `ALERT_PRICE_MOVE_PCT=0.25` (%), `ALERT_VOLUME_K=3`,
`ALERT_MIN_HISTORY=10`, `ALERT_LOOKBACK_MINUTES=120` (how far back finalised minutes are
re-evaluated; re-evaluation is free thanks to idempotency, and it covers catch-up after downtime).

**5. Idempotency and order** (inside the candles `foreachBatch`, one Postgres transaction):
1. upsert the batch's candles;
2. `INSERT … SELECT <rules> ON CONFLICT (product_id, bucket_start, alert_type) DO NOTHING
   RETURNING …`: only alerts that are new in this transaction come back;
3. publish those to `market.alerts.v1` with key `product_id|bucket_start|alert_type` (the
   natural key), then `flush()`; any delivery error raises;
4. commit.

## Consequences
- A crash before step 4 rolls the alert rows back; the re-run batch inserts and publishes them
  again. Consumers may therefore see the same alert twice **with the same key**, and dedupe on it
  (at-least-once publish, exactly-once rows in `alerts`).
- If Kafka is down, step 3 raises, the transaction rolls back and the batch fails: candles are
  delayed rather than published without their alerts.
- Alerts trail live candles by about one minute plus the 30 s watermark, by design.
