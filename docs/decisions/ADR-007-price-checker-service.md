# ADR-007: The price checker is a small Python service

**Status:** accepted · 2026-12-28

## Context
Version 2 compares every (synthetic) sale with the market VWAP of its minute, `candles_1m.vwap`
(spec §13). Something has to consume `treasury.sales.v1`, wait until the minute of each sale is final,
judge it, store the verdict and publish an alert. There are a few sales per minute.

## Options
1. **Spark stream-stream join** of sales and trades in `candles_1m`: a second stateful operator, which
   the live query must not have (spec §4), and a changed checkpoint.
2. **A third Spark job:** keeps `candles_1m` untouched, but needs about 1 GB of memory on a laptop that
   has 8 GB for everything, plus its own watermark, to join a few rows with a table that already exists.
3. **A Python service** that consumes the sales and reads the candle from TimescaleDB.

## Decision
Option 3: the package `treasury/`, two Compose services on the existing producer image (128 MB limit
each). `price-checker` judges; `sales-generator` writes the synthetic sales. `candles_1m` is only read.

**Order of one checker cycle.** The idea is the one of ADR-004, extended to the Kafka offsets:
1. poll sales; send invalid ones to `treasury.sales.dlq` with an `error_reason` header; flush;
2. read the final-minute cutoff, then the feed gaps (ADR-009);
3. in one Postgres transaction: insert the sales `ON CONFLICT DO NOTHING`, judge the pending sales of
   final minutes, insert the verdicts `ON CONFLICT DO NOTHING RETURNING`, publish the *returned*
   `bad_price` rows to `treasury.price_alerts.v1`, flush, commit. Any delivery error raises and rolls back;
4. commit the Kafka offsets (`enable.auto.commit=false`).

Judging also runs in cycles without new sales, because old sales become final later.

**Errors end the process.** Compose restarts it and it continues from the last committed offset, like
the Spark jobs do from their checkpoint. There is no retry logic to get wrong.

**Duplicates.** The same `sale_id` with the same content is ignored. With different content it goes to
the DLQ as `conflicting_duplicate`, and the first version stays.

## Consequences
- **Rows are effectively-once:** a crash before step 4 repeats the batch, and the primary keys turn the
  repetition into a no-op.
- **Alerts and DLQ messages are at-least-once.** A crash between the flush and the commit in step 3
  publishes the same alert again. Its key is `sale_id`, so consumers can dedupe on it.
- If Kafka or TimescaleDB is down, the checker restarts until it is back. Sales wait in Kafka.
- One checker instance is enough and the topic has one partition. A second one would be safe, because
  the primary key of `sale_checks` allows one verdict per sale, but it would not be faster.
