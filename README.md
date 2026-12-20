# realtime-market-pipeline

[![ci](https://github.com/leithjendoubi/realtime-market-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/leithjendoubi/realtime-market-pipeline/actions/workflows/ci.yml)

Live crypto trades from the Coinbase WebSocket → Kafka → Spark Structured Streaming → 1-minute
candles, VWAP and alerts in TimescaleDB, with every raw event kept in Delta Lake for replay and the
whole pipeline monitored in Grafana. It runs on a laptop with one command, and it was **killed on
purpose six ways** to prove that it neither loses nor duplicates data ([drills](docs/drills.md)).

![Real-time market dashboard](docs/img/market.png)
![Pipeline health dashboard](docs/img/pipeline-health.png)

## Architecture

```mermaid
flowchart LR
    ws["Coinbase WS<br/>market_trades"] --> p["Producer<br/>validate · dedupe<br/>idempotent, key=product_id"]
    p --> t[("market.trades.v1<br/>3 partitions")]
    p -.invalid.-> dlq[("market.trades.dlq")]
    t --> b["Spark bronze_ingest"] --> d[("Delta on SeaweedFS (S3)")]
    t --> c["Spark candles_1m<br/>watermark 30 s, 1-min windows"]
    c -->|upsert, one txn/batch| ts[("TimescaleDB<br/>candles_1m · alerts · ops")]
    c --> a[("market.alerts.v1")]
    d --> r["replay_batch<br/>exact diff"] --> ts
    ts --> g["Grafana"]
    pr["Prometheus"] --> g
```

Full diagram, delivery guarantee per edge and the ADRs: [docs/architecture.md](docs/architecture.md).

## Quick start

Requirements: Docker Desktop (8 GB+ for the WSL2 VM), [uv](https://docs.astral.sh/uv/), GNU make,
Python 3.12. Works under PowerShell/cmd and Git Bash.

```bash
git clone https://github.com/leithjendoubi/realtime-market-pipeline.git && cd realtime-market-pipeline
cp .env.example .env
make up          # Kafka (KRaft) + topics, SeaweedFS + bucket, TimescaleDB, Prometheus, Grafana
make producer    # Coinbase → Kafka
make stream      # Spark: bronze_ingest + candles_1m
```

Open Grafana at <http://localhost:3030> (admin / admin): dashboards **Real-time market** and
**Pipeline health**. Other UIs: Prometheus `:9090`, Spark `:4040` (bronze) and `:4041` (candles),
Kafka UI `:8090` after `make ui`. Spark never runs on the host; it runs in its own image
([ADR-002](docs/decisions/ADR-002-local-runtime.md)).

```bash
make test-unit                     # host-only unit tests (CI)
make test                          # everything incl. Spark + integration, inside the Spark image
make drill T=T1                    # one failure drill, evidence → docs/drills/T1.txt
make replay FROM=2026-12-11T06:00:00Z TO=2026-12-11T07:00:00Z
```

## How it works

- **Keys and ordering.** The Kafka key is `product_id`, so each product's trades stay in order on one
  partition. murmur2 happens to put ETH-USD and SOL-USD on the same partition; nothing assumes one
  product per partition ([ADR-001](docs/decisions/ADR-001-kafka-keys.md)).
- **Dedupe in the producer.** After a reconnect Coinbase re-sends its last 100 trades per product.
  The producer drops `trade_id`s it has already produced (bounded per-product cache, warmed from the
  Kafka tail on start). Dedupe cannot live in the streaming query: a second stateful operator would
  force append mode and hold every candle back until its window closes.
- **Event time and watermark.** Windows use exchange time. Events up to 30 s late update their
  candle; older ones are dropped and counted (`numRowsDroppedByWatermark` → `ops.stream_progress`).
- **Exact decimals.** Prices and sizes are strings in JSON, `DECIMAL(38,10)` in Spark and `numeric` in
  Postgres; VWAP is computed with bounded casts so it stays exact
  ([ADR-006](docs/decisions/ADR-006-decimal-arithmetic.md)).
- **Effectively-once.** Kafka → Spark is exactly-once through the checkpoint. Spark → TimescaleDB is
  at-least-once, made idempotent by `INSERT … ON CONFLICT (product_id, bucket_start) DO UPDATE` in one
  transaction per micro-batch. Alerts use `ON CONFLICT DO NOTHING RETURNING`, are published keyed by
  their natural key, then committed ([ADR-004](docs/decisions/ADR-004-alert-rules.md)).
- **Lag** is Spark's `maxOffsetsBehindLatest`, not consumer-group lag: Spark keeps offsets in its
  checkpoint and never commits them to Kafka.
- **Replay.** `replay_batch` recomputes candles from bronze with an exact dedupe on
  `(product_id, trade_id)` and the same `build_candles()` function, then diffs every column against
  the live table with no tolerance.

## Failure drills

Each drill is a script (`make drill T=T1`) that saves its evidence to [docs/drills/](docs/drills/).
All six passed on 2026-12-12 ([docs/drills.md](docs/drills.md)):

| Drill | What was broken | Result |
|---|---|---|
| T1 | `kill` the candles job mid-batch | resumed from checkpoint; 0 duplicate candles, 0 missing minutes, replay = live |
| T2 | producer frozen 2 min | reconnect logged with `gap_s=132.6`; lag back to 0 |
| T3 | 8 malformed messages | all 8 in the DLQ with `error_reason`; candles kept updating |
| T4 | events 20 s and 5 min late | 20 s counted; 5 min dropped and counted (`numRowsDroppedByWatermark` = 1) |
| T5 | Kafka broker restart | 0 delivery failures; bronze 0 duplicate / 0 missing offsets; replay = live |
| T6 | replay one clean hour from bronze | 0 diff rows over 180 candles, every column, no tolerance |

## Measured on a laptop

Over the clean hour 21:10–22:10 UTC on 2026-12-12 (3 pairs, no drills running;
`make measure` with `--from/--to`, full output in [docs/measure.txt](docs/measure.txt)):

- **Latency**, exchange trade time → candle row in TimescaleDB, over 180 candles:
  p50 **5.9 s**, p95 **6.6 s**.
- **Throughput**: ~11.1 trades/s through Kafka and both Spark queries; max lag 0.
  This is the live Coinbase rate for three pairs, not a load test.

## Versions

Every component is pinned to an exact version, checked against its primary source:
[docs/versions.md](docs/versions.md) (PySpark 4.1.1, Delta 4.3.1, Kafka 4.3.1, TimescaleDB 2.32.2-pg17).

## What would change in production

- A cluster (Kubernetes or a managed Spark) instead of `local[2]`, with more partitions and executors.
- Avro/Protobuf with a schema registry instead of JSON Schema in the producer.
- Kafka with replication factor 3 and `min.insync.replicas=2`; here it is one broker.
- A transactional or deduplicating alert consumer; the topic is at-least-once by design.
- Alerting on lag, DLQ rate and seconds-since-last-trade, not just dashboards.

## Limitations

- One broker on one machine: no replication, and memory is tight.
- Trades older than the 30-s watermark are dropped live by design; replay includes them, so a replay
  of such minutes differs on purpose (drill T4).
- Coinbase only; a feed outage longer than the 100-trade snapshot loses the trades in between.
