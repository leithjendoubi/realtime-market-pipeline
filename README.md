<div align="center">

<img src="docs/img/banner.svg" alt="realtime-market-pipeline: live crypto trades to 1-minute candles, VWAP and alerts" width="100%">

<br>

[![ci](https://github.com/leithjendoubi/realtime-market-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/leithjendoubi/realtime-market-pipeline/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PySpark 4.1.1](https://img.shields.io/badge/PySpark-4.1.1-E25A1C?logo=apachespark&logoColor=white)
![Kafka 4.3.1](https://img.shields.io/badge/Kafka-4.3.1%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Delta Lake 4.3.1](https://img.shields.io/badge/Delta%20Lake-4.3.1-00ADD4)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-2.32%20·%20pg17-FDB515?logo=timescale&logoColor=black)
![Grafana 12.4](https://img.shields.io/badge/Grafana-12.4-F46800?logo=grafana&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-22c55e)](LICENSE)

**[Dashboards](#dashboards)** · **[Architecture](#architecture)** · **[Quick start](#quick-start)** · **[Failure drills](#failure-drills)** · **[Numbers](#measured-on-a-laptop)** · **[How it works](#how-it-works)**

</div>

Live trades from the **Coinbase WebSocket** flow through **Kafka** into two **Spark Structured Streaming**
jobs. One keeps every raw event in **Delta Lake** for replay; the other builds **1-minute candles, VWAP
and alerts** in **TimescaleDB**. **Grafana** shows the market and the health of the pipeline itself.
The whole stack runs on one laptop in Docker, and **six scripted failure drills** show what it survives and
what it doesn't:

- **After a trade reaches Kafka**, killing the candles job or restarting the broker lost nothing and
  duplicated nothing.
- **Trades made while the producer is down can be lost.** On reconnect Coinbase re-sends only the last 100
  trades per pair. Freezing the producer for 2 minutes lost more than 1,000 BTC-USD trades by my estimate
  ([evidence](docs/drills/T2.txt)).

<img src="docs/img/key-numbers.svg" alt="p50 latency 5.9 s, 6/6 failure drills passed, 0 diff rows on replay, 3 commands from clone to dashboard" width="100%">

## Dashboards

**Real-time market**: 1-minute candles with VWAP, volume, alerts and a missing-minutes check, per pair.

![Real-time market dashboard: BTC-USD candles with VWAP and alerts](docs/img/market.png)

**Pipeline health**: lag, throughput per partition, batch duration, DLQ, rows dropped by the watermark,
latency p50/p95 and producer reconnects.

![Pipeline health dashboard: lag, throughput, batch duration, DLQ, latency](docs/img/pipeline-health.png)

## Architecture

<img src="docs/img/architecture.svg" alt="Architecture: Coinbase → producer → Kafka → Spark bronze_ingest and candles_1m → Delta Lake and TimescaleDB → Grafana" width="100%">

| Component | What it does |
|---|---|
| **Producer** | Validates against JSON Schema, drops re-sent `trade_id`s, and writes idempotently (`acks=all`, keyed by `product_id`). Bad input goes to a DLQ, never crashes it. |
| **`bronze_ingest`** | Appends every raw event to Delta Lake on SeaweedFS (S3-compatible storage in Docker, not AWS), partitioned by date. |
| **`candles_1m`** | Event-time 1-minute windows, 30 s watermark, exact-decimal VWAP, upserted into TimescaleDB in one transaction per micro-batch, plus alert rules. |
| **`replay_batch`** | Recomputes candles from bronze with the same `build_candles()` and diffs every column against the live table. |

Mermaid source, delivery guarantee per edge and the ADRs: [docs/architecture.md](docs/architecture.md).

## Quick start

> **Needs** Docker Desktop (8 GB+ for the WSL2 VM), [uv](https://docs.astral.sh/uv/), GNU make and
> Python 3.12. Works under PowerShell/cmd and Git Bash.

```bash
git clone https://github.com/leithjendoubi/realtime-market-pipeline.git && cd realtime-market-pipeline
cp .env.example .env
make up          # Kafka (KRaft) + topics, SeaweedFS + bucket, TimescaleDB, Prometheus, Grafana
make producer    # Coinbase → Kafka
make stream      # Spark: bronze_ingest + candles_1m
```

Then open **Grafana at <http://localhost:3030>** (admin / admin).

<details>
<summary><b>Other UIs, tests, drills and replay</b></summary>

<br>

| UI | Port |
|---|---|
| Grafana | `:3030` |
| Prometheus | `:9090` |
| Spark UI (bronze / candles) | `:4040` / `:4041` |
| Kafka UI (after `make ui`) | `:8090` |

```bash
make test-unit                     # host-only unit tests
make test                          # everything incl. Spark + integration, inside the Spark image
make drill T=T1                    # one failure drill, evidence → docs/drills/T1.txt
make replay FROM=2026-12-11T06:00:00Z TO=2026-12-11T07:00:00Z
```

Spark never runs on the host; it runs in its own image ([ADR-002](docs/decisions/ADR-002-local-runtime.md)).

</details>

## Failure drills

Each drill is a script (`make drill T=T1`) that runs against the live stack and saves its evidence to
[docs/drills/](docs/drills/). Three stop a component (T1, T2, T5), two send bad or late events (T3, T4) and
one recomputes an hour from raw data (T6). **All six behaved as designed on 2026-12-12**
([full report](docs/drills.md)); for T2 the design is that the gap is visible, not that it is filled.

| | Drill | What was done | Result |
|:-:|---|---|---|
| ✅ | **T1** | `kill` the candles job mid-batch | resumed from checkpoint; 0 duplicate candles, 0 missing minutes, replay = live |
| ✅ | **T2** | producer frozen 2 min | reconnect logged with `gap_s=132.6`; lag back to 0; **more than 1,000 BTC-USD trades lost** (estimate: 132 s at the rate of the minutes around it, minus the 58 recovered) |
| ✅ | **T3** | 8 malformed messages | all 8 in the DLQ with `error_reason`; candles kept updating |
| ✅ | **T4** | events 20 s and 5 min late | 20 s counted; 5 min dropped and counted (`numRowsDroppedByWatermark` = 1) |
| ✅ | **T5** | Kafka broker restart | 0 delivery failures; bronze 0 duplicate / 0 missing offsets; replay = live |
| ✅ | **T6** | replay one clean hour from bronze | 0 diff rows over 180 candles, every column, no tolerance |

## Measured on a laptop

Over the clean hour 21:10–22:10 UTC on 2026-12-12 (3 pairs, no drills running), from
`make measure` ([full output](docs/measure.txt)):

| Metric | Value | Notes |
|---|---|---|
| Latency p50 | **5.9 s** | exchange trade time → candle row in TimescaleDB, 180 candles |
| Latency p95 | **6.6 s** | same window |
| Throughput | **~11.1 trades/s** | through Kafka and both Spark queries |
| Max lag | **0** | Spark `maxOffsetsBehindLatest` |

The throughput is the live Coinbase rate for three pairs, not a load test.

## How it works

<details>
<summary><b>Keys and ordering</b>: one product's trades stay in order</summary>

<br>

The Kafka key is `product_id`, so each product's trades stay in order on one partition. murmur2 happens
to put ETH-USD and SOL-USD on the same partition; nothing assumes one product per partition
([ADR-001](docs/decisions/ADR-001-kafka-keys.md)).

</details>

<details>
<summary><b>Dedupe in the producer</b>: and why not in Spark</summary>

<br>

After a reconnect Coinbase re-sends its last 100 trades per product. The producer drops `trade_id`s it
has already produced (bounded per-product cache, warmed from the Kafka tail on start). Dedupe cannot
live in the streaming query: a second stateful operator would force append mode and hold every candle
back until its window closes.

</details>

<details>
<summary><b>Event time and watermark</b>: late data is counted, not lost silently</summary>

<br>

Windows use exchange time. Events up to 30 s late update their candle; older ones are dropped and
counted (`numRowsDroppedByWatermark` → `ops.stream_progress`).

</details>

<details>
<summary><b>Exact decimals</b>: no floats anywhere near a price</summary>

<br>

Prices and sizes are strings in JSON, `DECIMAL(38,10)` in Spark and `numeric` in Postgres; VWAP is
computed with bounded casts so it stays exact ([ADR-006](docs/decisions/ADR-006-decimal-arithmetic.md)).

</details>

<details>
<summary><b>Effectively-once</b>: from Kafka to the database</summary>

<br>

Kafka → Spark is exactly-once through the checkpoint. Spark → TimescaleDB is at-least-once, made
idempotent by `INSERT … ON CONFLICT (product_id, bucket_start) DO UPDATE` in one transaction per
micro-batch. Alerts use `ON CONFLICT DO NOTHING RETURNING`, are published keyed by their natural key,
then committed ([ADR-004](docs/decisions/ADR-004-alert-rules.md)).

</details>

<details>
<summary><b>Lag</b>: why it is not consumer-group lag</summary>

<br>

Lag is Spark's `maxOffsetsBehindLatest`, not consumer-group lag: Spark keeps offsets in its checkpoint
and never commits them to Kafka.

</details>

<details>
<summary><b>Replay</b>: an exact, zero-tolerance check of the live table</summary>

<br>

`replay_batch` recomputes candles from bronze with an exact dedupe on `(product_id, trade_id)` and the
same `build_candles()` function, then diffs every column against the live table with no tolerance.

</details>

## Tech stack

Every component is pinned to an exact version, checked against its primary source
([docs/versions.md](docs/versions.md)).

| Layer | Tech |
|---|---|
| Source | Coinbase Advanced Trade WebSocket (`market_trades`, public) |
| Producer | Python 3.12, confluent-kafka, websockets, jsonschema, prometheus-client |
| Broker | Apache Kafka 4.3.1 (KRaft, single broker) |
| Processing | PySpark 4.1.1 Structured Streaming, `local[2]` per job, Java 17 |
| Lake | Delta Lake 4.3.1 on SeaweedFS (S3A) |
| Serving | TimescaleDB 2.32.2 on PostgreSQL 17 |
| Observability | Prometheus 3.16, kafka-exporter, Grafana 12.4 (provisioned dashboards) |
| Tooling | uv, ruff, pytest, GNU make, Docker Compose, GitHub Actions |

<details>
<summary><b>Repository layout</b></summary>

<br>

```text
producer/      Coinbase WS client, normalise + JSON Schema, dedupe, idempotent Kafka producer
streaming/     Spark jobs (bronze_ingest, candles_1m, replay_batch) and shared lib
sql/           TimescaleDB schema and the latency query
monitoring/    Prometheus config, Grafana provisioning and dashboards
scripts/       stack checks, measure, inject, failure drills (T1–T6)
docker/        producer and Spark images, init scripts
tests/         unit, Spark and integration tests + a recorded Coinbase fixture
docs/          architecture, ADRs, drills evidence, measurements, versions
```

</details>

<details>
<summary><b>What would change in production</b></summary>

<br>

- A cluster (Kubernetes or a managed Spark) instead of `local[2]`, with more partitions and executors.
- Avro/Protobuf with a schema registry instead of JSON Schema in the producer.
- Kafka with replication factor 3 and `min.insync.replicas=2`; here it is one broker.
- A transactional or deduplicating alert consumer; the topic is at-least-once by design.
- Alerting on lag, DLQ rate and seconds-since-last-trade, not just dashboards.

</details>

<details>
<summary><b>Limitations</b></summary>

<br>

- One broker on one machine: no replication, and memory is tight.
- Trades older than the 30-s watermark are dropped live by design; replay includes them, so a replay
  of such minutes differs on purpose (drill T4).
- Coinbase only; a feed outage longer than the 100-trade snapshot loses the trades in between.

</details>

## License

[MIT](LICENSE) © 2026 Leith Jendoubi
