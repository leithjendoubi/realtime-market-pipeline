# Real-Time Market Data Pipeline — Project Specification

> The plan this project was built from (v1.1, November 2026), cited in the code as "spec §N".
> It describes what was intended; what was measured is in the README and in [drills.md](drills.md).
> §13 (December 2026, version 2) and §14 (January 2027, version 3) are not in the original PDF.

**Event streaming · stateful stream processing · lakehouse · observability.**
Streaming live crypto trades through Kafka and Spark Structured Streaming into 1-minute candles, VWAP and
anomaly alerts, with replayable raw storage and full pipeline monitoring.

---

## §1 Executive summary

Trading desks and risk teams need market data in seconds, not hours. This project builds a **streaming
pipeline** that captures live trades from a public exchange feed, publishes them to **Apache Kafka**, and
uses **Spark Structured Streaming** to compute 1-minute OHLCV candles, VWAP and anomaly alerts in near real
time. It also keeps every raw event in a **Delta Lake** bronze table for replay and audit.

The focus is on the hard parts of streaming: partitioning and keys, delivery
guarantees, event time vs processing time, watermarks and late data, checkpointing, dead-letter queues and
observability. Each one is proven with a documented failure drill.

| | |
|---|---|
| **Business question** | What are the live 1-minute candles and VWAP per trading pair, and which pairs are moving abnormally right now? |
| **Data** | Coinbase Advanced Trade public WebSocket (`market_trades` channel). Free, runs 24/7, no authentication for market data. |
| **Stack** | Python 3.12 · Kafka (KRaft) · Spark Structured Streaming (PySpark) · Delta Lake on SeaweedFS (S3) · TimescaleDB · Prometheus · Grafana |
| **Skills demonstrated** | Topic design · idempotent producer · DLQ · event-time windows · watermarks · dedupe · checkpointing · upserts · replay · monitoring |
| **Deliverables** | Public repo · one-command stack · Grafana dashboards · failure-drill report · README |
| **Runs on** | Laptop: Windows 11 + WSL2 + Docker Desktop (8 GB RAM for Docker). No cloud costs. |

---

## §2 Business context & objectives

Batch pipelines answer "what happened yesterday". Market surveillance, risk limits and trading dashboards
need "what is happening now", reliably, even when connections drop, messages arrive late or a job crashes.

| # | Question | Answered by |
|---|---|---|
| Q1 | What are the 1-minute OHLCV candles and VWAP for each pair, updated continuously? | `candles_1m` (TimescaleDB) |
| Q2 | Which pairs show an abnormal price move or volume spike right now? | `market.alerts.v1`, `alerts` table |
| Q3 | Is the pipeline keeping up? What are the lag, throughput and end-to-end latency? | Prometheus + `ops.stream_progress` |
| Q4 | Can we reproduce any past hour exactly, for an audit or after a bug fix? | Bronze Delta table + replay job |

**Target Grafana dashboard (wireframe):** "Real-time market · BTC-USD" — last 1 hour, refresh 5 s, pairs
BTC · ETH · SOL. Main panel: 1-minute candles + VWAP line. Side panel: alerts from `market.alerts.v1`
("price move ≥ threshold", "volume spike ≥ k × median"). Bottom row: consumer lag (msgs), throughput
(events/s), batch duration (seconds), DLQ (1 h, messages). Health values are placeholders until measured.

### Success criteria

| Criterion | Target | How it is verified |
|---|---|---|
| End-to-end latency | Measure p50 / p95 from trade time to candle upsert. Report real numbers; aim for p95 under 10 s | `ops.stream_progress` + SQL percentile query |
| No duplicates after a crash | 0 duplicate candles and 0 gaps after killing and restarting Spark | Failure drill T1 (§7) |
| Late data handled as designed | Events ≤ 30 s late included; later events dropped and counted | Drill T4 + `numRowsDroppedByWatermark` metric |
| Bad input never stops the pipeline | Malformed messages land in the DLQ with a reason | Drill T3 |
| Replayable | Recomputing one hour from bronze equals the live table | Drill T6: diff query returns 0 rows |

### Scope

**In scope**
- 3–10 liquid pairs (start with BTC-USD, ETH-USD, SOL-USD)
- Single-broker Kafka in KRaft mode, 3 partitions
- Spark Structured Streaming jobs: bronze + candles
- TimescaleDB serving layer, Grafana, Prometheus
- Failure drills and a replay job

**Out of scope (v1)**
- Order-book (level2) reconstruction
- Trading strategies or price prediction
- Multi-broker cluster / high availability
- Cloud deployment (covered in Project 03)
- Kafka transactions for end-to-end exactly-once (discussed, not built)

---

## §3 Data source

The pipeline reads the **Coinbase Advanced Trade** public market-data WebSocket. Market-data channels need
no API key. The feed runs 24/7, so a demo always has live data.

```text
# Endpoint (public market data)
wss://advanced-trade-ws.coinbase.com

# Subscribe: one message per channel
{"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD", "SOL-USD"], "channel": "market_trades"}
{"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD", "SOL-USD"], "channel": "heartbeats"}
```

| Channel | Purpose in this project | Notes |
|---|---|---|
| `market_trades` | Source of every trade: price, size, side, trade id, exchange time | Verify exact field names from a captured sample before parsing |
| `heartbeats` | Keeps the connection open and lets you detect silent stalls | Subscriptions with no updates can be closed by the server after about a minute |

**Data facts that shape the design**
- **Two clocks:** each trade has an exchange timestamp (event time). The producer adds `ingest_time`. All
  windows use event time; latency is measured as the difference.
- **Disconnects happen:** the producer must reconnect with exponential backoff, re-subscribe, and log the
  gap. The gap appears on the dashboard and is never hidden.
- **Duplicates are possible** around reconnects. `trade_id` lets Spark drop duplicates inside the watermark.
- **Volumes vary by pair.** Liquid pairs give steady data; quiet pairs give empty minutes, which the
  dashboard must show as gaps, not zeros.
- **Fallback source:** if the feed changes, the legacy Exchange feed (`wss://ws-feed.exchange.coinbase.com`,
  `matches` channel) gives the same kind of data.

> **Day-1 rule:** Record 10 minutes of raw messages to `tests/fixtures/coinbase_market_trades.jsonl` before
> writing the producer. The TradeEvent schema in §5 must be confirmed against that file.

---

## §4 Solution architecture

Kafka decouples ingestion from processing: the producer only captures and validates, Spark only computes,
and either side can restart without losing data.

```text
Coinbase WS ──wss──▶ Python producer ──▶ Kafka (KRaft)                    Spark Structured Streaming
(market_trades       schema check         ├─ market.trades.v1 ─────────▶ bronze_ingest ──▶ Delta Lake on SeaweedFS (S3)
 + heartbeats,       dedupe trade_id      │  3 partitions, key=product_id  raw events → Delta      bronze.trades, _checkpoints/
 public, no auth)    acks=all,            │                   └────────▶ candles_1m ──upsert──▶ TimescaleDB
                     idempotent           ├─ market.trades.dlq ◀─invalid   watermark 30 s          candles_1m, alerts, ops.*
                                          └─ market.alerts.v1 ◀──alerts─  1-min windows, OHLCV + VWAP,
                                                                          alert rules (1 stateful op)
Kafka UI (topics · offsets · messages)   Prometheus (kafka-exporter, topic throughput) ──▶ Grafana
                                                                     TimescaleDB ──▶ Grafana
Grafana: Market (candles · VWAP · alerts) · Pipeline health (lag · throughput · DLQ)

Resilience: Spark checkpoints · idempotent upserts · dead-letter queue · replay from bronze · failure drills (§7)
One command: make up · Docker Compose on Windows 11 + WSL2 (give Docker at least 8 GB RAM)
```

One topic per purpose; two Spark queries with separate checkpoints; TimescaleDB serves Grafana. Lag comes
from Spark progress metrics; Prometheus tracks topic throughput.

| Component | Responsibility | Key design choice |
|---|---|---|
| Producer (Python) | WebSocket → validate → dedupe → Kafka | `acks=all`, `enable.idempotence=true`, key = `product_id`; drops re-sent `trade_id`s; invalid messages go to the DLQ |
| Kafka (KRaft) | Durable, ordered, replayable log | 3 partitions for parallelism; 7-day retention so the stream can be replayed |
| bronze_ingest (Spark) | Persist every event + Kafka metadata | Delta sink with its own checkpoint, partitioned by `event_date` |
| candles_1m (Spark) | Window, aggregate, alert | Event-time watermark 30 s; exactly one stateful operator (update mode); `foreachBatch` upsert so replays are idempotent |
| TimescaleDB | Low-latency serving for dashboards | Hypertable on `bucket_start`; primary key (product_id, bucket_start) |
| Prometheus + Grafana | Market view and pipeline health | Dashboards provisioned as JSON in the repo |

### Why these choices
- **Kafka between producer and Spark:** absorbs bursts, survives restarts, and lets you replay. A direct
  WebSocket → Spark link has none of these.
- **Two Spark queries, not one:** raw persistence must never be blocked by aggregation bugs. Each query has
  its own checkpoint and can be redeployed alone.
- **TimescaleDB for serving:** Grafana needs fast, indexed queries over recent time ranges; scanning Delta
  files is meant for history and replay.
- **Upsert instead of append:** Spark gives at-least-once delivery to external sinks. Upserting on a natural
  key turns that into effectively-once results.
- **Dedupe in the producer, not in Spark:** Spark only allows chained stateful operators (dedupe →
  aggregation) in *append* mode, which would hold every candle back until its window closes. Live candles
  need *update* mode, so the streaming query keeps one stateful operator.
- **Lag from Spark, not from Kafka consumer groups:** Spark keeps offsets in its checkpoint and never commits
  them to Kafka, so lag comes from the query's `maxOffsetsBehindLatest` metric.

---

## §5 Event & storage model

**Keys and partitions.** Same key → same partition → strict order per product (e.g. BTC-USD → p0,
ETH-USD → p1, SOL-USD → p2). Spark stores one offset per partition in its checkpoint.

**Event time, windows and the watermark.** Watermark = max event time seen − 30 s. Windows before the
watermark are final and their state is freed. An event late but within 30 s is included; an event later
than the watermark is dropped and counted.

### TradeEvent v1 (Kafka message value, JSON)

| Field | Type | Description |
|---|---|---|
| `schema_version` | int | Always 1 for this version; enables safe evolution |
| `trade_id` | string | Exchange trade id. Dedupe key |
| `product_id` | string | e.g. `BTC-USD`. Also the Kafka message key |
| `price`, `size` | string → decimal | Kept as strings in JSON to avoid float rounding; cast to `DECIMAL(38,10)` in Spark |
| `side` | string | `BUY` / `SELL` as reported by the feed |
| `event_time` | ISO-8601 UTC | Exchange trade time. Used for windows and watermark |
| `ingest_time` | ISO-8601 UTC | Set by the producer. Used to measure latency |

### Kafka topics

| Topic | Partitions | Key | Retention | Purpose |
|---|---|---|---|---|
| `market.trades.v1` | 3 | product_id | 7 days | All valid trade events |
| `market.trades.dlq` | 1 | none | 14 days | Invalid messages + `error_reason` header |
| `market.alerts.v1` | 1 | product_id | 7 days | Anomaly alerts for downstream consumers |

### Storage tables

```sql
-- TimescaleDB: serving layer
create table candles_1m (
  product_id   text        not null,
  bucket_start timestamptz not null,
  open numeric, high numeric, low numeric, close numeric,
  volume numeric, vwap numeric, trade_count int,
  updated_at   timestamptz not null default now(),
  primary key (product_id, bucket_start)
);
select create_hypertable('candles_1m', 'bucket_start');

-- alerts(alert_id, product_id, bucket_start, alert_type, metric_value, threshold, created_at)
-- ops.stream_progress(query_name, batch_id, input_rows, input_rows_per_s, processed_rows_per_s,
--                     batch_duration_ms, watermark, rows_dropped_by_watermark, recorded_at)

-- Delta (SeaweedFS S3): s3a://lake/bronze/trades  partitioned by event_date
--   all TradeEvent fields + kafka_topic, kafka_partition, kafka_offset, kafka_timestamp
```

### Candle definitions
- **open / close** = price of the earliest / latest trade in the window by event time (`min_by` / `max_by`),
  not by arrival order
- **high / low** = max / min price · **volume** = Σ size · **trade_count** = number of trades
- **VWAP** = Σ(price × size) / Σ size: the volume-weighted average price for the minute

---

## §6 Requirements

### Functional requirements

| ID | Requirement |
|---|---|
| FR-01 | Connect to the market-data WebSocket; subscribe to `market_trades` and `heartbeats` for configured pairs; reconnect with exponential backoff and re-subscribe. |
| FR-02 | Normalise each trade to TradeEvent v1, validate it against a JSON Schema and drop `trade_id`s already sent (per-product cache); invalid messages go to `market.trades.dlq` with an `error_reason` header. |
| FR-03 | Produce valid events to `market.trades.v1` keyed by `product_id`, with `acks=all`, idempotence enabled and compression. |
| FR-04 | `bronze_ingest`: write every event plus Kafka metadata to a Delta table on S3-compatible storage (SeaweedFS), partitioned by `event_date`, with a dedicated checkpoint. |
| FR-05 | `candles_1m`: 30 s event-time watermark; 1-minute tumbling windows per product; OHLCV, VWAP, trade count. Exactly one stateful operator, so `update` output mode is allowed. |
| FR-06 | Upsert candles into TimescaleDB inside `foreachBatch` (`on conflict … do update`) so a re-processed micro-batch gives the same result. |
| FR-07 | After each batch, evaluate alert rules (\|1-min return\| ≥ threshold; volume ≥ k × trailing 30-min median); write to `alerts` and publish to `market.alerts.v1`. |
| FR-08 | Record streaming progress per batch to `ops.stream_progress`, including rows dropped by the watermark and the Kafka source's `maxOffsetsBehindLatest` (the real lag). |
| FR-09 | Replay job (batch Spark): recompute candles for a time range from bronze with exact dedupe on `trade_id`, and diff them against `candles_1m`. |
| FR-10 | Grafana dashboards (market + pipeline health) and Prometheus scrape config provisioned from the repo. |

### Non-functional requirements

| ID | Quality | Requirement |
|---|---|---|
| NFR-01 | Latency | End-to-end p95 measured and published; trigger interval configurable (default 5 s). |
| NFR-02 | Fault tolerance | Any component can be restarted without duplicates in `candles_1m` or unexplained gaps. |
| NFR-03 | Replayability | Kafka retention and bronze Delta allow recomputation of any hour within retention. |
| NFR-04 | Observability | Lag, throughput, batch duration, DLQ count and dropped-late rows visible in Grafana. |
| NFR-05 | Reproducibility | Pinned Spark, delta-spark, hadoop-aws and Kafka client versions; `make up` on a clean machine. |
| NFR-06 | Resource use | Runs in about 8 GB of Docker memory; Spark in `local[2]` mode; pair count configurable. |

---

## §7 Quality, resilience & testing

### Data quality checks

| Stage | Check | On failure |
|---|---|---|
| Producer | JSON Schema: required fields, types, `price > 0`, `size > 0`, known `product_id` | Send to DLQ with reason; increment counter |
| Producer | Duplicate `trade_id` (re-sent after a reconnect) | Dropped by a per-product cache; the replay job dedupes exactly |
| Spark | Event older than watermark | Dropped; counted in progress metrics |
| Serving | Candle invariants: `low ≤ open, close ≤ high`; `low ≤ vwap ≤ high`; `volume > 0` | SQL test fails CI / drill report |
| Serving | Gaps: minutes without candles for liquid pairs | Shown on dashboard; explained by producer reconnect log |

### Failure drills (the most convincing part of the README)

| ID | Drill | Expected result | Evidence to keep |
|---|---|---|---|
| T1 | Kill the candles job mid-stream, restart it | Resumes from checkpoint; 0 duplicates, 0 gaps | Duplicate/gap SQL before and after |
| T2 | Stop the producer for 2 minutes | Lag returns to 0; gap visible and logged | Grafana screenshot + log lines |
| T3 | Inject malformed messages | They land in the DLQ; pipeline keeps running | Kafka UI screenshot of the DLQ |
| T4 | Inject events 20 s and 5 min late | First counted; second dropped and counted | Candle diff + dropped-rows metric |
| T5 | Restart the Kafka broker | Producer retries; no loss beyond the outage | Producer log + offsets |
| T6 | Replay one hour from bronze | Recomputed candles equal the live table | Diff query returning 0 rows |

### Test strategy
- **Unit (pytest):** message parsing and validation from recorded fixtures. Candle logic as a pure function
  tested on **static** Spark DataFrames: same code, batch input.
- **Integration:** Compose-based test: produce fixture events into Kafka, run one micro-batch with
  `trigger(availableNow=True)`, assert candles in TimescaleDB.
- **Drills:** T1–T6 scripted in `scripts/drills/`, results written to `docs/drills.md` with screenshots and
  query output.

> **Design tip that makes testing easy:** write the aggregation as
> `def build_candles(df: DataFrame) -> DataFrame`. The streaming job calls it on the stream, and the tests
> and the replay job call it on static data. One implementation, three uses.

---

## §8 Repository & conventions

```text
realtime-market-pipeline/
├── README.md   Makefile   docker-compose.yml   .env.example   pyproject.toml
├── producer/
│   ├── ws_client.py           # connect, subscribe, heartbeats, reconnect
│   ├── normalise.py           # raw message → TradeEvent v1
│   ├── kafka_producer.py      # idempotent producer, DLQ routing
│   └── schemas/trade_event_v1.json
├── streaming/
│   ├── lib/candles.py         # build_candles(): pure, testable
│   ├── lib/sinks.py           # foreachBatch upsert, alerts, progress
│   ├── jobs/bronze_ingest.py  jobs/candles_1m.py  jobs/replay_batch.py
│   └── conf/spark-defaults.conf   # pinned packages, S3A → SeaweedFS
├── sql/init/                  # hypertable, alerts, ops schema
├── monitoring/prometheus.yml   monitoring/grafana/provisioning/
├── scripts/drills/            # T1–T6
├── tests/unit/  tests/integration/  tests/fixtures/coinbase_market_trades.jsonl
├── docs/  architecture.png  drills.md  decisions/ADR-001-kafka-keys.md
└── .github/workflows/ci.yml
```

**Conventions**
- Topic names: `domain.entity.version`
- Each Spark query has its own checkpoint path and name
- All timestamps in UTC; convert only in Grafana
- Config via environment variables; pair list in one place

**Makefile targets**
```text
make up            # Kafka, SeaweedFS, Timescale, Grafana…
make producer      # start ingestion
make stream        # start both Spark queries
make test          # unit + integration
make drill T=T1    # run a failure drill
make replay FROM=… TO=…
```

---

## §9 Delivery plan

Seven days at 3–4 focused hours. **Rule:** by Day 7 the stream runs end to end with a README, even if
stretch goals are skipped. Unit tests (static DataFrames) run Days 2–6; the decision log (ADRs) runs all
week. Day 6 is reserved for failure drills, which turn a demo into evidence.

| Day | Build | Definition of done |
|---|---|---|
| 1 | Compose stack (Kafka KRaft, Kafka UI, SeaweedFS S3, TimescaleDB, Prometheus, kafka-exporter, Grafana); record a 10-minute WebSocket sample | All services healthy; fixture file committed; TradeEvent fields confirmed |
| 2 | Producer: normalise, validate, dedupe, DLQ, idempotent producer, reconnect + heartbeats; unit tests | Events visible in Kafka UI, keyed by product; bad messages in DLQ |
| 3 | Spark `bronze_ingest` → Delta on SeaweedFS (S3A) with checkpoint and Kafka metadata | Delta table readable in a batch query; restart resumes from offsets |
| 4 | `build_candles()` with watermark and windows; `foreachBatch` upsert to TimescaleDB | Candles update live; unit tests on static DataFrames pass |
| 5 | Alert rules, `ops.stream_progress` (incl. lag), Prometheus throughput, Grafana dashboards as code | Both dashboards load from provisioning; latency query works |
| 6 | Failure drills T1–T6 and replay job; write `docs/drills.md` | Every drill has evidence (query output or screenshot) |
| 7 | README, architecture image, dashboard screenshots | Fresh clone runs from the README; all numbers measured |

**Stretch goals (only after Day 7 is done)**
- Avro + Schema Registry with a backward-compatible schema change (v2 adds a field)
- Same aggregation in Apache Flink, compared with Spark in an ADR
- Z-score anomaly detection on rolling statistics
- Kafka transactions and a discussion of true exactly-once

---

## §10 Working order

1. Versions first: check the version matrix against the official compatibility tables before any code.
2. Fixtures before parsers: the recorded WebSocket file defines the schema.
3. Failure drills are the source of truth: the pipeline is finished only when T1-T6 pass.

The day-by-day deliverables are in §9.

---

## §11 Acceptance criteria & risks

### Definition of done for the project
- [ ] `make up` + `make producer` + `make stream` → live candles in Grafana on a clean machine
      (works on the development laptop; not tried on a second machine yet)
- [x] Failure drills T1–T6 documented with evidence in `docs/drills.md`
- [x] Latency p50/p95 and throughput measured and reported with the query that produced them (`docs/measure.txt`)
- [x] Unit tests for normalisation, validation and `build_candles()`; integration test with `availableNow`
- [x] Dashboards and Prometheus config provisioned from the repo
- [x] README with architecture image, dashboard screenshots, drills table and ADRs

### Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Spark / Delta / Kafka connector / hadoop-aws version mismatch | Lost day on errors | Version matrix on Day 1; pin all four together. Since Delta 4.1, Maven artifacts carry the Spark version (e.g. `delta-spark_4.1_2.13`) |
| Docker memory pressure on the laptop | Crashes, slow batches | 8 GB to WSL2; Spark `local[2]`; 3 pairs first; stop Kafka UI when not needed |
| WebSocket API changes or disconnects | No data | Recorded fixtures for dev/CI; reconnect logic; fallback Exchange feed |
| Quiet pairs produce empty minutes | Misleading charts | Use liquid pairs; show gaps explicitly |
| Old tutorials use `minio/minio`, which can no longer be pulled | Stack won't start | Use SeaweedFS (S3 API) as specified; RustFS or Garage are alternatives; S3A only needs an endpoint and keys |

---

## §12 References

| Resource | Use it for |
|---|---|
| Coinbase Developer Platform · Advanced Trade WebSocket docs | Endpoints, channels, subscribe messages, heartbeats |
| Apache Kafka documentation (`kafka.apache.org/documentation`) | KRaft mode, producer configs, idempotence, retention |
| Spark Structured Streaming Programming Guide | Watermarks, windows, output modes, foreachBatch, checkpoints, progress metrics |
| Delta Lake documentation (`docs.delta.io`) | Spark integration, compatibility table, S3 storage configuration |
| TimescaleDB documentation | Hypertables, time_bucket, indexing |
| Grafana and Prometheus documentation | Provisioning dashboards as code, kafka-exporter metrics |

Endpoints and channel names were checked against Coinbase's documentation in November 2026. Confirm them
again with a recorded sample on Day 1.

---

## §13 Version 2: sale price check

*Added in December 2026. This section is not in the original PDF.*

**Question:** When we sell crypto, did our broker give us a fair price, and how much did we lose when it
didn't?

**Story:** Acme Payments GmbH receives crypto from customers and sells it for USD through a broker many
times a day. Each sale is compared with the market VWAP of the same minute (`candles_1m.vwap`) and gets a
verdict: `fair`, `bad_price`, or `unverifiable` when the market data for that minute is missing or
incomplete. A sale without a verdict yet is *pending*, which is computed and never stored.

**What is real:** the market prices are real Coinbase trades. The company, the broker and every sale are
**synthetic**.

**Out of scope:** other exchanges, broker fees, buy orders, FX conversion, price prediction, machine
learning, a web UI, cloud deployment.

### Requirements

| ID | Requirement |
|---|---|
| FR-11 | Generate synthetic sales at the latest real market price minus a small spread, label them `synthetic`, and plant a configurable share of clearly bad ones. Record which ones in an answer key that the checker never reads. |
| FR-12 | Validate every sale against Sale v1; send invalid sales, and a repeated `sale_id` with different content, to `treasury.sales.dlq` with an `error_reason` header. |
| FR-13 | Publish every period without a market feed (reconnect, restart) to `market.feed_gaps.v1` before the trades that follow it. |
| FR-14 | Judge a sale only when its minute is final (ADR-004), with the rule of ADR-008. Refuse to judge (`unverifiable`) on a feed gap, a missing candle or a thin market. |
| FR-15 | Store exactly one verdict per sale with the market values and the limit it used; never change it. |
| FR-16 | Publish every `bad_price` verdict to `treasury.price_alerts.v1`, keyed by `sale_id`, at least once. |
| FR-17 | Recompute stored verdicts for a time range and report every difference (`make recheck`). |
| FR-18 | Provision a Grafana dashboard with the money lost, the net result, bad, unverifiable and pending sales. It must say that the sales are synthetic. |
| FR-19 | Apply the new tables to an existing database without losing data (`make migrate`). |

### Topics

| Topic | Partitions | Key | Retention | Purpose |
|---|---|---|---|---|
| `treasury.sales.v1` | 1 | sale_id | 7 days | Synthetic sales |
| `treasury.sales.dlq` | 1 | none | 14 days | Invalid sales + `error_reason` header |
| `treasury.price_alerts.v1` | 1 | sale_id | 7 days | `bad_price` verdicts |
| `market.feed_gaps.v1` | 1 | none | 7 days | Periods without a market feed |

### Failure drills

| ID | Drill | Expected result |
|---|---|---|
| T7 | 20 planted bad sales among normal ones | Every planted sale with market data is `bad_price`; a separate SQL check agrees; flagged normal sales are reported |
| T8 | Producer stopped for 3 minutes while sales continue | Sales stay pending, then every sale in an affected minute is `unverifiable` |
| T9 | `price-checker` killed while sales arrive | No sale lost, no second verdict, recheck shows 0 differences |
| T10 | Malformed and conflicting sales | All in the DLQ with a reason; the checker keeps running |

### Limitations

- The market is Coinbase only. A broker can be fair on another market.
- A one-minute VWAP is an estimate, not the exact price at that second.
- Broker fees are ignored.
- Trades dropped by the 30 s watermark can make a candle slightly incomplete without a recorded gap.
- The sales are synthetic, so detection rates say nothing about a real broker.

---

## §14 Version 3: the web page "Did you get a fair price?"

*Added in January 2027. This section is not in the original PDF.*

**Question:** A visitor describes one sale. Was the price fair, bad, or can nobody say?

**What is real:** the market prices are real Coinbase trades, recorded on 2026-12-06. The sale is
**invented**, and the page says so.

**Out of scope:** live prices, accounts, stored input, other markets, a build step.

### Requirements

| ID | Requirement |
|---|---|
| FR-20 | One static page, `web/`, that works without the stack. It loads nothing from other sites. |
| FR-21 | Export its market data with a script from files in this repository. Offer only complete recorded minutes and the minutes of the feed outage of drill T8. |
| FR-22 | Give the verdict of `judge()` (ADR-008) with exact decimals. A test compares both on every unit test case. |
| FR-23 | Draw the sale as an alignment chart: a straight line from the market average through the price to the gain or loss. Without an average there is no line. |
| FR-24 | Always write the answer in words, with a sum that can be checked by hand. |
| FR-25 | Work with the keyboard alone and announce the answer to screen readers after a check, not during a drag. Respect `prefers-reduced-motion`. |
| FR-26 | Work at 1440, 1280 and 390 px width with nothing cut off and no number crossed by the line. |

### What the page answers

| Case | Answer |
|---|---|
| `bad_price` | You lost (amount) |
| `fair` | Your price was fair |
| `feed_gap`, `no_candle`, `thin_market` | We can't say, with the reason |
| minute not final | It is too early |
| empty or unreadable field | We still need the price, or the amount |

The stored minutes contain the first three: bad, fair and a feed gap. The others are covered by tests only.
