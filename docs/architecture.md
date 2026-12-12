# Architecture

Source of the diagram used in the README. A PNG export (`docs/architecture.png`) is still
to do; GitHub renders the Mermaid below directly.

```mermaid
flowchart LR
    ws["Coinbase Advanced Trade WS<br/>market_trades + heartbeats<br/>(public, no auth)"]

    subgraph producer["Producer (Python, Compose service)"]
        direction TB
        norm["normalise → TradeEvent v1<br/>JSON Schema validation"]
        dedupe["dedupe trade_id<br/>(bounded per-product cache)"]
        kprod["idempotent producer<br/>acks=all · zstd · key=product_id"]
        norm --> dedupe --> kprod
    end

    subgraph kafka["Kafka 4.3 (KRaft)"]
        direction TB
        trades[("market.trades.v1<br/>3 partitions · 7 d")]
        dlq[("market.trades.dlq<br/>error_reason header · 14 d")]
        alerts_t[("market.alerts.v1<br/>key = natural key · 7 d")]
    end

    subgraph spark["Spark 4.1 Structured Streaming (two Compose services, local[2] each)"]
        direction TB
        bronze["bronze_ingest<br/>checkpoint …/bronze_ingest/v1"]
        candles["candles_1m<br/>watermark 30 s · 1-min windows<br/>ONE stateful op · update mode<br/>checkpoint …/candles_1m/v1"]
        replay["replay_batch (batch)<br/>dedupe (product_id, trade_id)<br/>exact diff vs candles_1m"]
    end

    delta[("Delta Lake on SeaweedFS (S3A)<br/>s3a://lake/bronze/trades<br/>partitioned by event_date")]

    subgraph tsdb["TimescaleDB"]
        direction TB
        c1m[("candles_1m (hypertable)<br/>PK product_id, bucket_start")]
        al[("alerts<br/>unique product_id, bucket_start, alert_type")]
        ops[("ops.stream_progress<br/>lag = maxOffsetsBehindLatest")]
    end

    prom["Prometheus<br/>kafka-exporter + producer /metrics"]
    graf["Grafana<br/>Market · Pipeline health<br/>(provisioned JSON)"]

    ws -->|wss| norm
    norm -.->|invalid| dlq
    kprod --> trades
    trades --> bronze --> delta
    trades --> candles
    candles -->|"foreachBatch: one transaction<br/>upsert ON CONFLICT DO UPDATE"| c1m
    candles -->|"insert ON CONFLICT DO NOTHING<br/>RETURNING"| al
    candles -->|new alerts, then commit| alerts_t
    bronze -. StreamingQueryListener .-> ops
    candles -. StreamingQueryListener .-> ops
    delta --> replay
    c1m --> replay
    kafka --> prom
    producer --> prom
    prom --> graf
    tsdb --> graf
```

## Guarantees, edge by edge

| Edge | Delivery | What makes it safe |
|---|---|---|
| Coinbase → producer | at-most-once per connection; re-sent on reconnect (snapshot) | reconnect with backoff + jitter, gap logged and exported; duplicates from the snapshot are dropped by `trade_id` |
| producer → Kafka | exactly-once per producer session | `enable.idempotence=true`, `acks=all`; bad input goes to the DLQ, never crashes the producer |
| Kafka → Spark | exactly-once into Spark state | offsets planned in the checkpoint's write-ahead log before each batch; `failOnDataLoss` left on |
| Spark → Delta (bronze) | exactly-once | Delta sink commits batch ids idempotently with the checkpoint |
| Spark → TimescaleDB | at-least-once, **effectively-once rows** | a re-run batch rewrites the same rows: upsert on `(product_id, bucket_start)` in one transaction |
| Spark → `market.alerts.v1` | at-least-once, same key | insert → publish + flush → commit; consumers dedupe on the natural key (ADR-004) |

## Decisions

- [ADR-001](decisions/ADR-001-kafka-keys.md) Kafka keys and partitioning (murmur2: BTC-USD → p0, ETH-USD and SOL-USD → p2)
- [ADR-002](decisions/ADR-002-local-runtime.md) Spark only in Docker, never on the Windows host; host ports from `.env`
- [ADR-003](decisions/ADR-003-latency-columns.md) `last_event_time` / `last_ingest_time` for latency
- [ADR-004](decisions/ADR-004-alert-rules.md) Alert rules on finalised minutes, idempotent publish order
- [ADR-005](decisions/ADR-005-spark-patch-version.md) PySpark 4.1.1 instead of 4.1.2
- [ADR-006](decisions/ADR-006-decimal-arithmetic.md) Exact decimal arithmetic for candles and VWAP
