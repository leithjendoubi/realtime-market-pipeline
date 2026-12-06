# ADR-001: Kafka message keys and partitioning

**Status:** accepted · 2026-12-06

## Context
`market.trades.v1` has 3 partitions (spec §5). Candles need all trades of a product, and the
producer's dedupe and Coinbase's trade ids are per product. The spec's example mapping
(BTC→p0, ETH→p1, SOL→p2) is illustrative; the real mapping is whatever the partitioner computes.

## Options
1. No key (round-robin / sticky): even load, but one product's trades scatter over partitions,
   losing per-product order.
2. **Key = `product_id`** with the default hash partitioner.
3. Custom partitioner (explicit product→partition table): perfect spread for 3 products, but
   non-standard, breaks when products are added, and other clients would disagree with it.

## Decision
Option 2: key = `product_id` on `market.trades.v1` and `market.alerts.v1` (alerts use their natural
key, ADR-004). The producer sets librdkafka `partitioner=murmur2_random` so keyed messages hash
exactly like the Java client (`(murmur2(key) & 0x7fffffff) % partitions`); librdkafka's own default
(`consistent_random`, CRC32) would put the same key elsewhere than a Java producer.

**Actual mapping (3 partitions), from `producer/partitioning.py` and observed on the live topic by
`scripts/check_producer.py` on 2026-12-06:**

| product_id | partition |
|---|---|
| BTC-USD | 0 |
| ETH-USD | 2 |
| SOL-USD | 2 |

Partition 1 is empty with the default three pairs, and ETH-USD and SOL-USD share partition 2.
`murmur2` is tested against Kafka's own test vectors (`tests/unit/test_producer_pipeline.py`).

## Consequences
- Same key → same partition → trades of one product are ordered in Kafka. There is no order across
  products, and nothing in the pipeline needs it.
- **Nothing may assume one product per partition.** Spark groups by `product_id`, never by
  partition; bronze checks contiguity per (partition, offset), not per product.
- Load is skewed: BTC-USD alone was ~90% of messages in the first live minutes (p0 +2,339 vs
  p2 +242 in 20 s). At 3 pairs this is harmless; at scale, more partitions (and/or more pairs)
  even it out. Changing the partition count remaps keys, so it is a planned migration (new topic
  version), not an in-place change.
- `DLQ` messages have no key (spec §5), so they spread freely on its single partition.
