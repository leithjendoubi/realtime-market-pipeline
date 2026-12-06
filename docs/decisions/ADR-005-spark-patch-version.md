# ADR-005: PySpark 4.1.1 instead of 4.1.2

**Status:** accepted · 2026-12-06

## Context
The first version plan pinned PySpark `4.1.2` with delta-spark `4.3.x`. While verifying the matrix (M1) the
published package metadata disagreed with that pairing:

- `delta-spark 4.3.1` on PyPI declares `pyspark<=4.1.1,>=4.0.1`, so uv cannot resolve it together with
  `pyspark==4.1.2`.
- `delta-spark 4.4.x` allows `pyspark<=4.2.0`, but the official compatibility table on docs.delta.io
  does not list 4.4.x yet.
- The Delta Maven artifacts (`delta-spark_4.1_2.13`, 4.3.x and 4.4.x) compile against Spark `4.1.0`.

## Options
1. PySpark 4.1.2 + delta-spark 4.3.1 with a uv dependency override: contradicts Delta's own metadata.
2. PySpark 4.1.2 + delta-spark 4.4.1: compatible by pip metadata, but not in the official table.
3. **PySpark 4.1.1 + delta-spark 4.3.1:** every official source agrees (Delta table, pip metadata,
   Maven); still the 4.1 line; Spark 4.1.1 ships Hadoop 3.4.2 like 4.1.2.

## Decision
Option 3. PySpark, the Kafka connector and their Maven coordinates are pinned to `4.1.1`; Delta to
`4.3.1` (`io.delta:delta-spark_4.1_2.13:4.3.1`); hadoop-aws stays `3.4.2`.

## Consequences
- No dependency overrides; `uv lock` resolves cleanly.
- Revisit when docs.delta.io lists a Delta release whose pip metadata accepts a newer 4.1 patch.
  Changing the Spark patch does not invalidate checkpoints, but bump all four artifacts together.
