# ADR-002: Local runtime — Spark only in Docker, never on the Windows host

**Status:** accepted · 2026-12-06

## Context
The development laptop is Windows 11 with Docker Desktop on WSL2 and no Ubuntu distro. The primer's
"install Java and pyspark in WSL" path is not available, and PySpark on native Windows needs
`winutils.exe`/Hadoop-for-Windows workarounds that differ from how the jobs run anywhere else.
The laptop also runs other Compose projects that hold common host ports (3000, 5432, 8080, 8333) and
a native PostgreSQL on 5433.

## Options
1. PySpark on the Windows host with winutils: fragile, and not what production looks like.
2. Install a WSL distro just for Spark: changes system settings outside the repo.
3. **One project Spark image** (`docker/spark.Dockerfile`: Python 3.12 + Java 17 + pinned PySpark,
   Delta, Kafka connector and hadoop-aws jars resolved at build time) that runs every Spark job and
   Spark/integration test.

## Decision
Option 3.

| Piece | Runs in |
|---|---|
| Kafka, Kafka UI, SeaweedFS, TimescaleDB, Prometheus, kafka-exporter, Grafana | Compose (`make up`) |
| `bronze_ingest`, `candles_1m` | two Compose services from the Spark image, each `local[2]` with its own checkpoint |
| `replay_batch`, Spark + integration tests | one-off containers from the Spark image |
| Producer | Compose service; may run on the host for development (`localhost:29092`) |
| Unit tests (no Spark) | host and CI (`make test-unit`) |

- Two Spark services (not one app with two queries) keep raw persistence independent of the
  aggregation and make drill T1 a plain `docker compose kill spark-candles`.
- Host ports come from `.env` (`*_HOST_PORT`) and default to 29092, 8090, 8338, 5442, 9090, 3030 so the
  stack coexists with other local stacks. Containers always use the internal names
  (`kafka:9092`, `seaweedfs:8333`, `timescaledb:5432`).
- `make up` waits through `scripts/stack.py` instead of `docker compose up --wait`, because `--wait`
  reports one-shot init jobs that exit 0 as failures.

## Consequences
- The same image runs the stream, the tests and the replay, so "works in tests" means "works live".
- PySpark/delta-spark are locked in `uv.lock` (group `spark`) but never installed on the host;
  editors may not resolve those imports.
- Docker memory is the binding constraint (spec NFR-06: ~8 GB); every service has a `mem_limit`.
