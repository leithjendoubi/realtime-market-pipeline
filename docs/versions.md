# Version matrix

Every version below was checked against the primary source on **2026-12-06**. No `latest` tags
anywhere. The four Spark-side artifacts are pinned together; see
[ADR-005](decisions/ADR-005-spark-patch-version.md) for why PySpark is 4.1.1 and not 4.1.2.

## Spark side (pinned together)

| Component | Exact version | Source | Evidence |
|---|---|---|---|
| Java (Spark image) | 17 (`eclipse-temurin:17.0.21.1_2-jre-noble`) | [Spark POM v4.1.1](https://github.com/apache/spark/blob/v4.1.1/pom.xml) | `<java.version>17</java.version>` |
| PySpark | **4.1.1** | [PyPI pyspark](https://pypi.org/project/pyspark/4.1.1/) | released 2026-01-09 |
| delta-spark (pip) | **4.3.1** | [PyPI delta-spark](https://pypi.org/project/delta-spark/4.3.1/) | `requires_dist: pyspark<=4.1.1,>=4.0.1` |
| Delta (Maven) | `io.delta:delta-spark_4.1_2.13:4.3.1` | [Maven Central](https://repo1.maven.org/maven2/io/delta/delta-spark_4.1_2.13/) | Spark-suffixed artifact; POM compiles against `spark-sql_2.13:4.1.0` |
| Delta ↔ Spark | Delta 4.3.x ↔ Spark 4.0.x / 4.1.x | [docs.delta.io releases](https://docs.delta.io/latest/releases.html) | compatibility table (4.4.x not yet listed there) |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1` | [Maven Central](https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.1/) | equals PySpark exactly |
| hadoop-aws | `org.apache.hadoop:hadoop-aws:3.4.2` | [Spark POM v4.1.1](https://github.com/apache/spark/blob/v4.1.1/pom.xml) | `<hadoop.version>3.4.2</hadoop.version>`; re-checked inside the image against `pyspark/jars/hadoop-client-*` (M3) |
| Scala | 2.13 | Spark POM | `<scala.binary.version>2.13</scala.binary.version>` |

## Containers

| Component | Image (exact tag) | Source | Notes |
|---|---|---|---|
| Kafka broker | `apache/kafka:4.3.1` | [Docker Hub](https://hub.docker.com/r/apache/kafka/tags) | official image, KRaft; 4.3.2 also exists, pinned to 4.3.1 |
| Kafka UI | `kafbat/kafka-ui:v1.5.1` | [Docker Hub](https://hub.docker.com/r/kafbat/kafka-ui/tags) | maintained fork |
| S3 storage | `chrislusf/seaweedfs:4.56` | [Docker Hub](https://hub.docker.com/r/chrislusf/seaweedfs/tags) | never `minio/minio` |
| TimescaleDB | `timescale/timescaledb:2.32.2-pg17` | [Docker Hub](https://hub.docker.com/r/timescale/timescaledb/tags) | PostgreSQL 17 |
| kafka-exporter | `danielqsj/kafka-exporter:v1.12.0` | [Docker Hub](https://hub.docker.com/r/danielqsj/kafka-exporter/tags) | |
| Prometheus | `prom/prometheus:v3.16.0` | [Docker Hub](https://hub.docker.com/r/prom/prometheus/tags) | |
| Grafana | `grafana/grafana:12.4.16` | [Docker Hub](https://hub.docker.com/r/grafana/grafana/tags) | Postgres datasource type `grafana-postgresql-datasource` |
| Python base | `python:3.12.16-slim-trixie` | [Docker Hub](https://hub.docker.com/_/python/tags) | producer + Spark images |
| Java runtime | `eclipse-temurin:17.0.21.1_2-jre-noble` | [Docker Hub](https://hub.docker.com/_/eclipse-temurin/tags) | `COPY --from` into the Spark image |

## Python libraries

Locked in `uv.lock`; this table lists the direct dependencies.

| Library | Version | Used by |
|---|---|---|
| Python | 3.12 | host + all images |
| uv | 0.13.13 | host + CI + images |
| websockets | 17.4 | `scripts/record_ws.py`, producer |
| confluent-kafka | 2.16.2 | producer, scripts (bundles librdkafka with zstd) |
| jsonschema | 4.26.0 | producer validation (Draft 2020-12) |
| prometheus-client | 0.26.0 | producer `/metrics` |
| psycopg[binary] | 3.3.9 | scripts, Spark sinks |
| uv (image) | `ghcr.io/astral-sh/uv:0.13.13` | producer + Spark images |
| pytest / ruff | see `uv.lock` | dev |
