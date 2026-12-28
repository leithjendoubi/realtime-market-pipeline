# Spark image (ADR-002): Python 3.12 + Java 17 + PySpark/Delta + Kafka connector + hadoop-aws.
# Runs both streaming jobs, the replay job and every Spark/integration test. Never run Spark on the
# Windows host. Versions: docs/versions.md (all four Spark-side artifacts pinned together).
FROM eclipse-temurin:17.0.21.1_2-jre-noble AS jre

FROM python:3.12.16-slim-trixie

ARG SPARK_PACKAGES="io.delta:delta-spark_4.1_2.13:4.3.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.4.2"

COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/venv/bin:/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    SPARK_CONF_DIR=/app/streaming/conf \
    TZ=UTC

WORKDIR /app

# Locked deps: default groups (dev: pytest/ruff for `make test`) + the spark group.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --group spark --no-install-project

# Maven packages resolved at build time, copied into pyspark/jars, then verified.
COPY docker/spark/resolve_jars.py docker/spark/verify_image.py /opt/build/
RUN python /opt/build/resolve_jars.py $(echo "$SPARK_PACKAGES" | tr ',' ' ') \
    && rm -rf /tmp/ivy /root/.ivy2* \
    && python /opt/build/verify_image.py

# Code is bind-mounted at /app by Compose; the copy makes the image usable on its own too.
COPY common ./common
COPY streaming ./streaming
COPY scripts ./scripts
COPY producer ./producer
COPY treasury ./treasury

CMD ["python", "-c", "print('specify a job, e.g. python -m streaming.jobs.bronze_ingest')"]
