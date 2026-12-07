"""SparkSession factory for every job and Spark test (ADR-002).

Static settings live in streaming/conf/spark-defaults.conf (picked up through SPARK_CONF_DIR in the
Spark image). Only environment-dependent values are set here: the S3A endpoint, region and keys
(spec §7 S3A rules). pyspark is imported lazily so host-only code can import this module's helpers.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from common.settings import Settings, load_settings

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def s3a_conf(s: Settings) -> dict[str, str]:
    """S3A settings that depend on the environment. Region must be set: otherwise the AWS SDK v2
    tries to discover one and fails against a local endpoint."""
    return {
        "spark.hadoop.fs.s3a.endpoint": s.s3_endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": s.s3_region,
        "spark.hadoop.fs.s3a.access.key": s.s3_access_key,
        "spark.hadoop.fs.s3a.secret.key": s.s3_secret_key,
    }


def build_spark(
    app_name: str, settings: Settings | None = None, extra: dict[str, str] | None = None
) -> SparkSession:
    from pyspark.sql import SparkSession

    s = settings or load_settings()
    builder = SparkSession.builder.appName(app_name)
    for key, value in {**s3a_conf(s), **(extra or {})}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
