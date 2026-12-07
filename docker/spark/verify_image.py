"""Build-time check that the four Spark-side artifacts belong together (docs/versions.md).

Fails the image build if:
- hadoop-aws differs from the Hadoop client jars bundled with pyspark,
- the Kafka connector differs from the PySpark version,
- the Delta jar differs from the delta-spark pip package,
and smoke-tests Delta, the Kafka source and S3A class loading in a local session.
"""

from __future__ import annotations

import importlib.metadata as md
import re
import sys
import tempfile
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession


def version_of(jars: Path, artifact: str) -> str:
    found = [
        p.name
        for p in jars.glob(f"{artifact}-*.jar")
        if re.fullmatch(re.escape(artifact) + r"-\d[\w.\-]*\.jar", p.name)
    ]
    if len(found) != 1:
        sys.exit(f"FAIL: expected exactly one {artifact} jar, found {found}")
    return found[0][len(artifact) + 1 : -len(".jar")]


def main() -> None:
    jars = Path(pyspark.__file__).parent / "jars"
    spark_v = pyspark.__version__
    hadoop_bundled = version_of(jars, "hadoop-client-api")
    hadoop_aws = version_of(jars, "hadoop-aws")
    kafka = version_of(jars, "spark-sql-kafka-0-10_2.13")
    delta_jar = version_of(jars, "delta-spark_4.1_2.13")
    delta_pip = md.version("delta-spark")
    print(
        f"pyspark={spark_v} hadoop-client-api={hadoop_bundled} hadoop-aws={hadoop_aws} "
        f"spark-sql-kafka={kafka} delta-jar={delta_jar} delta-pip={delta_pip}"
    )
    problems = []
    if hadoop_aws != hadoop_bundled:
        problems.append(f"hadoop-aws {hadoop_aws} != bundled hadoop {hadoop_bundled}")
    if kafka != spark_v:
        problems.append(f"spark-sql-kafka {kafka} != pyspark {spark_v}")
    if delta_jar != delta_pip:
        problems.append(f"delta jar {delta_jar} != delta-spark pip {delta_pip}")
    if problems:
        sys.exit("FAIL: " + "; ".join(problems))

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("verify-image")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        jvm = spark.sparkContext._jvm
        for cls in (
            "org.apache.spark.sql.kafka010.KafkaSourceProvider",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "io.delta.sql.DeltaSparkSessionExtension",
        ):
            jvm.java.lang.Class.forName(cls)
        with tempfile.TemporaryDirectory() as tmp:
            spark.range(3).write.format("delta").save(f"{tmp}/t")
            n = spark.read.format("delta").load(f"{tmp}/t").count()
        if n != 3:
            sys.exit(f"FAIL: delta round trip returned {n} rows")
    finally:
        spark.stop()
    print("OK: versions aligned; Delta, Kafka source and S3A load")


if __name__ == "__main__":
    main()
