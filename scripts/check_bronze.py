"""Bronze integrity check (M3 gate, drill evidence). Runs in the Spark image:

    docker compose --profile app run --rm spark-tools python -m scripts.check_bronze

Reads the bronze Delta table and reports, per Kafka partition, row count and min/max offset, plus
duplicate (topic, partition, offset) pairs and gaps (offsets missing between min and max).
Kafka offsets of a topic written by an idempotent, non-transactional producer are contiguous, so
any gap means data was lost between Kafka and bronze. Exits 1 on duplicates or gaps.
The last line is `CHECK_BRONZE {json}` for scripts that parse it.
"""

from __future__ import annotations

import json
import sys

from common.settings import load_settings
from streaming.lib.spark import build_spark


def main() -> None:
    s = load_settings()
    spark = build_spark("check_bronze", s, {"spark.ui.enabled": "false"})
    from pyspark.sql import functions as F

    df = spark.read.format("delta").load(s.bronze_path)
    per_partition = (
        df.groupBy("kafka_topic", "kafka_partition")
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct("kafka_offset").alias("distinct_offsets"),
            F.min("kafka_offset").alias("min_offset"),
            F.max("kafka_offset").alias("max_offset"),
            F.sum(F.when(~F.col("parse_ok"), 1).otherwise(0)).alias("unparsed"),
        )
        .orderBy("kafka_topic", "kafka_partition")
        .collect()
    )
    duplicates = (
        df.groupBy("kafka_topic", "kafka_partition", "kafka_offset")
        .count()
        .where("count > 1")
        .count()
    )
    version = spark.sql(f"describe history delta.`{s.bronze_path}` limit 1").collect()[0]

    rows = []
    gaps = 0
    print(
        f"{'topic':<20}{'part':>5}{'rows':>10}{'min_off':>10}{'max_off':>10}{'gaps':>6}"
        f"{'unparsed':>10}"
    )
    for r in per_partition:
        gap = (r["max_offset"] - r["min_offset"] + 1) - r["distinct_offsets"]
        gaps += gap
        rows.append(
            {
                "partition": r["kafka_partition"],
                "rows": r["rows"],
                "min_offset": r["min_offset"],
                "max_offset": r["max_offset"],
                "gaps": gap,
                "unparsed": r["unparsed"],
            }
        )
        print(
            f"{r['kafka_topic']:<20}{r['kafka_partition']:>5}{r['rows']:>10}"
            f"{r['min_offset']:>10}{r['max_offset']:>10}{gap:>6}{r['unparsed']:>10}"
        )
    total = sum(r["rows"] for r in rows)
    summary = {
        "rows": total,
        "duplicates": duplicates,
        "gaps": gaps,
        "delta_version": version["version"],
        "partitions": rows,
    }
    print(
        f"total rows={total} duplicate_offsets={duplicates} gaps={gaps} "
        f"delta_version={version['version']}"
    )
    print("CHECK_BRONZE " + json.dumps(summary))
    spark.stop()
    sys.exit(1 if duplicates or gaps or total == 0 else 0)


if __name__ == "__main__":
    main()
