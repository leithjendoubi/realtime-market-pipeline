"""Build-time only: resolve Maven packages once and copy them into pyspark/jars.

Run inside the Spark image build. Spark's own Ivy resolution downloads the packages (with their
transitive dependencies) into a scratch Ivy dir; every jar whose artifact is not already bundled
with pyspark is copied into pyspark/jars. Jobs then need no `spark.jars.packages` and never
download anything at runtime. A transitive jar that pyspark already ships in *another* version is
not copied (pyspark's own version wins) and is reported.

    python resolve_jars.py group:artifact:version [...]
"""

from __future__ import annotations

import re
import shutil
import sys
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

IVY = Path("/tmp/ivy")
JAR = re.compile(r"^(?P<artifact>.+?)-(?P<version>\d[\w.\-]*)\.jar$")


def artifact_version(name: str) -> tuple[str, str]:
    m = JAR.match(name)
    if not m:
        raise ValueError(f"cannot parse jar name {name}")
    return m.group("artifact"), m.group("version")


def main(packages: list[str]) -> None:
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("resolve-jars")
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.jars.ivy", str(IVY))
        .getOrCreate()
    )
    spark.stop()

    jars_dir = Path(pyspark.__file__).parent / "jars"
    bundled = dict(artifact_version(p.name) for p in jars_dir.glob("*.jar"))
    copied, skipped = [], []
    for src in sorted((IVY / "jars").glob("*.jar")):
        # Ivy names jars "<group>_<artifact>-<version>.jar"; group ids contain no underscore.
        artifact, version = artifact_version(src.name.split("_", 1)[1])
        if artifact in bundled:
            skipped.append(f"{artifact}-{version} (pyspark ships {bundled[artifact]})")
            continue
        shutil.copy2(src, jars_dir / f"{artifact}-{version}.jar")
        copied.append(f"{artifact}-{version}")
    print("copied into pyspark/jars:", *copied, sep="\n  ")
    print("already bundled, not copied:", *skipped, sep="\n  ")


if __name__ == "__main__":
    main(sys.argv[1:])
