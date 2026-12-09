"""Download the exact Delta runtime JARs used by this project.

Why not ``spark.jars.packages``?
--------------------------------
Letting Spark resolve Maven coordinates at *submit* time works, but it adds
~40 s to every cold start and, on some Windows hosts, races Spark's block
manager registration (a noisy, self-healing ``BlockManagerId`` NPE). Pinning
the nine JARs Delta actually needs gives us:

* deterministic, offline startup once the files exist
* no Ivy resolution on every boot
* no transitive Hadoop/Parquet JARs shadowing Spark's own versions

Usage::

    python scripts/fetch_delta_jars.py            # downloads if missing
    python scripts/fetch_delta_jars.py --force    # re-download
"""

from __future__ import annotations

import argparse
import sys
import urllib.request
from pathlib import Path

import pyspark
from delta import __version__ as delta_version

MAVEN_CENTRAL = "https://repo1.maven.org/maven2"
SCALA_BINARY = "2.13"


def spark_minor() -> str:
    """``4.2.0`` -> ``4.2``; Delta publishes one artifact per Spark minor."""
    parts = pyspark.__version__.split(".")
    return f"{parts[0]}.{parts[1]}"


def artifacts() -> list[tuple[str, str]]:
    """(repo path, file name) pairs for the Delta runtime closure."""
    minor = spark_minor()
    delta_coordinates = [
        (f"io/delta/delta-spark_{minor}_{SCALA_BINARY}", f"delta-spark_{minor}_{SCALA_BINARY}"),
        ("io/delta/delta-storage", "delta-storage"),
        ("io/delta/delta-kernel-api", "delta-kernel-api"),
        ("io/delta/delta-kernel-defaults", "delta-kernel-defaults"),
        ("io/delta/delta-kernel-unitycatalog", "delta-kernel-unitycatalog"),
    ]
    unity_coordinates = [
        ("io/unitycatalog/unitycatalog-client", "unitycatalog-client"),
        ("io/unitycatalog/unitycatalog-hadoop", "unitycatalog-hadoop"),
    ]
    roaring = [
        ("org/roaringbitmap/RoaringBitmap", "RoaringBitmap"),
        ("org/roaringbitmap/shims", "shims"),
    ]

    result: list[tuple[str, str]] = []
    for group, artifact in delta_coordinates:
        version = delta_version
        result.append((f"{group}/{version}/{artifact}-{version}.jar", f"{artifact}-{version}.jar"))
    for group, artifact in unity_coordinates:
        version = "0.6.0"
        result.append((f"{group}/{version}/{artifact}-{version}.jar", f"{artifact}-{version}.jar"))
    for group, artifact in roaring:
        version = "0.9.25"
        result.append((f"{group}/{version}/{artifact}-{version}.jar", f"{artifact}-{version}.jar"))
    return result


def download(relative_path: str, destination: Path, force: bool) -> None:
    if destination.is_file() and not force and destination.stat().st_size > 1_000:
        print(f"  ok   {destination.name}")
        return
    url = f"{MAVEN_CENTRAL}/{relative_path}"
    print(f"  get  {destination.name}")
    request = urllib.request.Request(url, headers={"User-Agent": "pipeline-guard/1.0"})
    with urllib.request.urlopen(request, timeout=120) as response:  # noqa: S310 - fixed https host
        payload = response.read()
    # A real JAR starts with the ZIP magic bytes "PK"; an HTML error page does not.
    if len(payload) < 1_000 or payload[:2] != b"PK":
        raise RuntimeError(f"refusing to write invalid artifact: {url}")
    destination.write_bytes(payload)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", default="jars/delta", help="target directory (default: jars/delta)")
    parser.add_argument("--force", action="store_true", help="re-download existing files")
    args = parser.parse_args()

    destination = Path(args.dir)
    destination.mkdir(parents=True, exist_ok=True)
    print(f"Delta {delta_version} / Spark {spark_minor()} -> {destination.resolve()}")
    for relative_path, file_name in artifacts():
        download(relative_path, destination / file_name, args.force)
    jars = sorted(destination.glob("*.jar"))
    print(f"done: {len(jars)} JARs, {sum(p.stat().st_size for p in jars) / 1e6:.1f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
