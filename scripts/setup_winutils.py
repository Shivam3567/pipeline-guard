"""Install ``winutils.exe`` + ``hadoop.dll`` for Spark on Windows.

Spark 4.x ships Hadoop 3.4, whose ``Shell`` class refuses to initialise on
Windows unless ``HADOOP_HOME`` points at a directory containing
``bin/winutils.exe``. Those files are Hadoop binaries, not Python packages, so
they cannot be installed with pip.

Usage (Windows only)::

    python scripts/setup_winutils.py

Files are written to ``%LOCALAPPDATA%\\pipeline-guard\\hadoop\\bin`` and are
auto-detected by ``pipeline_guard.spark.build_spark``. On Linux/macOS this
script is a no-op, which is why CI never needs it.
"""

from __future__ import annotations

import os
import sys
import urllib.request
from pathlib import Path

HADOOP_VERSION = "3.3.6"  # latest tag published by cdarlint/winutils
BASE_URL = f"https://github.com/cdarlint/winutils/raw/master/hadoop-{HADOOP_VERSION}/bin"
FILES = ("winutils.exe", "hadoop.dll")


def target_dir() -> Path:
    local_appdata = os.environ.get("LOCALAPPDATA")
    if not local_appdata:
        raise RuntimeError("LOCALAPPDATA is not set; pass PG_HADOOP_HOME to a manual install instead")
    return Path(local_appdata) / "pipeline-guard" / "hadoop" / "bin"


def download(url: str, destination: Path) -> None:
    print(f"downloading {url}")
    with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310 - fixed https URL
        destination.write_bytes(response.read())
    print(f"  -> {destination} ({destination.stat().st_size:,} bytes)")


def main() -> int:
    if os.name != "nt":
        print("not Windows: nothing to do (Spark uses the native Hadoop libraries)")
        return 0

    destination = target_dir()
    destination.mkdir(parents=True, exist_ok=True)
    missing = [name for name in FILES if not (destination / name).is_file()]
    if not missing:
        print(f"winutils already installed in {destination}")
        return 0

    for name in missing:
        download(f"{BASE_URL}/{name}", destination / name)

    print("\nInstalled. HADOOP_HOME is detected automatically by pipeline_guard.spark.")
    print(f"Optional manual export: setx HADOOP_HOME \"{destination.parent}\"")
    return 0


if __name__ == "__main__":
    sys.exit(main())
