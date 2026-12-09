"""Convert ``deliveries.csv`` to ``deliveries.parquet``.

The brief requires all three source formats. Deliveries are ~2.5x larger than
matches, so they are stored as Parquet (columnar, typed, compressed) and Bronze
ingests them as-is - demonstrating Parquet as a first-class source rather than
converting something the pipeline already wrote.

Usage::

    python scripts/csv_to_parquet.py
    python scripts/csv_to_parquet.py --input data/landing/deliveries.csv --output data/landing/deliveries.parquet
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pipeline_guard.config import load_settings
from pipeline_guard.logging_utils import configure_logging, get_logger
from pipeline_guard.spark import build_spark, stop_spark

logger = get_logger("csv_to_parquet")


def main(argv: list[str] | None = None) -> int:
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=str(settings.paths.landing / "deliveries.csv"))
    parser.add_argument("--output", default=str(settings.paths.landing / "deliveries.parquet"))
    parser.add_argument("--profile", default=None, help="config profile (local|databricks)")
    args = parser.parse_args(argv)

    if args.profile:
        settings = load_settings(profile=args.profile)
    configure_logging(settings=settings, log_file=settings.paths.logs / "generate.log")

    source = Path(args.input)
    target = Path(args.output)
    if not source.is_file():
        raise SystemExit(f"input not found: {source} (run scripts/generate_sample_data.py first)")

    spark = build_spark(settings, app_suffix="csv-to-parquet")
    try:
        # inferSchema is safe here: it is a one-off landing conversion, and the
        # resulting Parquet schema becomes Bronze's source of truth.
        frame = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .option("mode", "PERMISSIVE")
            .csv(str(source))
        )
        rows = frame.count()
        if rows == 0:
            raise SystemExit(f"no rows parsed from {source}")

        target.parent.mkdir(parents=True, exist_ok=True)
        frame.write.mode("overwrite").parquet(str(target))

        written = spark.read.parquet(str(target))
        logger.info("converted %s -> %s rows=%d", source, target, written.count())
        written.printSchema()
        print(f"\nParquet written: {target} ({written.count():,} rows)")
        print(f"Columns: {', '.join(written.columns)}")
    finally:
        stop_spark()
    return 0


if __name__ == "__main__":
    sys.exit(main())
