# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Guard - 02 data-quality report
# MAGIC
# MAGIC Reads the append-only audit tables, so it can be run at any time and shows
# MAGIC the most recent pipeline run, its per-check results, and a per-family rollup.

# COMMAND ----------

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline_guard.catalog import Catalog
from pipeline_guard.config import load_settings


def _widget(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)  # noqa: F821 - Databricks builtin
        value = dbutils.widgets.get(name)  # noqa: F821 - Databricks builtin
        # Job runs can pass an empty string for a declared widget; treat that as
        # "not provided" so the documented default still applies.
        return value or default
    except NameError:
        return default


def _display(frame) -> None:
    try:
        display(frame)  # noqa: F821 - Databricks builtin
    except NameError:
        frame.show(truncate=False)


def _settings():
    profile = _widget("profile", "databricks")
    config = _widget("config", "/Volumes/workspace/pipeline_guard/conf/config.yaml").strip() or None
    return load_settings(profile=profile, config_path=config)


# COMMAND ----------

settings = _settings()
spark = SparkSession.builder.getOrCreate()
catalog = Catalog(spark, settings)

runs = catalog.read("audit", "pipeline_runs").orderBy(F.col("timestamp").desc())
latest = runs.first()
if latest is None:
    raise SystemExit("no pipeline runs recorded; run notebooks/01_run_pipeline.py first")

print(f"latest run: {latest.run_id} at {latest.timestamp}")

run_rows = runs.filter(F.col("run_id") == latest.run_id).orderBy("step")
_display(run_rows)

# COMMAND ----------

checks = catalog.read("audit", "pipeline_run_checks").filter(
    F.col("run_id") == latest.run_id
)

by_family = (
    checks.groupBy("check_type")
    .agg(
        F.count(F.lit(1)).alias("checks"),
        F.sum(F.when(F.col("status") == "PASS", 1).otherwise(0)).alias("passed"),
        F.sum(F.when(F.col("status") != "PASS", 1).otherwise(0)).alias("failed"),
    )
    .orderBy("check_type")
)
_display(by_family)

# COMMAND ----------

failed = checks.filter(F.col("status") != "PASS").orderBy(
    F.col("critical").desc(), "check_id"
)
_display(failed)

critical_failures = failed.filter(F.col("critical"))
if critical_failures.count():
    print("CRITICAL: the pipeline should have stopped for these checks.")
else:
    print("No critical failures in this run. Warnings above are non-blocking.")
