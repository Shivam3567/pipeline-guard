# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Guard - 01 run the pipeline
# MAGIC
# MAGIC Thin wrapper around the tested package: Bronze -> Silver -> Gold -> DQ.
# MAGIC
# MAGIC **Before running:** the `pipeline-guard` wheel must be installed on the
# MAGIC cluster and the landing/reference files must exist under the configured
# MAGIC Volume paths (see `conf/config.databricks.yaml`). Typical setup:
# MAGIC
# MAGIC ```python
# MAGIC %pip install /Volumes/workspace/pipeline_guard/wheels/pipeline_guard-1.0.0-py3-none-any.whl
# MAGIC dbutils.library.restartPython()
# MAGIC ```
# MAGIC
# MAGIC Widgets:
# MAGIC * `profile` - config profile, `databricks` by default
# MAGIC * `config` - base config file; defaults to the copy uploaded to the Volume
# MAGIC * `steps` - comma-separated subset of `bronze,silver,gold,dq`
# MAGIC * `run_id` - optional explicit run id (handy when reproducing a failure)

# COMMAND ----------

from __future__ import annotations

from pyspark.sql import SparkSession

from pipeline_guard.catalog import Catalog
from pipeline_guard.config import load_settings
from pipeline_guard.logging_utils import configure_logging
from pipeline_guard.pipeline import run_pipeline


def _widget(name: str, default: str) -> str:
    """Databricks widget, with a local no-op fallback."""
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


# COMMAND ----------

profile = _widget("profile", "databricks")
config_path = _widget("config", "/Volumes/workspace/pipeline_guard/conf/config.yaml").strip() or None
steps = _widget("steps", "bronze,silver,gold,dq")
run_id = _widget("run_id", "").strip() or None

# The wheel ships code, not environment config: point at the Volume copy so
# thresholds can change without rebuilding/reinstalling the wheel.
settings = load_settings(profile=profile, config_path=config_path)
configure_logging(settings=settings)

# Reuse the cluster session so its lifetime stays under Databricks' control.
spark = SparkSession.builder.getOrCreate()
summary = run_pipeline(settings, steps=steps, spark=spark, run_id=run_id)

rows = [
    {
        "step": outcome.step,
        "status": outcome.status,
        "rows_in": outcome.rows_in,
        "rows_out": outcome.rows_out,
        "failed_checks": outcome.failed_checks,
        "duration_seconds": round(outcome.duration, 2),
        "timestamp": outcome.timestamp,
    }
    for outcome in summary.outcomes
]
_display(spark.createDataFrame(rows))

catalog = Catalog(spark, settings)
print(f"run_id : {summary.run_id}")
print(f"status : {summary.status}")
print(f"failed checks: {summary.failed_checks}")
for table in ("pipeline_runs", "pipeline_run_checks"):
    print(f"audit  : {catalog.table_id('audit', table)}")
