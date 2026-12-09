# Databricks notebook source
# ruff: noqa: E402 - imports must follow the %pip and restartPython cells
# MAGIC %md
# MAGIC # Pipeline Guard - 00 install the wheel
# MAGIC
# MAGIC Run this once per cluster, before notebooks 01-04.
# MAGIC
# MAGIC The wheel deliberately does **not** depend on PySpark or Delta Lake: those
# MAGIC come from the Databricks runtime. Installing it therefore pulls only
# MAGIC `PyYAML`, `python-dotenv` and `sqlglot`, and never replaces the runtime's
# MAGIC Spark/Delta with the local pins.
# MAGIC
# MAGIC On **serverless** compute there is no persistent per-cluster install — add
# MAGIC the wheel to the job's environment `dependencies` instead (see README).
# MAGIC
# MAGIC Edit the wheel path if your catalog or Volume layout differs.

# COMMAND ----------

# MAGIC %pip install -q /Volumes/workspace/pipeline_guard/wheels/pipeline_guard-1.0.0-py3-none-any.whl

# COMMAND ----------

# MAGIC %md
# MAGIC Restart Python so the new package is importable. The cluster stays up; only
# MAGIC this Python process restarts.

# COMMAND ----------

dbutils.library.restartPython()  # noqa: F821 - Databricks builtin

# COMMAND ----------

from importlib.metadata import version

import pipeline_guard

print("pipeline_guard", version("pipeline-guard"))
for package in ("PyYAML", "python-dotenv", "sqlglot"):
    print(package, version(package))
print("installed from", pipeline_guard.__file__)
