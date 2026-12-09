# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Guard - 04 ask the assistant
# MAGIC
# MAGIC NL -> SQL over the Gold allowlist. The SQL is validated before execution;
# MAGIC this notebook is the interactive counterpart of `scripts/ask.py`.
# MAGIC
# MAGIC Set `LLM_PROVIDER` (and the matching key as a secret) in the cluster
# MAGIC environment, or use `provider=offline` for a credential-free demo.

# COMMAND ----------

from __future__ import annotations

from dataclasses import replace

from pyspark.sql import SparkSession

from pipeline_guard.ai import AssistantError, ProviderError, ask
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
provider = _widget("provider", settings.ai.provider)
settings = replace(settings, ai=replace(settings.ai, provider=provider))
question = _widget("question", "Who scored the most runs in the 2024 season?")

spark = SparkSession.builder.getOrCreate()
Catalog(spark, settings).register_layer("gold")

try:
    answer = ask(question, settings, spark)
except (AssistantError, ProviderError) as exc:
    raise SystemExit(f"assistant refused: {exc}") from exc

print(f"question : {answer.question}")
print(f"provider : {answer.provider}")
print(f"tables   : {', '.join(answer.tables)}")
print(f"rows     : {answer.row_count} (truncated={answer.truncated})")
print(f"latency  : {answer.latency_seconds:.2f}s")
print(f"\nSQL:\n{answer.sql}\n")

if answer.rows:
    _display(spark.createDataFrame(answer.rows))
else:
    print("(no rows)")
