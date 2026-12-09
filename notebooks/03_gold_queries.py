# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Guard - 03 Gold queries
# MAGIC
# MAGIC Demonstrates the business-facing Gold tables. Every statement below is a
# MAGIC hand-written demo of SQL shape the NL-to-SQL assistant is asked to produce.

# COMMAND ----------

from __future__ import annotations

from pyspark.sql import SparkSession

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
catalog.register_layer("gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top run scorers in 2024 (ROW_NUMBER window function)

# COMMAND ----------

_display(
    spark.sql(
        """
        SELECT season_rank, batter, team, runs, balls_faced, strike_rate
        FROM gold_top_scorers
        WHERE season = 2024 AND season_rank <= 5
        ORDER BY season_rank
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Best economy bowlers in 2025 (minimum 60 balls)

# COMMAND ----------

_display(
    spark.sql(
        """
        SELECT economy_rank, bowler, team, balls_bowled, wickets, economy
        FROM gold_bowler_economy
        WHERE season = 2025 AND economy_rank <= 5
        ORDER BY economy_rank
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Running win total for Mumbai Indians (cumulative SUM window)

# COMMAND ----------

_display(
    spark.sql(
        """
        SELECT season, match_id, match_date, opponent, outcome,
               cumulative_wins, cumulative_matches, cumulative_win_pct
        FROM gold_team_wins_running
        WHERE team = 'Mumbai Indians' AND season = 2024
        ORDER BY match_date, match_id
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Season summary

# COMMAND ----------

_display(
    spark.sql(
        """
        SELECT season, matches_played, total_runs, runs_per_match, sixes,
               champion_team, champion_wins
        FROM gold_season_summary
        ORDER BY season
        """
    )
)
