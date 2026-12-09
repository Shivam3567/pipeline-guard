"""Schemas and domain constants.

Bronze is deliberately schema-light (it stores whatever the source produced),
while Silver is schema-strict: :data:`SILVER_SCHEMAS` is the contract that
``transform/silver.py`` enforces with ``spark.createDataFrame(..., schema)``.

The expected *source* column lists live here too because the schema-drift
check needs a reference and tests need a single import.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# --------------------------------------------------------------------------- #
# Source contracts (Kaggle IPL layout)
# --------------------------------------------------------------------------- #
MATCHES_SOURCE_COLUMNS: tuple[str, ...] = (
    "id",
    "season",
    "city",
    "date",
    "team1",
    "team2",
    "toss_winner",
    "toss_decision",
    "result",
    "dl_applied",
    "winner",
    "win_by_runs",
    "win_by_wickets",
    "player_of_match",
    "venue",
    "umpire1",
    "umpire2",
    "umpire3",
)

DELIVERIES_SOURCE_COLUMNS: tuple[str, ...] = (
    "match_id",
    "inning",
    "batting_team",
    "bowling_team",
    "over",
    "ball",
    "batter",
    "bowler",
    "non_striker",
    "batsman_runs",
    "extra_runs",
    "total_runs",
    "extras_type",
    "is_wicket",
    "dismissal_kind",
    "player_dismissed",
    "fielder",
)

PLAYERS_SOURCE_COLUMNS: tuple[str, ...] = (
    "player_id",
    "player_name",
    "team",
    "role",
    "country",
    "date_of_birth",
    "updated_at",
)

EXPECTED_SOURCE_COLUMNS: dict[str, tuple[str, ...]] = {
    "matches": MATCHES_SOURCE_COLUMNS,
    "deliveries": DELIVERIES_SOURCE_COLUMNS,
    "players": PLAYERS_SOURCE_COLUMNS,
}

# Metadata columns every Bronze table carries (requirement: ingestion timestamp
# + source file name).
BRONZE_META_COLUMNS: tuple[str, ...] = ("_ingested_at", "_source_file", "_source_format")

# --------------------------------------------------------------------------- #
# Silver contracts
# --------------------------------------------------------------------------- #
SILVER_MATCHES_SCHEMA = StructType(
    [
        StructField("match_id", IntegerType(), False),
        StructField("season", IntegerType(), False),
        StructField("city", StringType(), True),
        StructField("match_date", DateType(), False),
        StructField("team1", StringType(), False),
        StructField("team2", StringType(), False),
        StructField("toss_winner", StringType(), True),
        StructField("toss_decision", StringType(), True),
        StructField("result", StringType(), True),
        StructField("is_dl_applied", BooleanType(), False),
        StructField("winner", StringType(), True),
        StructField("win_by_runs", IntegerType(), False),
        StructField("win_by_wickets", IntegerType(), False),
        StructField("player_of_match", StringType(), True),
        StructField("venue", StringType(), True),
        StructField("umpire1", StringType(), True),
        StructField("umpire2", StringType(), True),
    ]
)

SILVER_DELIVERIES_SCHEMA = StructType(
    [
        StructField("match_id", IntegerType(), False),
        StructField("inning", IntegerType(), False),
        StructField("over_no", IntegerType(), False),  # `over` is a reserved word
        StructField("ball", IntegerType(), False),
        StructField("batting_team", StringType(), False),
        StructField("bowling_team", StringType(), False),
        StructField("batter", StringType(), False),
        StructField("bowler", StringType(), False),
        StructField("non_striker", StringType(), True),
        StructField("batter_runs", IntegerType(), False),
        StructField("extra_runs", IntegerType(), False),
        StructField("total_runs", IntegerType(), False),
        StructField("extras_type", StringType(), True),
        StructField("is_wicket", BooleanType(), False),
        StructField("dismissal_kind", StringType(), True),
        StructField("player_dismissed", StringType(), True),
        StructField("fielder", StringType(), True),
    ]
)

SILVER_PLAYERS_SCHEMA = StructType(
    [
        StructField("player_id", StringType(), False),
        StructField("player_name", StringType(), False),
        StructField("team", StringType(), True),
        StructField("role", StringType(), True),
        StructField("country", StringType(), True),
        StructField("date_of_birth", DateType(), True),
        StructField("updated_at", TimestampType(), False),
    ]
)

SILVER_SCHEMAS: dict[str, StructType] = {
    "matches": SILVER_MATCHES_SCHEMA,
    "deliveries": SILVER_DELIVERIES_SCHEMA,
    "players": SILVER_PLAYERS_SCHEMA,
}

# --------------------------------------------------------------------------- #
# Domain rules used by validation checks
# --------------------------------------------------------------------------- #
VALID_SEASON_RANGE = (2008, 2035)
VALID_BATTER_RUNS = (0, 6)
VALID_TOTAL_RUNS = (0, 36)
VALID_OVER_RANGE = (1, 20)
VALID_BALL_RANGE = (1, 12)  # >6 is legal: wides / no-balls are re-bowled
VALID_INNINGS = (1, 2)
VALID_TOSS_DECISIONS = ("bat", "field")
VALID_PLAYER_ROLES = ("batter", "bowler", "all-rounder", "wicketkeeper")
VALID_EXTRAS_TYPES = ("wides", "noballs", "byes", "legbyes", "penalty")
VALID_RESULTS = ("normal", "tie", "no result")
VALID_DISMISSAL_KINDS = (
    "caught",
    "bowled",
    "lbw",
    "run out",
    "stumped",
    "caught and bowled",
    "hit wicket",
    "retired hurt",
    "obstructing the field",
)
VALID_WIN_BY_WICKETS = (0, 10)

# Completeness is only asserted on columns where a NULL is a defect. Sparse
# fields (extras_type, dismissal_kind, player_dismissed, fielder, winner, city,
# ...) are legitimately NULL for most rows and would drown a naive null check.
COMPLETENESS_COLUMNS: dict[str, tuple[str, ...]] = {
    "matches": (
        "match_id",
        "season",
        "match_date",
        "team1",
        "team2",
        "toss_winner",
        "toss_decision",
        "result",
        "is_dl_applied",
        "win_by_runs",
        "win_by_wickets",
    ),
    "deliveries": (
        "match_id",
        "inning",
        "over_no",
        "ball",
        "batting_team",
        "bowling_team",
        "batter",
        "bowler",
        "batter_runs",
        "extra_runs",
        "total_runs",
        "is_wicket",
    ),
    "players": (
        "player_id",
        "player_name",
        "team",
        "role",
        "country",
        "date_of_birth",
        "updated_at",
    ),
}

# Natural keys used by uniqueness checks and the dedup demonstration.
NATURAL_KEYS: dict[str, tuple[str, ...]] = {
    "matches": ("match_id",),
    "deliveries": ("match_id", "inning", "over_no", "ball"),
    "players": ("player_id",),
}

# Bronze keeps the source spellings; only the *key* renames are needed because
# Bronze->Silver reconciliation compares distinct natural keys, not rows.
BRONZE_TO_SILVER_KEYS: dict[str, dict[str, str]] = {
    "matches": {"match_id": "id"},
    "deliveries": {"over_no": "over"},
    "players": {},
}

# --------------------------------------------------------------------------- #
# Pipeline audit contracts
# --------------------------------------------------------------------------- #
PIPELINE_RUNS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("step", StringType(), False),
        StructField("status", StringType(), False),
        StructField("rows_in", LongType(), False),
        StructField("rows_out", LongType(), False),
        StructField("failed_checks", IntegerType(), False),
        StructField("duration", DoubleType(), False),
        StructField("timestamp", TimestampType(), False),
    ]
)

PIPELINE_RUN_CHECKS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("step", StringType(), False),
        StructField("check_id", StringType(), False),
        StructField("check_type", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("status", StringType(), False),
        StructField("critical", BooleanType(), False),
        StructField("observed", DoubleType(), True),
        StructField("threshold", DoubleType(), True),
        StructField("detail", StringType(), True),
        StructField("duration_ms", LongType(), False),
        StructField("timestamp", TimestampType(), False),
    ]
)
