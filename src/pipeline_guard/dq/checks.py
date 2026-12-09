"""The ten data-quality check families.

Every check is a pure function of a :class:`CheckContext` returning a
:class:`~pipeline_guard.dq.results.CheckOutcome`. It never writes a table and
never decides whether to abort the pipeline: criticality is configuration, and
the runner applies it uniformly.

Conventions
-----------
* ``observed`` is the number/percentage of violations, or the worst value for a
  threshold check; ``threshold`` is what config allowed.
* NULL means "not present" for required text columns (a blank string counts as
  missing), but sparse optional fields are excluded from completeness by
  :data:`pipeline_guard.schemas.COMPLETENESS_COLUMNS`.
* Reconciliation is deliberately *not* a row-by-row diff. Source->Bronze
  compares the latest ingestion batch to the current source, and
  Bronze->Silver compares distinct natural keys, so duplicate rows in Bronze
  do not create false alarms while genuine row loss still does.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from ..catalog import Catalog
from ..config import Settings
from ..ingest.bronze import read_source
from ..schemas import (
    BRONZE_META_COLUMNS,
    BRONZE_TO_SILVER_KEYS,
    COMPLETENESS_COLUMNS,
    EXPECTED_SOURCE_COLUMNS,
    NATURAL_KEYS,
    SILVER_SCHEMAS,
    VALID_BALL_RANGE,
    VALID_BATTER_RUNS,
    VALID_DISMISSAL_KINDS,
    VALID_EXTRAS_TYPES,
    VALID_INNINGS,
    VALID_OVER_RANGE,
    VALID_PLAYER_ROLES,
    VALID_RESULTS,
    VALID_SEASON_RANGE,
    VALID_TOSS_DECISIONS,
    VALID_TOTAL_RUNS,
    VALID_WIN_BY_WICKETS,
)
from .results import CheckOutcome


@dataclass(frozen=True)
class CheckContext:
    """Everything a check may read: Spark, the catalog, config and a clock."""

    spark: SparkSession
    catalog: Catalog
    settings: Settings
    now: datetime

    def silver(self, table: str) -> DataFrame:
        return self.catalog.read("silver", table)

    def bronze(self, table: str) -> DataFrame:
        return self.catalog.read("bronze", table)


CheckFn = Callable[[CheckContext], CheckOutcome]


@dataclass(frozen=True)
class Check:
    """A named, configured check ready to be executed by the runner."""

    check_id: str
    check_type: str
    table: str
    description: str
    fn: CheckFn


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def _pct(numerator: int, denominator: int) -> float:
    return round(numerator * 100.0 / denominator, 2) if denominator else 0.0


def _missing_condition(column: str, data_type: object) -> Column:
    """NULL, or blank for strings - a blank name is not a usable value."""
    missing = F.col(column).isNull()
    if isinstance(data_type, StringType):
        missing = missing | (F.length(F.trim(F.col(column))) == 0)
    return missing


def _invalid_counts(
    frame: DataFrame, conditions: tuple[tuple[str, Column], ...]
) -> tuple[int, str]:
    """Count violations per condition; a NULL condition counts as a violation."""
    aggregations = [
        F.sum(F.when(condition, 0).otherwise(1)).alias(name)
        for name, condition in conditions
    ]
    row = frame.agg(*aggregations).first()
    total = 0
    parts: list[str] = []
    for name, _ in conditions:
        count = int(row[name] or 0)
        total += count
        if count:
            parts.append(f"{name}={count}")
    return total, "; ".join(parts)


def _range_outcome(
    ctx: CheckContext,
    table: str,
    conditions: tuple[tuple[str, Column], ...],
    label: str,
) -> CheckOutcome:
    violations, detail = _invalid_counts(ctx.silver(table), conditions)
    return CheckOutcome(
        passed=violations == 0,
        observed=float(violations),
        threshold=0.0,
        detail=f"{label}: {detail or 'all rows in range'}",
    )


def _accepted_values(
    ctx: CheckContext,
    table: str,
    column: str,
    allowed: tuple[str, ...],
    *,
    allow_null: bool,
) -> CheckOutcome:
    valid = F.col(column).isin(*allowed)
    if allow_null:
        valid = F.col(column).isNull() | valid
    violations, _ = _invalid_counts(ctx.silver(table), [(column, valid)])
    suffix = "NULL allowed" if allow_null else "NULL not allowed"
    return CheckOutcome(
        passed=violations == 0,
        observed=float(violations),
        threshold=0.0,
        detail=(
            f"{table}.{column}: {violations} value(s) outside "
            f"{list(allowed)} ({suffix})"
        ),
    )


# --------------------------------------------------------------------------- #
# 1. Completeness
# --------------------------------------------------------------------------- #
def _completeness(ctx: CheckContext, table: str) -> CheckOutcome:
    frame = ctx.silver(table)
    types = {field.name: field.dataType for field in SILVER_SCHEMAS[table].fields}
    columns = COMPLETENESS_COLUMNS[table]

    aggregations: list[Column] = [F.count(F.lit(1)).alias("_rows")]
    for column in columns:
        aggregations.append(
            F.sum(
                F.when(_missing_condition(column, types[column]), 1).otherwise(0)
            ).alias(column)
        )

    row = frame.agg(*aggregations).first()
    rows = int(row["_rows"])
    threshold = ctx.settings.dq.null_pct_max(table)
    if rows == 0:
        return CheckOutcome(False, 0.0, threshold, f"silver.{table} has no rows")

    worst = 0.0
    offenders: list[str] = []
    for column in columns:
        missing = int(row[column] or 0)
        pct = _pct(missing, rows)
        worst = max(worst, pct)
        if missing:
            offenders.append(f"{column}={missing}/{rows} ({pct}%)")

    return CheckOutcome(
        passed=worst <= threshold,
        observed=worst,
        threshold=threshold,
        detail=(
            "; ".join(offenders)
            if offenders
            else "no NULL/blank values in required columns"
        ),
    )


# --------------------------------------------------------------------------- #
# 2. Uniqueness
# --------------------------------------------------------------------------- #
def _uniqueness(ctx: CheckContext, table: str) -> CheckOutcome:
    frame = ctx.silver(table)
    keys = NATURAL_KEYS[table]
    row = frame.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct(*keys).alias("distinct_keys"),
    ).first()
    rows = int(row["rows"])
    distinct = int(row["distinct_keys"])
    duplicates = rows - distinct
    return CheckOutcome(
        passed=duplicates == 0,
        observed=float(duplicates),
        threshold=0.0,
        detail=(
            f"{rows} rows, {distinct} distinct ({', '.join(keys)}), "
            f"{duplicates} duplicate row(s)"
        ),
    )


# --------------------------------------------------------------------------- #
# 3. Validity - ranges
# --------------------------------------------------------------------------- #
def _check_validity_runs_range(ctx: CheckContext) -> CheckOutcome:
    batter_low, batter_high = VALID_BATTER_RUNS
    total_low, total_high = VALID_TOTAL_RUNS
    conditions = (
        ("batter_runs", F.col("batter_runs").between(batter_low, batter_high)),
        ("extra_runs", F.col("extra_runs") >= 0),
        ("total_runs", F.col("total_runs").between(total_low, total_high)),
        (
            "total_runs_identity",
            F.col("total_runs") == F.col("batter_runs") + F.col("extra_runs"),
        ),
    )
    return _range_outcome(ctx, "deliveries", conditions, "delivery runs")


def _check_validity_over_ball_range(ctx: CheckContext) -> CheckOutcome:
    conditions = (
        ("over_no", F.col("over_no").between(*VALID_OVER_RANGE)),
        ("ball", F.col("ball").between(*VALID_BALL_RANGE)),
        ("inning", F.col("inning").between(*VALID_INNINGS)),
    )
    return _range_outcome(ctx, "deliveries", conditions, "over/ball/innings")


def _check_validity_season_range(ctx: CheckContext) -> CheckOutcome:
    conditions = (("season", F.col("season").between(*VALID_SEASON_RANGE)),)
    return _range_outcome(ctx, "matches", conditions, "season")


def _check_validity_margin_range(ctx: CheckContext) -> CheckOutcome:
    wickets_low, wickets_high = VALID_WIN_BY_WICKETS
    conditions = (
        ("win_by_runs", F.col("win_by_runs") >= 0),
        ("win_by_wickets", F.col("win_by_wickets").between(wickets_low, wickets_high)),
        (
            "single_margin",
            (F.col("win_by_runs") == 0) | (F.col("win_by_wickets") == 0),
        ),
    )
    return _range_outcome(ctx, "matches", conditions, "winning margin")


# --------------------------------------------------------------------------- #
# 4. Validity - accepted values
# --------------------------------------------------------------------------- #
def _check_validity_toss_decision(ctx: CheckContext) -> CheckOutcome:
    return _accepted_values(
        ctx, "matches", "toss_decision", VALID_TOSS_DECISIONS, allow_null=False
    )


def _check_validity_result_values(ctx: CheckContext) -> CheckOutcome:
    return _accepted_values(ctx, "matches", "result", VALID_RESULTS, allow_null=False)


def _check_validity_player_roles(ctx: CheckContext) -> CheckOutcome:
    return _accepted_values(
        ctx, "players", "role", VALID_PLAYER_ROLES, allow_null=False
    )


def _check_validity_extras_types(ctx: CheckContext) -> CheckOutcome:
    return _accepted_values(
        ctx, "deliveries", "extras_type", VALID_EXTRAS_TYPES, allow_null=True
    )


def _check_validity_dismissal_kinds(ctx: CheckContext) -> CheckOutcome:
    return _accepted_values(
        ctx, "deliveries", "dismissal_kind", VALID_DISMISSAL_KINDS, allow_null=True
    )


# --------------------------------------------------------------------------- #
# 5. Consistency - foreign keys
# --------------------------------------------------------------------------- #
def _check_deliveries_match_fk(ctx: CheckContext) -> CheckOutcome:
    deliveries = ctx.silver("deliveries").select("match_id")
    matches = ctx.silver("matches").select("match_id")
    orphans = deliveries.join(matches, on="match_id", how="left_anti").count()
    return CheckOutcome(
        passed=orphans == 0,
        observed=float(orphans),
        threshold=0.0,
        detail=f"{orphans} delivery row(s) reference a missing match_id",
    )


# --------------------------------------------------------------------------- #
# 6. Consistency - team pairing
# --------------------------------------------------------------------------- #
def _check_team_pairing(ctx: CheckContext) -> CheckOutcome:
    matches = ctx.silver("matches")
    same_team = matches.filter(F.col("team1") == F.col("team2")).count()
    bad_winner = matches.filter(
        F.col("winner").isNotNull()
        & (F.col("winner") != F.col("team1"))
        & (F.col("winner") != F.col("team2"))
    ).count()

    deliveries = ctx.silver("deliveries").select(
        "match_id", "batting_team", "bowling_team"
    )
    fixtures = matches.select(
        "match_id", F.col("team1").alias("home"), F.col("team2").alias("away")
    )
    paired = deliveries.join(fixtures, on="match_id", how="inner")
    correct_order = (
        (F.col("batting_team") == F.col("home"))
        & (F.col("bowling_team") == F.col("away"))
    ) | (
        (F.col("batting_team") == F.col("away"))
        & (F.col("bowling_team") == F.col("home"))
    )
    bad_deliveries = paired.filter(
        (F.col("batting_team") == F.col("bowling_team")) | ~correct_order
    ).count()

    violations = same_team + bad_winner + bad_deliveries
    return CheckOutcome(
        passed=violations == 0,
        observed=float(violations),
        threshold=0.0,
        detail=(
            f"same_team={same_team}, winner_not_participant={bad_winner}, "
            f"delivery_pairing={bad_deliveries}"
        ),
    )


# --------------------------------------------------------------------------- #
# 7. Timeliness / freshness
# --------------------------------------------------------------------------- #
def _check_players_freshness(ctx: CheckContext) -> CheckOutcome:
    frame = ctx.silver("players")
    max_hours = ctx.settings.dq.freshness_max_hours
    cutoff = ctx.now - timedelta(hours=max_hours)
    row = frame.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col("updated_at") < F.lit(cutoff), 1).otherwise(0)).alias(
            "stale"
        ),
    ).first()
    rows = int(row["rows"])
    threshold = ctx.settings.dq.freshness_max_stale_pct
    if rows == 0:
        return CheckOutcome(False, 0.0, threshold, "silver.players has no rows")

    stale = int(row["stale"] or 0)
    pct = _pct(stale, rows)
    return CheckOutcome(
        passed=pct <= threshold,
        observed=pct,
        threshold=threshold,
        detail=f"{stale}/{rows} player records older than {max_hours:g}h ({pct}%)",
    )


# --------------------------------------------------------------------------- #
# 8. Schema drift
# --------------------------------------------------------------------------- #
def _check_schema_drift(ctx: CheckContext) -> CheckOutcome:
    issues: list[str] = []

    for table in ctx.settings.tables_for("bronze"):
        expected = EXPECTED_SOURCE_COLUMNS.get(table)
        if not expected:
            continue
        actual = ctx.catalog.read("bronze", table).columns
        expected_all = set(expected) | set(BRONZE_META_COLUMNS)
        missing = sorted(expected_all - set(actual))
        extra = sorted(set(actual) - expected_all)
        if missing or extra:
            issues.append(f"bronze.{table}(missing={missing}, extra={extra})")

    for table in ctx.settings.tables_for("silver"):
        expected_schema = SILVER_SCHEMAS[table]
        actual_schema = ctx.catalog.read("silver", table).schema
        actual_map = {
            field.name: field.dataType.simpleString()
            for field in actual_schema.fields
        }
        expected_map = {
            field.name: field.dataType.simpleString()
            for field in expected_schema.fields
        }
        missing = sorted(set(expected_map) - set(actual_map))
        extra = sorted(set(actual_map) - set(expected_map))
        mismatched = sorted(
            f"{name}({actual_map[name]}!={expected_map[name]})"
            for name in set(expected_map) & set(actual_map)
            if actual_map[name] != expected_map[name]
        )
        if missing or extra or mismatched:
            issues.append(
                f"silver.{table}(missing={missing}, extra={extra}, "
                f"type_mismatch={mismatched})"
            )

    return CheckOutcome(
        passed=not issues,
        observed=float(len(issues)),
        threshold=0.0,
        detail="no schema drift" if not issues else "; ".join(issues),
    )


# --------------------------------------------------------------------------- #
# 9. Reconciliation - source -> Bronze
# --------------------------------------------------------------------------- #
def _latest_batch_size(
    catalog: Catalog, table: str
) -> tuple[int, object | None]:
    frame = catalog.read("bronze", table)
    latest = frame.agg(F.max("_ingested_at").alias("ts")).first()["ts"]
    if latest is None:
        return 0, None
    rows = frame.filter(F.col("_ingested_at") == F.lit(latest)).count()
    return rows, latest


def _source_to_bronze(ctx: CheckContext, table: str) -> CheckOutcome:
    source = ctx.settings.source(table)
    source_rows = read_source(ctx.spark, source).count()
    bronze_rows, latest = _latest_batch_size(ctx.catalog, table)
    tolerance = ctx.settings.dq.reconciliation_tolerance

    if latest is None:
        return CheckOutcome(
            False, None, float(tolerance), f"bronze.{table} has no ingestion batch"
        )

    diff = bronze_rows - source_rows
    return CheckOutcome(
        passed=abs(diff) <= tolerance,
        observed=float(abs(diff)),
        threshold=float(tolerance),
        detail=(
            f"source={source_rows}, bronze latest batch={bronze_rows}, "
            f"batch_at={latest}, diff={diff}"
        ),
    )


# --------------------------------------------------------------------------- #
# 10. Reconciliation - Bronze -> Silver
# --------------------------------------------------------------------------- #
def _bronze_to_silver(ctx: CheckContext, table: str) -> CheckOutcome:
    rename = BRONZE_TO_SILVER_KEYS.get(table, {})
    bronze_keys = [rename.get(key, key) for key in NATURAL_KEYS[table]]
    bronze_distinct = (
        ctx.catalog.read("bronze", table).select(*bronze_keys).distinct().count()
    )
    silver_rows = ctx.catalog.read("silver", table).count()
    tolerance = ctx.settings.dq.reconciliation_tolerance
    diff = bronze_distinct - silver_rows

    return CheckOutcome(
        passed=abs(diff) <= tolerance,
        observed=float(abs(diff)),
        threshold=float(tolerance),
        detail=(
            f"bronze distinct keys={bronze_distinct} ({', '.join(bronze_keys)}), "
            f"silver rows={silver_rows}, diff={diff}. Duplicates are tolerated; "
            f"rows dropped by Silver surface as a real difference."
        ),
    )


# --------------------------------------------------------------------------- #
# Check factory helpers
# --------------------------------------------------------------------------- #
def _make_completeness(table: str) -> Check:
    def run(ctx: CheckContext) -> CheckOutcome:
        return _completeness(ctx, table)

    return Check(
        check_id=f"completeness_{table}",
        check_type="completeness",
        table=table,
        description=f"NULL/blank rate on required {table} columns",
        fn=run,
    )


def _make_uniqueness(table: str) -> Check:
    def run(ctx: CheckContext) -> CheckOutcome:
        return _uniqueness(ctx, table)

    return Check(
        check_id=f"uniqueness_{table}_pk",
        check_type="uniqueness",
        table=table,
        description=f"Natural-key uniqueness of {table}",
        fn=run,
    )


def _make_source_to_bronze(table: str) -> Check:
    def run(ctx: CheckContext) -> CheckOutcome:
        return _source_to_bronze(ctx, table)

    return Check(
        check_id=f"reconciliation_{table}_source_to_bronze",
        check_type="reconciliation_source_to_bronze",
        table=table,
        description=f"Source row count equals the latest Bronze batch for {table}",
        fn=run,
    )


def _make_bronze_to_silver(table: str) -> Check:
    def run(ctx: CheckContext) -> CheckOutcome:
        return _bronze_to_silver(ctx, table)

    return Check(
        check_id=f"reconciliation_{table}_bronze_to_silver",
        check_type="reconciliation_bronze_to_silver",
        table=table,
        description=f"Distinct Bronze keys equal Silver rows for {table}",
        fn=run,
    )


CHECKS: tuple[Check, ...] = (
    # 1. completeness
    _make_completeness("matches"),
    _make_completeness("deliveries"),
    _make_completeness("players"),
    # 2. uniqueness
    _make_uniqueness("matches"),
    _make_uniqueness("deliveries"),
    _make_uniqueness("players"),
    # 3. validity - ranges
    Check(
        check_id="validity_runs_range",
        check_type="validity_range",
        table="deliveries",
        description="Batter/extra/total runs in range and total equals the sum",
        fn=_check_validity_runs_range,
    ),
    Check(
        check_id="validity_over_ball_range",
        check_type="validity_range",
        table="deliveries",
        description="Innings, over and ball numbers in range",
        fn=_check_validity_over_ball_range,
    ),
    Check(
        check_id="validity_season_range",
        check_type="validity_range",
        table="matches",
        description="Season is a plausible IPL year",
        fn=_check_validity_season_range,
    ),
    Check(
        check_id="validity_margin_range",
        check_type="validity_range",
        table="matches",
        description="Winning margin is non-negative and only one margin is set",
        fn=_check_validity_margin_range,
    ),
    # 4. validity - accepted values
    Check(
        check_id="validity_toss_decision",
        check_type="validity_accepted_values",
        table="matches",
        description="toss_decision is bat or field",
        fn=_check_validity_toss_decision,
    ),
    Check(
        check_id="validity_result_values",
        check_type="validity_accepted_values",
        table="matches",
        description="result is normal, tie or no result",
        fn=_check_validity_result_values,
    ),
    Check(
        check_id="validity_player_roles",
        check_type="validity_accepted_values",
        table="players",
        description="role is a supported player role",
        fn=_check_validity_player_roles,
    ),
    Check(
        check_id="validity_extras_types",
        check_type="validity_accepted_values",
        table="deliveries",
        description="extras_type is a supported extra or NULL",
        fn=_check_validity_extras_types,
    ),
    Check(
        check_id="validity_dismissal_kinds",
        check_type="validity_accepted_values",
        table="deliveries",
        description="dismissal_kind is a supported dismissal or NULL",
        fn=_check_validity_dismissal_kinds,
    ),
    # 5. consistency - FK
    Check(
        check_id="consistency_deliveries_match_fk",
        check_type="consistency_fk",
        table="deliveries",
        description="Every delivery matches an existing match",
        fn=_check_deliveries_match_fk,
    ),
    # 6. consistency - team pairing
    Check(
        check_id="consistency_team_pairing",
        check_type="consistency_team_pairing",
        table="matches",
        description="Teams differ, the winner participated, deliveries use the fixture teams",
        fn=_check_team_pairing,
    ),
    # 7. timeliness
    Check(
        check_id="timeliness_players_freshness",
        check_type="timeliness_freshness",
        table="players",
        description="Share of player records older than the freshness window",
        fn=_check_players_freshness,
    ),
    # 8. schema drift
    Check(
        check_id="schema_drift",
        check_type="schema_drift",
        table="bronze+silver",
        description="Bronze/Silver columns and types match their contracts",
        fn=_check_schema_drift,
    ),
    # 9. reconciliation - source -> Bronze
    _make_source_to_bronze("matches"),
    _make_source_to_bronze("deliveries"),
    _make_source_to_bronze("players"),
    # 10. reconciliation - Bronze -> Silver
    _make_bronze_to_silver("matches"),
    _make_bronze_to_silver("deliveries"),
    _make_bronze_to_silver("players"),
)
