"""Silver transformation: turn raw Bronze into a typed, de-duplicated contract.

Pipeline of every Silver table
------------------------------
1. **Type & normalise** - explicit casts, blank strings -> NULL, teams mapped
   to canonical names via ``team_aliases.csv`` (the same file the generator
   reads, so there is exactly one alias list in the repo).
2. **De-duplicate** - keep the most recently ingested row per natural key using
   ``ROW_NUMBER() OVER (PARTITION BY key ORDER BY _ingested_at DESC)``. This is
   the same pattern as the ``deliveries_dedup`` Gold example, applied for real.
3. **Enforce null policy** - rows with NULL required keys are quarantined
   (dropped and counted), optional blanks become NULL, and boolean flags
   default to ``false`` rather than being silently NULL.
4. **Enforce the contract** - project into ``SILVER_SCHEMAS`` order/types and
   assert the result matches, so a typo in a select cannot ship silently.
"""

from __future__ import annotations

import csv
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType
from pyspark.sql.window import Window

from ..catalog import Catalog
from ..config import Settings
from ..logging_utils import get_logger
from ..schemas import SILVER_SCHEMAS

logger = get_logger(__name__)


class SilverTransformError(RuntimeError):
    """Raised when the transformation cannot honour the Silver contract."""


# --------------------------------------------------------------------------- #
# Team standardisation
# --------------------------------------------------------------------------- #
def load_team_mapping(reference_dir: Path) -> dict[str, str]:
    """Read ``team_aliases.csv`` into ``raw_name -> canonical_team``.

    Conflicting mappings for the same raw name are a data governance bug, so
    they raise instead of silently picking the last row.
    """
    path = Path(reference_dir) / "team_aliases.csv"
    if not path.is_file():
        raise SilverTransformError(f"team alias reference not found: {path}")

    mapping: dict[str, str] = {}
    canonical_names: set[str] = set()
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            raw = (row.get("raw_name") or "").strip()
            canonical = (row.get("canonical_team") or "").strip()
            if not raw or not canonical:
                raise SilverTransformError(f"blank alias row in {path}: {row}")
            existing = mapping.get(raw.upper())
            if existing and existing != canonical:
                raise SilverTransformError(
                    f"alias '{raw}' maps to both '{existing}' and '{canonical}'"
                )
            mapping[raw.upper()] = canonical
            canonical_names.add(canonical)

    # Canonical spellings must always resolve to themselves, even if the CSV
    # forgot the identity rows.
    for canonical in canonical_names:
        mapping.setdefault(canonical.upper(), canonical)
    return mapping


class TeamStandardizer:
    """Maps team spellings to canonical names using a broadcast lookup map.

    The reference has ~30 rows, so a ``create_map`` literal beats six broadcast
    joins across matches/deliveries/players. Unknown spellings are kept (trimmed)
    rather than nulled, because silently erasing a team would hide upstream
    breakage; the ``validity_team_names`` DQ check reports them instead.
    """

    def __init__(self, mapping: Mapping[str, str]) -> None:
        cleaned = {
            str(raw).strip().upper(): str(canonical).strip()
            for raw, canonical in mapping.items()
            if str(raw).strip() and str(canonical).strip()
        }
        if not cleaned:
            raise SilverTransformError("team mapping is empty")
        self._mapping = cleaned
        pairs: list[Column] = []
        for raw, canonical in cleaned.items():
            pairs.extend([F.lit(raw), F.lit(canonical)])
        self._map = F.create_map(*pairs)

    @property
    def mapping(self) -> dict[str, str]:
        return dict(self._mapping)

    def canonical(self, column: str, *, null_if_blank: bool = True) -> Column:
        raw = F.col(column)
        trimmed = F.trim(raw)
        resolved = F.coalesce(self._map[F.upper(trimmed)], trimmed)
        if null_if_blank:
            return F.when(F.length(trimmed) > 0, resolved).otherwise(F.lit(None).cast("string"))
        return resolved


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def blank_to_null(column: str) -> Column:
    trimmed = F.trim(F.col(column))
    return F.when(F.length(trimmed) > 0, trimmed).otherwise(F.lit(None).cast("string"))


def dedupe(frame: DataFrame, keys: tuple[str, ...]) -> DataFrame:
    """Keep the latest row per natural key (ties are identical duplicates)."""
    window = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc_nulls_last())
    return (
        frame.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def align_to_schema(frame: DataFrame, schema: StructType, table: str) -> DataFrame:
    """Project to the contract's column order/types and assert the result."""
    missing = [field.name for field in schema.fields if field.name not in frame.columns]
    if missing:
        raise SilverTransformError(
            f"{table} does not match its Silver schema: missing columns {missing}"
        )
    aligned = frame.select(
        *[F.col(field.name).cast(field.dataType).alias(field.name) for field in schema.fields]
    )
    actual = [(field.name, field.dataType.simpleString()) for field in aligned.schema.fields]
    expected = [(field.name, field.dataType.simpleString()) for field in schema.fields]
    if actual != expected:
        raise SilverTransformError(f"{table} does not match its Silver schema:\n{actual}\n!=\n{expected}")
    return aligned


def _summarise(frame: DataFrame, required: Column) -> tuple[int, int]:
    """One pass for total rows and invalid-row count."""
    invalid = F.sum(F.when(~required, F.lit(1)).otherwise(F.lit(0)))
    row = frame.agg(F.count(F.lit(1)).alias("rows"), invalid.alias("invalid")).first()
    return int(row["rows"]), int(row["invalid"] or 0)


# --------------------------------------------------------------------------- #
# Table transforms (pure DataFrame -> DataFrame, unit-testable)
# --------------------------------------------------------------------------- #
def transform_matches(frame: DataFrame, teams: TeamStandardizer) -> DataFrame:
    """Type and standardise matches; ``_ingested_at`` is kept for de-duplication."""
    return frame.select(
        F.col("id").cast("int").alias("match_id"),
        F.col("season").cast("int").alias("season"),
        blank_to_null("city").alias("city"),
        F.to_date("date").alias("match_date"),
        teams.canonical("team1").alias("team1"),
        teams.canonical("team2").alias("team2"),
        teams.canonical("toss_winner").alias("toss_winner"),
        F.lower(blank_to_null("toss_decision")).alias("toss_decision"),
        F.lower(blank_to_null("result")).alias("result"),
        F.coalesce(F.col("dl_applied").cast("boolean"), F.lit(False)).alias("is_dl_applied"),
        teams.canonical("winner").alias("winner"),
        F.coalesce(F.col("win_by_runs").cast("int"), F.lit(0)).alias("win_by_runs"),
        F.coalesce(F.col("win_by_wickets").cast("int"), F.lit(0)).alias("win_by_wickets"),
        blank_to_null("player_of_match").alias("player_of_match"),
        blank_to_null("venue").alias("venue"),
        blank_to_null("umpire1").alias("umpire1"),
        blank_to_null("umpire2").alias("umpire2"),
        F.col("_ingested_at"),
    )


def transform_deliveries(frame: DataFrame, teams: TeamStandardizer) -> DataFrame:
    """Type and standardise deliveries; ``over`` becomes the safe ``over_no``."""
    return frame.select(
        F.col("match_id").cast("int").alias("match_id"),
        F.col("inning").cast("int").alias("inning"),
        F.col("over").cast("int").alias("over_no"),
        F.col("ball").cast("int").alias("ball"),
        teams.canonical("batting_team").alias("batting_team"),
        teams.canonical("bowling_team").alias("bowling_team"),
        blank_to_null("batter").alias("batter"),
        blank_to_null("bowler").alias("bowler"),
        blank_to_null("non_striker").alias("non_striker"),
        F.col("batsman_runs").cast("int").alias("batter_runs"),
        F.col("extra_runs").cast("int").alias("extra_runs"),
        F.col("total_runs").cast("int").alias("total_runs"),
        F.lower(blank_to_null("extras_type")).alias("extras_type"),
        F.coalesce(F.col("is_wicket").cast("boolean"), F.lit(False)).alias("is_wicket"),
        F.lower(blank_to_null("dismissal_kind")).alias("dismissal_kind"),
        blank_to_null("player_dismissed").alias("player_dismissed"),
        blank_to_null("fielder").alias("fielder"),
        F.col("_ingested_at"),
    )


def transform_players(frame: DataFrame, teams: TeamStandardizer) -> DataFrame:
    """Type and standardise the player dimension."""
    return frame.select(
        blank_to_null("player_id").alias("player_id"),
        blank_to_null("player_name").alias("player_name"),
        teams.canonical("team").alias("team"),
        F.lower(blank_to_null("role")).alias("role"),
        blank_to_null("country").alias("country"),
        F.to_date("date_of_birth").alias("date_of_birth"),
        F.to_timestamp("updated_at").alias("updated_at"),
        F.col("_ingested_at"),
    )


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class SilverPlan:
    name: str
    keys: tuple[str, ...]
    required: tuple[str, ...]
    transform: Callable[[DataFrame, TeamStandardizer], DataFrame]


PLANS: dict[str, SilverPlan] = {
    "matches": SilverPlan(
        name="matches",
        keys=("match_id",),
        required=("match_id", "season", "match_date", "team1", "team2"),
        transform=transform_matches,
    ),
    "deliveries": SilverPlan(
        name="deliveries",
        keys=("match_id", "inning", "over_no", "ball"),
        required=(
            "match_id", "inning", "over_no", "ball",
            "batting_team", "bowling_team", "batter", "bowler",
            "batter_runs", "extra_runs", "total_runs", "is_wicket",
        ),
        transform=transform_deliveries,
    ),
    "players": SilverPlan(
        name="players",
        keys=("player_id",),
        required=("player_id", "player_name", "updated_at"),
        transform=transform_players,
    ),
}


@dataclass(frozen=True)
class SilverResult:
    table: str
    rows_in: int
    rows_out: int
    dropped_duplicates: int
    dropped_invalid: int
    target: str


def build_table(
    catalog: Catalog,
    settings: Settings,
    plan: SilverPlan,
    teams: TeamStandardizer,
) -> SilverResult:
    bronze = catalog.read("bronze", plan.name)
    rows_in = bronze.count()

    typed = plan.transform(bronze, teams)
    deduped = dedupe(typed, plan.keys)

    schema_types = {field.name: field.dataType for field in SILVER_SCHEMAS[plan.name].fields}
    required: Column | None = None
    for column in plan.required:
        condition = F.col(column).isNotNull()
        if isinstance(schema_types[column], StringType):
            # An empty string is "present" to Spark but meaningless to a human;
            # treat it as missing for required text columns.
            condition = condition & (F.length(F.trim(F.col(column))) > 0)
        required = condition if required is None else required & condition
    if required is None:
        raise SilverTransformError(f"silver.{plan.name} declares no required columns")

    rows_deduped, dropped_invalid = _summarise(deduped, required)
    valid = deduped.filter(required)
    aligned = align_to_schema(valid, SILVER_SCHEMAS[plan.name], plan.name)

    rows_out = rows_deduped - dropped_invalid
    if rows_out == 0:
        raise SilverTransformError(
            f"silver.{plan.name}: every row was rejected (rows_in={rows_in}, "
            f"duplicates={rows_in - rows_deduped}, invalid={dropped_invalid})"
        )

    target = catalog.write(aligned, "silver", plan.name)
    result = SilverResult(
        table=plan.name,
        rows_in=rows_in,
        rows_out=rows_out,
        dropped_duplicates=rows_in - rows_deduped,
        dropped_invalid=dropped_invalid,
        target=target,
    )
    logger.info(
        "silver.%s rows_in=%d rows_out=%d duplicates_removed=%d invalid_dropped=%d",
        plan.name,
        rows_in,
        rows_out,
        result.dropped_duplicates,
        dropped_invalid,
    )
    return result


def build_silver(
    catalog: Catalog,
    spark: SparkSession,
    settings: Settings,
) -> list[SilverResult]:
    """Build every Silver table declared in config.

    ``spark`` is accepted to keep a uniform step signature even though all IO
    goes through ``catalog``.
    """
    teams = TeamStandardizer(load_team_mapping(settings.paths.reference))

    results: list[SilverResult] = []
    for name in settings.tables_for("silver"):
        if name not in PLANS:
            raise SilverTransformError(f"no Silver plan registered for '{name}'")
        if not catalog.exists("bronze", name):
            raise SilverTransformError(f"bronze.{name} is missing - run the Bronze step first")
        results.append(build_table(catalog, settings, PLANS[name], teams))

    logger.info(
        "silver complete: %d tables, %d rows (%s)",
        len(results),
        sum(r.rows_out for r in results),
        ", ".join(f"{r.table}={r.rows_out}" for r in results),
    )
    return results
