"""Gold layer: business-ready aggregates defined as reviewed SQL.

Why SQL files instead of DataFrame chains?
------------------------------------------
1. **Readable by analysts and by the LLM.** The same statement that builds the
   table is the semantics the NL-to-SQL assistant is asked to reproduce, so
   there is one definition of "top scorer" or "economy", not two.
2. **Reviewable in isolation.** Every file is a plain ``.sql`` asset that can be
   linted, diffed and run in a Databricks SQL warehouse without importing
   Python.
3. **CTEs + window functions by contract.** Each file is kept to a single
   statement with named CTEs; window functions do the ranking / running totals
   so Gold does not need pandas-style Python loops.

The runner is deliberately thin: register the Bronze/Silver views a statement
reads, execute it, write the result to ``gold/<name>``, then verify the write by
reading it back. Row counts in/out are returned for ``pipeline_runs``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from ..catalog import Catalog
from ..config import Settings
from ..logging_utils import get_logger

logger = get_logger(__name__)

SQL_DIR = Path(__file__).resolve().parent / "sql"


class GoldBuildError(RuntimeError):
    """Raised when a Gold SQL asset is missing, empty or violates the contract."""


@dataclass(frozen=True)
class GoldResult:
    """Rows in/out for one Gold table, suitable for ``pipeline_runs``."""

    table: str
    rows_in: int
    rows_out: int
    input_relations: tuple[str, ...]
    target: str


def load_sql(name: str) -> str:
    """Read one Gold SQL file, rejecting empty files and trailing semicolons."""
    path = SQL_DIR / f"{name}.sql"
    if not path.is_file():
        raise GoldBuildError(f"Gold SQL not found for '{name}': {path}")

    sql = path.read_text(encoding="utf-8").strip()
    while sql.endswith(";"):
        sql = sql[:-1].rstrip()
    if not sql:
        raise GoldBuildError(f"Gold SQL file is empty: {path}")
    return sql


def _input_relations(sql: str, settings: Settings) -> list[tuple[str, str]]:
    """Which Bronze/Silver views does this statement read?

    Searching for the flat view names (``silver_matches``) is precise enough
    here because every reference in the repository uses those exact names, and
    it keeps the inventory config-driven: adding a Silver table automatically
    makes it discoverable. ``--`` comments are stripped first so a comment that
    mentions another table cannot inflate the input row count.
    """
    code = "\n".join(line.split("--", 1)[0] for line in sql.splitlines())
    relations: list[tuple[str, str]] = []
    for layer in ("bronze", "silver"):
        for name in settings.tables_for(layer):
            if f"{layer}_{name}" in code:
                relations.append((layer, name))
    return relations


def build_gold_table(
    catalog: Catalog,
    settings: Settings,
    name: str,
    row_counts: dict[tuple[str, str], int] | None = None,
) -> GoldResult:
    """Build one Gold table from its SQL file and verify the Delta write."""
    if name not in settings.tables_for("gold"):
        raise GoldBuildError(f"'{name}' is not declared under config.tables.gold")

    sql = load_sql(name)
    relations = _input_relations(sql, settings)
    if not relations:
        raise GoldBuildError(
            f"gold.{name} references no known Bronze/Silver view; "
            f"expected one of {', '.join(f'{layer}_{t}' for layer in ('bronze', 'silver') for t in settings.tables_for(layer))}"
        )

    counts = row_counts if row_counts is not None else {}
    for layer, table in relations:
        if not catalog.exists(layer, table):
            raise GoldBuildError(
                f"gold.{name} needs {layer}.{table}, which does not exist; "
                f"run the {layer} step first"
            )
        catalog.register(layer, table)
        if (layer, table) not in counts:
            counts[(layer, table)] = catalog.read(layer, table).count()

    rows_in = sum(counts[key] for key in relations)
    frame = catalog.spark.sql(sql)
    if not frame.columns:
        raise GoldBuildError(f"gold.{name} SQL produced no columns")

    rows_out = frame.count()
    if rows_out == 0:
        raise GoldBuildError(
            f"gold.{name} produced zero rows; check the Silver data and the SQL filter"
        )

    target = catalog.write(frame, "gold", name)
    written = catalog.read("gold", name).count()
    if written != rows_out:
        raise GoldBuildError(
            f"gold.{name}: wrote {rows_out} rows but the Delta table has {written}"
        )

    logger.info(
        "gold.%s built rows_in=%d rows_out=%d inputs=%s",
        name,
        rows_in,
        rows_out,
        ",".join(f"{layer}.{table}" for layer, table in relations),
    )
    return GoldResult(
        table=name,
        rows_in=rows_in,
        rows_out=rows_out,
        input_relations=tuple(f"{layer}.{table}" for layer, table in relations),
        target=target,
    )


def build_gold(catalog: Catalog, spark: SparkSession, settings: Settings) -> list[GoldResult]:
    """Build every Gold table declared in config, in declaration order.

    ``spark`` is accepted so all layer builders share one signature; IO and SQL
    go through the Catalog's session.
    """
    del spark
    row_counts: dict[tuple[str, str], int] = {}
    results = [
        build_gold_table(catalog, settings, name, row_counts)
        for name in settings.tables_for("gold")
    ]

    # Expose the finished tables as gold_* temp views for the AI assistant,
    # ad-hoc SQL and the verification scripts.
    catalog.register_layer("gold")

    logger.info(
        "gold complete: %d tables, %d rows (%s)",
        len(results),
        sum(result.rows_out for result in results),
        ", ".join(f"{result.table}={result.rows_out}" for result in results),
    )
    return results
