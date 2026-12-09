"""Bronze layer - raw landing data copied into Delta byte-for-byte.

Principles
----------
1. **No transformation.** Bronze is an audit log of what arrived. Types are
   whatever the source produced (CSV is read as strings, Parquet keeps its
   schema, JSON keeps its inferred fields). Cleaning happens in Silver.
2. **Lineage on every row.** ``_ingested_at`` (one batch timestamp),
   ``_source_file`` and ``_source_format`` are appended, so any Silver row can
   be traced back to the exact file and load.
3. **Loud failures.** A missing source file, an empty file, or an overwrite
   that did not land the expected number of rows raises
   :class:`BronzeIngestionError`. The pipeline never silently continues on an
   empty table.
4. **Schema drift is observed, not blocked.** Bronze logs unexpected/missing
   columns; the DQ module decides whether drift is a warning or a failure.
   That separation is what lets a new upstream column flow through while still
   alerting the team.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..catalog import Catalog
from ..config import Settings, SourceConfig
from ..logging_utils import get_logger
from ..schemas import EXPECTED_SOURCE_COLUMNS

logger = get_logger(__name__)


class BronzeIngestionError(RuntimeError):
    """Raised when a landing file is missing, empty or not fully written."""


@dataclass(frozen=True)
class IngestResult:
    """Rows in/out for one Bronze table, suitable for ``pipeline_runs``."""

    table: str
    rows_in: int
    rows_out: int
    columns: tuple[str, ...]
    target: str


def _reader_options(source: SourceConfig) -> dict[str, str]:
    options = dict(source.options)
    if source.format == "csv":
        # Raw bronze: keep every CSV column as a string. Typing is Silver's job
        # and non-castable values must not silently become NULL at ingestion.
        options.setdefault("mode", "PERMISSIVE")
        options["inferSchema"] = "false"
    elif source.format == "json":
        # Support both line-delimited and pretty-printed array payloads.
        options.setdefault("multiLine", "true")
    return options


def read_source(spark: SparkSession, source: SourceConfig) -> DataFrame:
    """Read one landing source as-is, with format-specific defaults."""
    if not source.path.exists():
        raise BronzeIngestionError(
            f"source '{source.name}' not found at {source.path}. "
            f"Run 'python scripts/generate_sample_data.py' or point the config at your data."
        )

    reader = spark.read
    for key, value in _reader_options(source).items():
        reader = reader.option(key, value)

    if source.format == "csv":
        frame = reader.csv(str(source.path))
    elif source.format == "parquet":
        frame = reader.parquet(str(source.path))
    elif source.format == "json":
        frame = reader.json(str(source.path))
    else:  # pragma: no cover - config validation already rejects this
        raise BronzeIngestionError(f"unsupported source format '{source.format}'")

    if frame.isEmpty():
        raise BronzeIngestionError(f"source '{source.name}' at {source.path} contains no rows")
    return frame


def add_lineage(frame: DataFrame, source: SourceConfig, ingested_at: datetime) -> DataFrame:
    """Append the three Bronze metadata columns."""
    return (
        frame.withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
        .withColumn("_source_file", F.lit(Path(source.path).name))
        .withColumn("_source_format", F.lit(source.format))
    )


def _log_schema_drift(name: str, actual: tuple[str, ...]) -> None:
    """Compare against the known Kaggle contract without failing the load."""
    expected = EXPECTED_SOURCE_COLUMNS.get(name)
    if expected is None:
        return
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    if missing:
        logger.warning("bronze.%s is missing expected columns: %s", name, missing)
    if extra:
        logger.warning("bronze.%s has unexpected columns: %s", name, extra)


def ingest_source(
    catalog: Catalog,
    spark: SparkSession,
    settings: Settings,
    name: str,
    ingested_at: datetime | None = None,
) -> IngestResult:
    """Ingest one configured source into its Bronze Delta table."""
    source = settings.source(name)
    ingested_at = ingested_at or datetime.now(timezone.utc)

    frame = read_source(spark, source)
    columns = tuple(frame.columns)
    _log_schema_drift(name, columns)

    rows_in = frame.count()
    stamped = add_lineage(frame, source, ingested_at)
    target = catalog.write(stamped, "bronze", name)

    # Read back to prove the Delta commit is visible. In overwrite mode the
    # table must contain exactly the rows we just staged.
    table_total = catalog.read("bronze", name).count()
    mode = settings.ingestion.write_mode
    if mode == "overwrite" and table_total != rows_in:
        raise BronzeIngestionError(
            f"bronze.{name}: wrote {rows_in} rows but table has {table_total} rows"
        )
    if mode == "append":
        logger.info(
            "bronze.%s append mode: table now holds %d rows (%d added)",
            name,
            table_total,
            rows_in,
        )

    logger.info(
        "bronze.%s ingested rows=%d columns=%d format=%s file=%s",
        name,
        rows_in,
        len(columns),
        source.format,
        source.path.name,
    )
    return IngestResult(
        table=name,
        rows_in=rows_in,
        rows_out=rows_in,
        columns=columns,
        target=target,
    )


def ingest_all(
    catalog: Catalog,
    spark: SparkSession,
    settings: Settings,
) -> list[IngestResult]:
    """Ingest every Bronze table declared in config, in declaration order."""
    results: list[IngestResult] = []
    # One timestamp for the whole batch keeps "load N" coherent across tables.
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0)

    for name in settings.tables_for("bronze"):
        if name not in settings.sources:
            raise BronzeIngestionError(
                f"bronze table '{name}' has no matching entry under config.sources"
            )
        results.append(ingest_source(catalog, spark, settings, name, ingested_at))

    total = sum(result.rows_in for result in results)
    logger.info(
        "bronze complete: %d tables, %d rows (%s)",
        len(results),
        total,
        ", ".join(f"{r.table}={r.rows_in}" for r in results),
    )
    return results
