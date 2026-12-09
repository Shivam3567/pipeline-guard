"""Delta table addressing and view registration.

Local runs use **paths** (``lakehouse/silver/matches``) because a Hive metastore
on Windows is a liability: it leaves ``metastore_db/`` behind and locks files.
Databricks runs use **Unity Catalog** names (``workspace.pipeline_guard.silver_matches``).

Both backends expose the same API, and every table is registered as a flat
temporary view (``silver_matches``). Flat names are deliberate:

* ``bronze.matches`` is not a legal temporary-view name in Spark (dots are
  interpreted as database qualifiers), and backtick-escaping every reference
  in five SQL files is noise.
* ``gold_top_scorers`` reads identically in local SQL, Databricks SQL and the
  LLM prompt, which keeps the AI allowlist consistent with the physical names.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .config import Settings
from .logging_utils import get_logger

logger = get_logger(__name__)


class CatalogError(RuntimeError):
    """Raised when a table is missing or the storage backend is misconfigured."""


def view_name(layer: str, name: str) -> str:
    """Flat view name used by SQL: ``gold_top_scorers``."""
    return f"{layer}_{name}"


class Catalog:
    """Thin, backend-aware access layer for the medallion tables."""

    def __init__(self, spark: SparkSession, settings: Settings) -> None:
        self.spark = spark
        self.settings = settings

    # -- addressing --------------------------------------------------------- #
    @property
    def backend(self) -> str:
        return self.settings.storage.backend

    def table_id(self, layer: str, name: str) -> str:
        """Fully qualified identifier: UC name or absolute Delta path."""
        if self.backend == "unity":
            if not self.settings.storage.catalog:
                raise CatalogError("storage.catalog is not configured")
            return f"{self.settings.storage.catalog}.{view_name(layer, name)}"
        return str(self.settings.layer_path(layer, name))

    def _relation(self, layer: str, name: str) -> str:
        """SQL relation expression used by temp views and reads."""
        if self.backend == "unity":
            return self.table_id(layer, name)
        return f"delta.`{self.table_id(layer, name)}`"

    # -- existence / IO ----------------------------------------------------- #
    def exists(self, layer: str, name: str) -> bool:
        if self.backend == "unity":
            try:
                return bool(self.spark.catalog.tableExists(self.table_id(layer, name)))
            except Exception:  # pragma: no cover - defensive for odd UC configs
                return False
        return (Path(self.table_id(layer, name)) / "_delta_log").is_dir()

    def read(self, layer: str, name: str) -> DataFrame:
        if not self.exists(layer, name):
            raise CatalogError(
                f"{layer}.{name} does not exist yet at {self.table_id(layer, name)}; "
                f"run the {layer} step first"
            )
        if self.backend == "unity":
            return self.spark.table(self.table_id(layer, name))
        return self.spark.read.format("delta").load(self.table_id(layer, name))

    def write(
        self,
        df: DataFrame,
        layer: str,
        name: str,
        mode: str | None = None,
        partition_by: list[str] | None = None,
    ) -> str:
        """Write a DataFrame as Delta and return the table identifier."""
        write_mode = (mode or self.settings.ingestion.write_mode).lower()
        if write_mode not in {"overwrite", "append"}:
            raise CatalogError(f"unsupported write mode '{write_mode}'")

        target = self.table_id(layer, name)
        writer = df.write.format("delta").mode(write_mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        if write_mode == "overwrite":
            # Full reload: allow additive *and* breaking schema changes for this
            # step; the DQ schema-drift check is what decides if that is a
            # problem worth failing on.
            writer = writer.option("overwriteSchema", "true")

        if self.backend == "unity":
            writer.saveAsTable(target)
        else:
            Path(target).parent.mkdir(parents=True, exist_ok=True)
            writer.save(target)

        logger.info(
            "wrote %s.%s -> %s (mode=%s rows=%d)", layer, name, target, write_mode, df.count()
        )
        return target

    # -- view registration -------------------------------------------------- #
    def register(self, layer: str, name: str) -> str:
        """Expose an existing Delta table as a temp view; return the view name."""
        if not self.exists(layer, name):
            raise CatalogError(f"cannot register missing table {layer}.{name}")
        view = view_name(layer, name)
        self.spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {self._relation(layer, name)}")
        return view

    def register_layer(self, layer: str) -> list[str]:
        """Register every table declared for ``layer`` in config."""
        views: list[str] = []
        for name in self.settings.tables_for(layer):
            views.append(self.register(layer, name))
        logger.debug("registered %s views: %s", layer, ", ".join(views))
        return views

    def registered_views(self) -> list[str]:
        """Names of all temp views currently visible in this session."""
        return sorted(
            table.name
            for table in self.spark.catalog.listTables()
            if table.isTemporary
        )

    # -- housekeeping (tests / demos) --------------------------------------- #
    def drop_view(self, layer: str, name: str) -> None:
        self.spark.catalog.dropTempView(view_name(layer, name))

    def delete_table(self, layer: str, name: str) -> None:
        """Remove a Delta table from disk. Only for local, throwaway data."""
        if self.backend == "unity":
            self.spark.sql(f"DROP TABLE IF EXISTS {self.table_id(layer, name)}")
            return
        self.drop_view(layer, name)
        shutil.rmtree(self.table_id(layer, name), ignore_errors=True)
