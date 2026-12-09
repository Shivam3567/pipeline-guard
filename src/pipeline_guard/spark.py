"""SparkSession factory.

Why this module exists
----------------------
* Delta must be wired in identically in every entry point (scripts, tests,
  notebooks). Doing it once removes a whole class of "works in my notebook"
  bugs.
* ``delta-spark`` 4.x publishes the Python helper only; Spark resolves the
  matching ``io.delta:delta-spark_2.13`` JAR from Maven on first boot and
  caches it in ``~/.ivy2``. We still prefer bundled JARs when a wheel ships
  them, which keeps the pipeline usable offline once the cache is warm.
* Local mode on Windows does not need ``winutils`` because every table is
  written to a plain ``file://`` path rather than a Hive warehouse.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from .config import Settings
from .logging_utils import get_logger

logger = get_logger(__name__)

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def _bundled_delta_jars() -> list[str]:
    """JARs shipped inside the installed ``delta-spark`` wheel, if any."""
    try:
        import delta
    except ImportError:  # pragma: no cover - dependency error is reported later
        return []
    jar_dir = Path(delta.__file__).resolve().parent / "jars"
    if not jar_dir.is_dir():
        return []
    return sorted(str(path) for path in jar_dir.glob("*.jar"))


def _project_delta_jars(settings: Settings) -> list[str]:
    """JARs pre-downloaded by ``scripts/fetch_delta_jars.py``."""
    jar_dir = settings.spark.delta_jars_dir
    if jar_dir is None or not jar_dir.is_dir():
        return []
    return sorted(str(path) for path in jar_dir.glob("*.jar"))


def _enable_delta(builder: SparkSession.Builder, settings: Settings) -> SparkSession.Builder:
    """Attach Delta to the builder, preferring locally bundled JARs."""
    extensions = settings.spark.config.get("spark.sql.extensions", "")
    if DELTA_EXTENSION not in extensions:
        extensions = f"{extensions},{DELTA_EXTENSION}" if extensions else DELTA_EXTENSION
    builder = builder.config("spark.sql.extensions", extensions)
    builder = builder.config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)

    if settings.is_unity:
        # Databricks ships Delta and owns the catalog configuration.
        return builder

    jars = _project_delta_jars(settings)
    if not jars:
        jars = _bundled_delta_jars()

    if jars:
        is_local = (settings.spark.master or "").startswith("local")
        if is_local:
            # In local mode the executor runs inside the driver JVM, so putting
            # Delta on the driver classpath is enough. `spark.jars` would also
            # work but Spark copies every JAR into a per-run temp directory,
            # which Windows then fails to delete at shutdown (noisy ERROR logs).
            builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(jars))
            logger.debug("using %d Delta JAR(s) on the driver classpath", len(jars))
        else:
            builder = builder.config("spark.jars", ",".join(jars))
            logger.debug("using %d Delta JAR(s) via spark.jars", len(jars))
        return builder

    # Fallback: resolve Delta from Maven (cached in ~/.ivy2 after first run).
    logger.warning(
        "no pinned Delta JARs found in %s; resolving from Maven. "
        "Run 'python scripts/fetch_delta_jars.py' for deterministic, offline startup.",
        settings.spark.delta_jars_dir,
    )
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder)


def _configure_hadoop_home() -> None:
    """Locate ``winutils.exe`` on Windows and export HADOOP_HOME for the JVM.

    Spark 4.x links against Hadoop 3.4, whose ``Shell`` class refuses to load on
    Windows unless ``HADOOP_HOME`` points at a directory containing
    ``bin/winutils.exe``. The binary is a known Spark-on-Windows prerequisite
    (it is not a Spark Python package), so we look in conventional locations
    instead of requiring every caller to export env vars by hand:

    * ``PG_HADOOP_HOME`` (explicit override)
    * ``%LOCALAPPDATA%\\pipeline-guard\\hadoop`` (installed by
      ``scripts/setup_winutils.py``)
    * ``~/.hadoop`` (common manual install location)
    """
    if os.name != "nt" or os.environ.get("HADOOP_HOME"):
        return

    candidates: list[Path] = []
    if os.environ.get("PG_HADOOP_HOME"):
        candidates.append(Path(os.environ["PG_HADOOP_HOME"]))
    if os.environ.get("LOCALAPPDATA"):
        candidates.append(Path(os.environ["LOCALAPPDATA"]) / "pipeline-guard" / "hadoop")
    candidates.append(Path.home() / ".hadoop")

    for candidate in candidates:
        if (candidate / "bin" / "winutils.exe").is_file():
            os.environ["HADOOP_HOME"] = str(candidate)
            os.environ["PATH"] = f"{candidate / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"
            logger.info("HADOOP_HOME set to %s (winutils.exe found)", candidate)
            return

    logger.warning(
        "winutils.exe not found on Windows; Spark may fail to start. "
        "Run 'python scripts/setup_winutils.py' or set PG_HADOOP_HOME."
    )


def _prepare_local_runtime() -> str | None:
    """Pin the Python interpreter and ``SPARK_HOME`` for local sessions.

    Windows + virtualenvs are a poor combination for Spark's launch scripts:

    * Workers otherwise resolve ``python`` from ``PATH`` (a system-wide
      install) and fail with ``Python worker failed to connect back`` when its
      PySpark version differs from the driver's.
    * ``spark-class2.cmd`` probes the interpreter with ``where`` and an
      unquoted ``if exist``. A virtualenv path containing spaces (as this
      repository's does: ``Default Project``) defeats both probes, so Spark
      falls back with a harmless but noisy ``Missing Python executable``
      warning. Exporting ``SPARK_HOME`` makes the lookup explicit.

    Returns the pinned interpreter, or ``None`` when one cannot be resolved.
    """
    interpreter = sys.executable
    if not interpreter:
        return None

    try:
        import pyspark
    except ImportError:  # pragma: no cover - pyspark is a hard dependency
        return interpreter

    os.environ.setdefault("SPARK_HOME", str(Path(pyspark.__file__).resolve().parent))
    os.environ.setdefault("PYSPARK_PYTHON", interpreter)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", interpreter)
    return interpreter


def build_spark(settings: Settings, app_suffix: str = "") -> SparkSession:
    """Create (or reuse) a Delta-enabled SparkSession for the given settings."""
    _configure_hadoop_home()
    app_name = f"{settings.project_name}{f'-{app_suffix}' if app_suffix else ''}"
    builder = SparkSession.builder.appName(app_name)

    if not settings.is_unity:
        if settings.spark.master:
            builder = builder.master(settings.spark.master)
        builder = builder.config("spark.sql.warehouse.dir", str(settings.paths.lakehouse / "_warehouse"))
        # Local executors are separate processes; pin their interpreter to the
        # venv running the driver so PySpark versions cannot diverge.
        worker_python = _prepare_local_runtime()
        if worker_python:
            builder = builder.config("spark.pyspark.python", worker_python)
            builder = builder.config("spark.pyspark.driver.python", worker_python)
            logger.debug("pinned Python workers to %s", worker_python)

    builder = builder.config("spark.sql.shuffle.partitions", str(settings.spark.shuffle_partitions))
    builder = builder.config("spark.ui.enabled", "true" if settings.spark.ui_enabled else "false")
    builder = builder.config("spark.sql.session.timeZone", "UTC")
    builder = builder.config("spark.databricks.delta.schema.autoMerge.enabled", "true")

    for key, value in settings.spark.config.items():
        if key not in {
            "spark.sql.extensions",
            "spark.sql.catalog.spark_catalog",
            "spark.sql.warehouse.dir",
            "spark.sql.shuffle.partitions",
            "spark.ui.enabled",
        }:
            builder = builder.config(key, value)

    builder = _enable_delta(builder, settings)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    if not spark.conf.get("spark.sql.extensions", "").find(DELTA_EXTENSION) >= 0:
        raise RuntimeError("Delta extension is not active - check your delta-spark installation")

    logger.info(
        "SparkSession ready: app=%s version=%s master=%s",
        app_name,
        spark.version,
        spark.sparkContext.master,
    )
    return spark


def stop_spark() -> None:
    """Stop the active session (used by tests and script teardown)."""
    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()
