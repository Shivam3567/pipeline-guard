"""Pipeline orchestration and audit logging.

The runner layer (``ingest``, ``transform``, ``gold``, ``dq``) never writes
``pipeline_runs``. This module is the single place that:

* owns the run id shared by every step;
* measures each step and writes one ``pipeline_runs`` row (SUCCESS or FAILED);
* writes the per-check rows for the DQ step;
* stops on a :class:`CriticalCheckFailure` (the exception propagates to
  ``run_all.py``, which exits 1).

Audit tables live in their own ``audit`` layer (``lakehouse/audit/...`` locally,
``<catalog>.audit_*`` in Unity Catalog). They are always appended, independent
of ``ingestion.write_mode``, because run history must never be overwritten.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from .catalog import Catalog
from .config import ConfigError, Settings
from .dq import CriticalCheckFailure, DqReport, run_checks
from .gold import build_gold
from .ingest.bronze import ingest_all
from .logging_utils import get_logger, new_run_id, run_context
from .schemas import PIPELINE_RUN_CHECKS_SCHEMA, PIPELINE_RUNS_SCHEMA
from .spark import build_spark, stop_spark
from .transform.silver import build_silver

logger = get_logger(__name__)

ALL_STEPS: tuple[str, ...] = ("bronze", "silver", "gold", "dq")
AUDIT_TABLES = ("pipeline_runs", "pipeline_run_checks")


class PipelineError(RuntimeError):
    """Raised for invalid step selection or missing audit configuration."""


@dataclass(frozen=True)
class StepMetrics:
    """What a step reports before the orchestrator adds timing/status."""

    rows_in: int
    rows_out: int
    failed_checks: int = 0
    dq_report: DqReport | None = None


@dataclass(frozen=True)
class StepOutcome:
    """One persisted step result."""

    step: str
    status: str
    rows_in: int
    rows_out: int
    failed_checks: int
    duration: float
    timestamp: datetime


@dataclass(frozen=True)
class PipelineSummary:
    """The successful result of a pipeline run."""

    run_id: str
    outcomes: tuple[StepOutcome, ...]
    started_at: datetime
    duration_seconds: float

    @property
    def status(self) -> str:
        return (
            "SUCCESS"
            if all(outcome.status == "SUCCESS" for outcome in self.outcomes)
            else "FAILED"
        )

    @property
    def failed_checks(self) -> int:
        return sum(outcome.failed_checks for outcome in self.outcomes)


# --------------------------------------------------------------------------- #
# Step implementations
# --------------------------------------------------------------------------- #
def _bronze_step(catalog: Catalog, spark: SparkSession, settings: Settings) -> StepMetrics:
    results = ingest_all(catalog, spark, settings)
    return StepMetrics(
        rows_in=sum(result.rows_in for result in results),
        rows_out=sum(result.rows_out for result in results),
    )


def _silver_step(catalog: Catalog, spark: SparkSession, settings: Settings) -> StepMetrics:
    results = build_silver(catalog, spark, settings)
    return StepMetrics(
        rows_in=sum(result.rows_in for result in results),
        rows_out=sum(result.rows_out for result in results),
    )


def _gold_step(catalog: Catalog, spark: SparkSession, settings: Settings) -> StepMetrics:
    results = build_gold(catalog, spark, settings)

    # Gold queries revisit Silver (and, for the dedup demo, Bronze). Report the
    # unique input relations once rather than multiplying them by five tables.
    input_rows: dict[tuple[str, str], int] = {}
    for result in results:
        for relation in result.input_relations:
            layer, table = relation.split(".", 1)
            key = (layer, table)
            if key not in input_rows:
                input_rows[key] = catalog.read(layer, table).count()

    return StepMetrics(
        rows_in=sum(input_rows.values()),
        rows_out=sum(result.rows_out for result in results),
    )


def _dq_step(catalog: Catalog, spark: SparkSession, settings: Settings) -> StepMetrics:
    inspected = sum(
        catalog.read(layer, name).count()
        for layer in ("bronze", "silver")
        for name in settings.tables_for(layer)
    )
    report = run_checks(catalog, spark, settings, now=datetime.now(timezone.utc))
    return StepMetrics(
        rows_in=inspected,
        rows_out=inspected,
        failed_checks=report.failed_checks,
        dq_report=report,
    )


STEP_FUNCTIONS: dict[str, Callable[[Catalog, SparkSession, Settings], StepMetrics]] = {
    "bronze": _bronze_step,
    "silver": _silver_step,
    "gold": _gold_step,
    "dq": _dq_step,
}


# --------------------------------------------------------------------------- #
# Audit writes
# --------------------------------------------------------------------------- #
def _record_run(
    spark: SparkSession,
    catalog: Catalog,
    *,
    run_id: str,
    step: str,
    status: str,
    rows_in: int,
    rows_out: int,
    failed_checks: int,
    duration: float,
    timestamp: datetime,
) -> None:
    row = {
        "run_id": run_id,
        "step": step,
        "status": status,
        "rows_in": int(rows_in),
        "rows_out": int(rows_out),
        "failed_checks": int(failed_checks),
        "duration": float(duration),
        "timestamp": timestamp,
    }
    frame = spark.createDataFrame([row], schema=PIPELINE_RUNS_SCHEMA)
    catalog.write(frame, "audit", "pipeline_runs", mode="append")


def _record_checks(
    spark: SparkSession,
    catalog: Catalog,
    *,
    run_id: str,
    step: str,
    report: DqReport,
    timestamp: datetime,
) -> None:
    rows = []
    for result in report.results:
        row = result.as_dict()
        row["run_id"] = run_id
        row["step"] = step
        row["timestamp"] = timestamp
        rows.append(row)
    if not rows:
        return
    frame = spark.createDataFrame(rows, schema=PIPELINE_RUN_CHECKS_SCHEMA)
    catalog.write(frame, "audit", "pipeline_run_checks", mode="append")


def _safe_record_run(**kwargs: object) -> None:
    try:
        _record_run(**kwargs)  # type: ignore[arg-type]
    except Exception:
        logger.exception("could not write pipeline_runs row for step=%s", kwargs.get("step"))


def _safe_record_checks(**kwargs: object) -> None:
    try:
        _record_checks(**kwargs)  # type: ignore[arg-type]
    except Exception:
        logger.exception("could not write pipeline_run_checks rows for step=%s", kwargs.get("step"))


# --------------------------------------------------------------------------- #
# Step and pipeline execution
# --------------------------------------------------------------------------- #
def run_step(
    spark: SparkSession,
    catalog: Catalog,
    *,
    run_id: str,
    step: str,
    fn: Callable[[], StepMetrics],
) -> StepOutcome:
    """Run one step through the audit boundary.

    A successful step writes its checks (if any) and a SUCCESS row. A failed
    step writes a FAILED row, then re-raises. Critical DQ failures also persist
    the full per-check report before the exception escapes.
    """
    logger.info("STEP %s starting", step)
    started_clock = time.perf_counter()

    try:
        metrics = fn()
    except CriticalCheckFailure as exc:
        duration = time.perf_counter() - started_clock
        timestamp = datetime.now(timezone.utc)
        _safe_record_checks(
            spark=spark,
            catalog=catalog,
            run_id=run_id,
            step=step,
            report=exc.report,
            timestamp=timestamp,
        )
        _safe_record_run(
            spark=spark,
            catalog=catalog,
            run_id=run_id,
            step=step,
            status="FAILED",
            rows_in=0,
            rows_out=0,
            failed_checks=exc.report.failed_checks,
            duration=duration,
            timestamp=timestamp,
        )
        logger.error("STEP %s FAILED after %.2fs: %s", step, duration, exc)
        raise
    except Exception:
        duration = time.perf_counter() - started_clock
        timestamp = datetime.now(timezone.utc)
        _safe_record_run(
            spark=spark,
            catalog=catalog,
            run_id=run_id,
            step=step,
            status="FAILED",
            rows_in=0,
            rows_out=0,
            failed_checks=0,
            duration=duration,
            timestamp=timestamp,
        )
        logger.exception("STEP %s FAILED after %.2fs", step, duration)
        raise

    duration = time.perf_counter() - started_clock
    timestamp = datetime.now(timezone.utc)

    if metrics.dq_report is not None:
        try:
            _record_checks(
                spark=spark,
                catalog=catalog,
                run_id=run_id,
                step=step,
                report=metrics.dq_report,
                timestamp=timestamp,
            )
        except Exception:
            logger.exception("could not persist DQ check rows for step=%s", step)
            _safe_record_run(
                spark=spark,
                catalog=catalog,
                run_id=run_id,
                step=step,
                status="FAILED",
                rows_in=0,
                rows_out=0,
                failed_checks=metrics.failed_checks,
                duration=duration,
                timestamp=timestamp,
            )
            raise

    outcome = StepOutcome(
        step=step,
        status="SUCCESS",
        rows_in=metrics.rows_in,
        rows_out=metrics.rows_out,
        failed_checks=metrics.failed_checks,
        duration=duration,
        timestamp=timestamp,
    )
    _record_run(
        spark=spark,
        catalog=catalog,
        run_id=run_id,
        step=step,
        status=outcome.status,
        rows_in=outcome.rows_in,
        rows_out=outcome.rows_out,
        failed_checks=outcome.failed_checks,
        duration=outcome.duration,
        timestamp=outcome.timestamp,
    )
    logger.info(
        "STEP %s SUCCESS rows_in=%d rows_out=%d failed_checks=%d duration=%.2fs",
        step,
        outcome.rows_in,
        outcome.rows_out,
        outcome.failed_checks,
        outcome.duration,
    )
    return outcome


def normalize_steps(steps: Sequence[str] | str) -> tuple[str, ...]:
    """Validate a step selection and return it in canonical execution order."""
    if isinstance(steps, str):
        steps = steps.split(",")
    requested = {part.strip().lower() for part in steps if part and part.strip()}
    unknown = sorted(requested - set(ALL_STEPS))
    if unknown:
        raise PipelineError(
            f"unknown step(s) {unknown}; choose from {list(ALL_STEPS)}"
        )
    if not requested:
        raise PipelineError("at least one step is required")
    return tuple(step for step in ALL_STEPS if step in requested)


def _validate_audit_tables(settings: Settings) -> None:
    try:
        configured = set(settings.tables_for("audit"))
    except ConfigError as exc:
        raise PipelineError(
            "config.tables.audit must declare pipeline_runs and pipeline_run_checks"
        ) from exc
    missing = sorted(set(AUDIT_TABLES) - configured)
    if missing:
        raise PipelineError(f"config.tables.audit is missing: {missing}")


def run_pipeline(
    settings: Settings,
    steps: Sequence[str] | str = ALL_STEPS,
    *,
    spark: SparkSession | None = None,
    run_id: str | None = None,
) -> PipelineSummary:
    """Run the selected steps, persist the audit trail, and return a summary.

    ``spark`` is optional so Databricks notebooks can pass their existing
    session; when omitted, this function creates and stops its own session.
    Any failure propagates after its FAILED row has been written.
    """
    selected = normalize_steps(steps)
    _validate_audit_tables(settings)

    run_id = run_id or new_run_id("pipeline")
    started_at = datetime.now(timezone.utc)
    started_clock = time.perf_counter()
    owns_spark = spark is None

    with run_context(run_id):
        logger.info(
            "Pipeline run %s starting: steps=%s profile=%s backend=%s",
            run_id,
            ",".join(selected),
            settings.profile,
            settings.storage.backend,
        )
        session = spark or build_spark(settings, "pipeline")
        catalog = Catalog(session, settings)
        outcomes: list[StepOutcome] = []
        try:
            for step in selected:
                step_fn = STEP_FUNCTIONS[step]
                outcomes.append(
                    run_step(
                        session,
                        catalog,
                        run_id=run_id,
                        step=step,
                        fn=lambda fn=step_fn: fn(catalog, session, settings),
                    )
                )
        finally:
            if owns_spark:
                stop_spark()

        duration = time.perf_counter() - started_clock
        summary = PipelineSummary(
            run_id=run_id,
            outcomes=tuple(outcomes),
            started_at=started_at,
            duration_seconds=duration,
        )
        logger.info(
            "Pipeline run %s %s in %.2fs: %s",
            run_id,
            summary.status,
            duration,
            ", ".join(f"{o.step}={o.status}" for o in outcomes),
        )
        return summary
