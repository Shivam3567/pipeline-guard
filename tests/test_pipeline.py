"""Orchestration and audit trail: step ordering, run rows, failure recovery."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from pipeline_guard.dq import CheckResult, CriticalCheckFailure, DqReport
from pipeline_guard.pipeline import (
    AUDIT_TABLES,
    PipelineError,
    StepMetrics,
    normalize_steps,
    run_pipeline,
    run_step,
)
from pipeline_guard.schemas import PIPELINE_RUN_CHECKS_SCHEMA, PIPELINE_RUNS_SCHEMA
from pipeline_guard.transform.silver import build_silver

RUNS_COLUMNS = [field.name for field in PIPELINE_RUNS_SCHEMA.fields]
CHECKS_COLUMNS = [field.name for field in PIPELINE_RUN_CHECKS_SCHEMA.fields]


def _audit(catalog, run_id: str):
    runs = catalog.read("audit", "pipeline_runs").filter(F.col("run_id") == run_id)
    checks = catalog.read("audit", "pipeline_run_checks").filter(
        F.col("run_id") == run_id
    )
    return runs, checks


def _check_result(check_id: str, *, passed: bool, critical: bool = False) -> CheckResult:
    return CheckResult(
        check_id=check_id,
        check_type="completeness",
        table="matches",
        passed=passed,
        critical=critical,
        observed=0.0,
        threshold=0.0,
        detail="synthetic",
        duration_ms=1,
    )


# --------------------------------------------------------------------------- #
# Step selection
# --------------------------------------------------------------------------- #
def test_normalize_steps_returns_canonical_order():
    assert normalize_steps("dq,bronze") == ("bronze", "dq")
    assert normalize_steps(["gold", "silver", "silver"]) == ("silver", "gold")
    assert normalize_steps(" bronze , DQ ") == ("bronze", "dq")


@pytest.mark.parametrize("steps", ["", "  ", "bronze,platinum", ["silver", "nope"]])
def test_normalize_steps_rejects_invalid_selections(steps):
    with pytest.raises(PipelineError):
        normalize_steps(steps)


# --------------------------------------------------------------------------- #
# Audit table contracts
# --------------------------------------------------------------------------- #
def test_audit_tables_match_their_schemas(warehouse, catalog):
    assert AUDIT_TABLES == ("pipeline_runs", "pipeline_run_checks")
    runs = catalog.read("audit", "pipeline_runs")
    checks = catalog.read("audit", "pipeline_run_checks")
    assert runs.columns == RUNS_COLUMNS
    assert checks.columns == CHECKS_COLUMNS

    # The shared warehouse fixture ran all four steps and persisted the checks.
    persisted_runs, persisted_checks = _audit(catalog, "pytest-warehouse")
    assert persisted_runs.count() == 4
    assert {row.step for row in persisted_runs.collect()} == {
        "bronze",
        "silver",
        "gold",
        "dq",
    }
    assert {row.status for row in persisted_runs.collect()} == {"SUCCESS"}
    assert persisted_checks.count() == 25


# --------------------------------------------------------------------------- #
# run_step
# --------------------------------------------------------------------------- #
def test_run_step_persists_dq_checks_before_marking_success(
    spark, catalog, warehouse
):
    run_id = "run-test-step-checks"
    started_at = datetime.now(timezone.utc)
    report = DqReport(
        results=(
            _check_result("synthetic_pass", passed=True),
            _check_result("synthetic_warn", passed=False),
        ),
        started_at=started_at,
        duration_seconds=0.01,
    )

    outcome = run_step(
        spark,
        catalog,
        run_id=run_id,
        step="dq",
        fn=lambda: StepMetrics(
            rows_in=10, rows_out=10, failed_checks=1, dq_report=report
        ),
    )

    assert outcome.status == "SUCCESS"
    assert outcome.failed_checks == 1
    runs, checks = _audit(catalog, run_id)
    (row,) = runs.collect()
    assert row.status == "SUCCESS"
    assert row.failed_checks == 1
    assert row.rows_in == 10 and row.rows_out == 10
    assert checks.count() == 2
    assert {check.check_id for check in checks.collect()} == {
        "synthetic_pass",
        "synthetic_warn",
    }
    assert {check.status for check in checks.collect()} == {"PASS", "FAIL"}


def test_run_step_writes_a_failed_row_and_reraises(spark, catalog, warehouse):
    run_id = "run-test-step-boom"

    def explode() -> StepMetrics:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        run_step(spark, catalog, run_id=run_id, step="silver", fn=explode)

    runs, checks = _audit(catalog, run_id)
    (row,) = runs.collect()
    assert row.step == "silver"
    assert row.status == "FAILED"
    assert row.failed_checks == 0
    assert checks.count() == 0


# --------------------------------------------------------------------------- #
# run_pipeline
# --------------------------------------------------------------------------- #
def test_gold_only_run_writes_a_success_row(settings, spark, catalog, warehouse):
    run_id = "run-test-gold-only"
    summary = run_pipeline(settings, steps="gold", spark=spark, run_id=run_id)

    assert summary.run_id == run_id
    assert summary.status == "SUCCESS"
    (outcome,) = summary.outcomes
    assert outcome.step == "gold"
    assert outcome.rows_out > 0

    runs, _ = _audit(catalog, run_id)
    (row,) = runs.collect()
    assert row.step == "gold"
    assert row.status == "SUCCESS"
    assert row.rows_out == outcome.rows_out


def test_critical_dq_failure_is_audited_and_recovers(
    settings, spark, catalog, warehouse
):
    """An orphan delivery fails DQ loudly, then a clean rebuild recovers."""
    before = catalog.read("silver", "deliveries").count()
    original = catalog.read("silver", "deliveries")
    orphan = original.limit(1).withColumn("match_id", F.lit(999999))
    catalog.write(original.unionByName(orphan), "silver", "deliveries", mode="overwrite")
    assert catalog.read("silver", "deliveries").count() == before + 1

    failed_run = "run-test-orphan"
    try:
        with pytest.raises(CriticalCheckFailure) as excinfo:
            run_pipeline(settings, steps="dq", spark=spark, run_id=failed_run)
    finally:
        # Always restore Silver, even if the assertion below fails.
        build_silver(catalog, spark, settings)

    report = excinfo.value.report
    critical_ids = {result.check_id for result in report.critical_failures}
    assert "consistency_deliveries_match_fk" in critical_ids
    assert "reconciliation_deliveries_bronze_to_silver" in critical_ids

    runs, checks = _audit(catalog, failed_run)
    (failed_row,) = runs.collect()
    assert failed_row.step == "dq"
    assert failed_row.status == "FAILED"
    assert failed_row.failed_checks == len(report.failed)
    # The full per-check report is persisted even when the step aborts.
    assert checks.count() == 25

    # The rebuild reconciles exactly and DQ returns to its documented warning.
    assert catalog.read("silver", "deliveries").count() == before
    recovery_run = "run-test-orphan-recovery"
    summary = run_pipeline(settings, steps="dq", spark=spark, run_id=recovery_run)
    assert summary.status == "SUCCESS"
    assert summary.outcomes[0].failed_checks == 1

    recovery_runs, recovery_checks = _audit(catalog, recovery_run)
    (recovery_row,) = recovery_runs.collect()
    assert recovery_row.status == "SUCCESS"
    assert recovery_row.failed_checks == 1
    assert recovery_checks.count() == 25
