"""Data-quality suite: shape, findings, and configurable criticality."""

from __future__ import annotations

from dataclasses import replace

import pytest

from pipeline_guard.dq import (
    CHECK_TYPES,
    CHECKS,
    Check,
    CheckOutcome,
    CriticalCheckFailure,
    run_checks,
)


def test_report_covers_all_ten_families_and_twenty_five_checks(dq_report):
    assert len(dq_report.results) == 25
    assert {result.check_type for result in dq_report.results} == set(CHECK_TYPES)
    summary = dq_report.by_type()
    assert sum(counts["total"] for counts in summary.values()) == 25
    assert all(counts["total"] > 0 for counts in summary.values())


def test_only_the_deliberate_freshness_warning_fails(dq_report):
    failed = {result.check_id for result in dq_report.failed}
    assert failed == {"timeliness_players_freshness"}
    freshness = next(
        result
        for result in dq_report.results
        if result.check_id == "timeliness_players_freshness"
    )
    assert freshness.critical is False
    assert freshness.observed == pytest.approx(14.29)
    assert freshness.threshold == 10.0
    assert "20/140" in freshness.detail


def test_critical_failures_stop_the_pipeline_when_configured(settings, spark, catalog):
    escalated = replace(
        settings,
        dq=replace(
            settings.dq,
            critical_checks=tuple(settings.dq.critical_checks)
            + ("timeliness_players_freshness",),
        ),
    )
    with pytest.raises(CriticalCheckFailure) as excinfo:
        run_checks(catalog, spark, escalated)
    report = excinfo.value.report
    assert len(report.results) == 25
    assert {result.check_id for result in report.critical_failures} == {
        "timeliness_players_freshness"
    }
    assert "timeliness_players_freshness" in str(excinfo.value)


def test_schema_drift_action_controls_resolved_criticality(settings, spark, catalog):
    drift_check = next(check for check in CHECKS if check.check_type == "schema_drift")
    for action, expected_critical in (("warn", False), ("fail", True)):
        scoped = replace(settings, dq=replace(settings.dq, schema_drift_action=action))
        report = run_checks(
            catalog,
            spark,
            scoped,
            checks=(drift_check,),
            fail_on_critical=False,
        )
        (result,) = report.results
        assert result.critical is expected_critical
        assert result.passed is True  # the fixture data matches its contract
        assert result.detail == "no schema drift"


def test_a_broken_check_is_recorded_not_fatal(settings, spark, catalog):
    def explode(context):  # noqa: ARG001
        raise RuntimeError("kaboom")

    broken = Check(
        check_id="synthetic_broken_check",
        check_type="completeness",
        table="matches",
        description="deliberately broken",
        fn=explode,
    )
    report = run_checks(
        catalog,
        spark,
        settings,
        checks=(broken,),
        fail_on_critical=False,
    )
    (result,) = report.results
    assert result.passed is False
    assert "RuntimeError: kaboom" in result.detail
    assert report.critical_failures == ()


def test_outcome_defaults_are_serialisable(settings, spark, catalog):
    def noop(context):  # noqa: ARG001
        return CheckOutcome(passed=True, observed=0.0, threshold=0.0, detail="ok")

    check = Check(
        check_id="synthetic_ok",
        check_type="completeness",
        table="matches",
        description="always passes",
        fn=noop,
    )
    report = run_checks(
        catalog, spark, settings, checks=(check,), fail_on_critical=False
    )
    payload = report.results[0].as_dict()
    assert payload["check_id"] == "synthetic_ok"
    assert payload["status"] == "PASS"
    assert set(
        [
            "check_id",
            "check_type",
            "table_name",
            "status",
            "critical",
            "observed",
            "threshold",
            "detail",
            "duration_ms",
        ]
    ) == set(payload)
