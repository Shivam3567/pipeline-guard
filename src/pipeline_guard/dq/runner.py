"""Execute the DQ suite and turn outcomes into a report.

The runner is the only place that knows the criticality policy:

* a check id listed in ``dq.critical_checks`` can stop the pipeline;
* ``schema_drift`` uses ``dq.schema_drift_action`` instead, so environments can
  choose "warn" locally and "fail" in production without changing code.

A check that raises is recorded as a failure rather than aborting the suite, so
one broken query cannot mask the other 24 results. The report is returned (or
attached to :class:`CriticalCheckFailure`) so the orchestrator can persist it.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from ..catalog import Catalog
from ..config import Settings
from ..logging_utils import get_logger
from .checks import CHECKS, Check, CheckContext
from .results import CheckOutcome, CheckResult, DqReport

logger = get_logger(__name__)


def _is_critical(settings: Settings, check: Check) -> bool:
    if check.check_type == "schema_drift":
        return settings.dq.schema_drift_action == "fail"
    return settings.dq.is_critical(check.check_id)


def run_checks(
    catalog: Catalog,
    spark: SparkSession,
    settings: Settings,
    *,
    now: datetime | None = None,
    fail_on_critical: bool = True,
    checks: tuple[Check, ...] = CHECKS,
) -> DqReport:
    """Run every configured check and return the report.

    Args:
        catalog: layer access (Bronze/Silver).
        spark: session used for source-file reconciliation reads.
        settings: config with thresholds and criticality.
        now: injectable clock for deterministic freshness tests.
        fail_on_critical: raise :class:`CriticalCheckFailure` after logging
            when any critical check fails. The exception carries the full
            report so the pipeline can write a FAILED run first.
        checks: override the registry in tests.
    """
    started_at = now or datetime.now(timezone.utc)
    started_clock = time.perf_counter()
    context = CheckContext(
        spark=spark, catalog=catalog, settings=settings, now=started_at
    )

    logger.info(
        "DQ starting: %d checks (fail_on_critical=%s)",
        len(checks),
        fail_on_critical,
    )

    results: list[CheckResult] = []
    for check in checks:
        check_started = time.perf_counter()
        try:
            outcome = check.fn(context)
        except Exception as exc:  # one broken check must not hide the rest
            logger.exception("DQ check %s raised; recording it as a failure", check.check_id)
            outcome = CheckOutcome(
                passed=False,
                observed=None,
                threshold=None,
                detail=f"check raised {type(exc).__name__}: {exc}",
            )

        duration_ms = int((time.perf_counter() - check_started) * 1000)
        result = CheckResult(
            check_id=check.check_id,
            check_type=check.check_type,
            table=check.table,
            passed=outcome.passed,
            critical=_is_critical(settings, check),
            observed=outcome.observed,
            threshold=outcome.threshold,
            detail=outcome.detail,
            duration_ms=duration_ms,
        )
        results.append(result)

        if result.passed:
            logger.info("DQ PASS %-45s %s", result.check_id, result.detail)
        elif result.critical:
            logger.error("DQ FAIL [CRITICAL] %-34s %s", result.check_id, result.detail)
        else:
            logger.warning("DQ FAIL [warning]  %-34s %s", result.check_id, result.detail)

    report = DqReport(
        results=tuple(results),
        started_at=started_at,
        duration_seconds=time.perf_counter() - started_clock,
    )
    logger.info("DQ complete: %s", report.summary_line())

    if fail_on_critical:
        report.raise_if_critical()
    return report
