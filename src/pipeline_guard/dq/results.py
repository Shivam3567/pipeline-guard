"""Result and report objects for the data-quality framework.

``CheckOutcome`` is what an individual check returns; ``CheckResult`` adds the
identity, criticality, and timing that the pipeline persists; ``DqReport`` is
the collection handed to the orchestrator. Keeping these separate means a check
function has no knowledge of storage or of whether the pipeline should stop.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

# The ten check families required by the brief. Instances (e.g. one uniqueness
# check per table) share a type, which makes the report readable without
# flattening the distinctions that matter.
CHECK_TYPES: tuple[str, ...] = (
    "completeness",
    "uniqueness",
    "validity_range",
    "validity_accepted_values",
    "consistency_fk",
    "consistency_team_pairing",
    "timeliness_freshness",
    "schema_drift",
    "reconciliation_source_to_bronze",
    "reconciliation_bronze_to_silver",
)


@dataclass(frozen=True)
class CheckOutcome:
    """What a check observed, before it is given an id and severity."""

    passed: bool
    observed: float | None = None
    threshold: float | None = None
    detail: str = ""


@dataclass(frozen=True)
class CheckResult:
    """One persisted check result."""

    check_id: str
    check_type: str
    table: str
    passed: bool
    critical: bool
    observed: float | None
    threshold: float | None
    detail: str
    duration_ms: int

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"

    def as_dict(self) -> dict[str, object]:
        """Row shape for ``pipeline_run_checks`` (run_id/step added by caller)."""
        return {
            "check_id": self.check_id,
            "check_type": self.check_type,
            "table_name": self.table,
            "status": self.status,
            "critical": self.critical,
            "observed": self.observed,
            "threshold": self.threshold,
            "detail": self.detail,
            "duration_ms": self.duration_ms,
        }


@dataclass(frozen=True)
class DqReport:
    """The complete result set of one DQ execution."""

    results: tuple[CheckResult, ...]
    started_at: datetime
    duration_seconds: float

    @property
    def passed(self) -> tuple[CheckResult, ...]:
        return tuple(result for result in self.results if result.passed)

    @property
    def failed(self) -> tuple[CheckResult, ...]:
        return tuple(result for result in self.results if not result.passed)

    @property
    def critical_failures(self) -> tuple[CheckResult, ...]:
        return tuple(result for result in self.failed if result.critical)

    @property
    def failed_checks(self) -> int:
        return len(self.failed)

    def by_type(self) -> dict[str, dict[str, int]]:
        """Per-family counts, useful in logs, docs and the eval report."""
        summary: dict[str, dict[str, int]] = {
            check_type: {"total": 0, "passed": 0, "failed": 0}
            for check_type in CHECK_TYPES
        }
        for result in self.results:
            bucket = summary[result.check_type]
            bucket["total"] += 1
            bucket["passed" if result.passed else "failed"] += 1
        return summary

    def summary_line(self) -> str:
        return (
            f"{len(self.results)} checks, {len(self.passed)} passed, "
            f"{self.failed_checks} failed ({len(self.critical_failures)} critical) "
            f"in {self.duration_seconds:.2f}s"
        )

    def raise_if_critical(self) -> None:
        """Stop the pipeline when a critical check failed."""
        if self.critical_failures:
            raise CriticalCheckFailure(self)


class CriticalCheckFailure(RuntimeError):
    """Raised when one or more critical DQ checks fail.

    The full report is attached so the orchestrator can persist a FAILED
    ``pipeline_runs`` row *and* the per-check detail before re-raising.
    """

    def __init__(self, report: DqReport) -> None:
        self.report = report
        ids = ", ".join(result.check_id for result in report.critical_failures)
        super().__init__(
            f"{len(report.critical_failures)} critical data-quality check(s) failed: {ids}"
        )
