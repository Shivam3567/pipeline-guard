"""Data-quality framework: ten check families, configurable criticality."""

from .checks import CHECKS, Check, CheckContext
from .results import (
    CHECK_TYPES,
    CheckOutcome,
    CheckResult,
    CriticalCheckFailure,
    DqReport,
)
from .runner import run_checks

__all__ = [
    "CHECKS",
    "CHECK_TYPES",
    "Check",
    "CheckContext",
    "CheckOutcome",
    "CheckResult",
    "CriticalCheckFailure",
    "DqReport",
    "run_checks",
]
