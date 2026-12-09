"""Execution-accuracy evaluation for the NL-to-SQL assistant.

A case passes when the assistant's result contains every expected column and
the same rows, compared as multisets (order does not matter). Column names are
part of the answer: a query that returns the right numbers under the wrong
names is not considered correct. Extra columns are ignored only when the
expected columns are all present and equal, so a model that returns the full
row for a question that asked for one field is not punished.

The reference queries are validated by the same guardrails as model output, so
a mistake in the case file cannot smuggle an unsafe statement into the report.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

from ..catalog import Catalog
from ..config import Settings
from ..logging_utils import get_logger
from .assistant import AssistantError, ask
from .guardrails import validate_sql
from .providers import SqlGenerator, build_generator

logger = get_logger(__name__)

CASES_PATH = Path(__file__).resolve().parent / "cases.yaml"


@dataclass(frozen=True)
class EvalCase:
    id: str
    question: str
    expected_sql: str
    expected_columns: tuple[str, ...]


@dataclass(frozen=True)
class EvalResult:
    case_id: str
    question: str
    passed: bool
    sql: str
    error: str
    latency_seconds: float
    rows_returned: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_id": self.case_id,
            "question": self.question,
            "passed": self.passed,
            "sql": self.sql,
            "error": self.error,
            "latency_seconds": round(self.latency_seconds, 3),
            "rows_returned": self.rows_returned,
        }


@dataclass(frozen=True)
class EvalSummary:
    provider: str
    results: tuple[EvalResult, ...]
    duration_seconds: float
    generated_at: datetime

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def passed(self) -> int:
        return sum(result.passed for result in self.results)

    @property
    def accuracy(self) -> float:
        return self.passed / self.total if self.total else 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "provider": self.provider,
            "total": self.total,
            "passed": self.passed,
            "accuracy": round(self.accuracy, 4),
            "duration_seconds": round(self.duration_seconds, 2),
            "generated_at": self.generated_at.isoformat(),
            "results": [result.to_dict() for result in self.results],
        }


def load_cases(path: str | Path | None = None) -> tuple[EvalCase, ...]:
    """Load and validate the evaluation question set."""
    case_path = Path(path) if path else CASES_PATH
    raw = yaml.safe_load(case_path.read_text(encoding="utf-8"))
    if not isinstance(raw, list) or not raw:
        raise ValueError(f"{case_path} must contain a non-empty YAML list")

    cases: list[EvalCase] = []
    seen: set[str] = set()
    for entry in raw:
        case = EvalCase(
            id=str(entry["id"]),
            question=str(entry["question"]),
            expected_sql=str(entry["expected_sql"]).strip(),
            expected_columns=tuple(str(column) for column in entry["expected_columns"]),
        )
        if case.id in seen:
            raise ValueError(f"duplicate evaluation case id: {case.id}")
        if not case.expected_columns:
            raise ValueError(f"case {case.id} has no expected_columns")
        seen.add(case.id)
        cases.append(case)
    return tuple(cases)


def _result_signature(
    rows: list[dict[str, Any]], columns: tuple[str, ...]
) -> list[tuple[str, ...]] | None:
    """Multiset signature over ``columns``, or None when a column is missing."""
    signature: list[tuple[str, ...]] = []
    for row in rows:
        if any(column not in row for column in columns):
            return None
        signature.append(tuple(str(row[column]) for column in columns))
    return sorted(signature)


def frames_match(
    actual_rows: tuple[dict[str, Any], ...] | list[dict[str, Any]],
    expected_rows: list[dict[str, Any]],
    columns: tuple[str, ...],
) -> bool:
    """True when both sides have the same rows on the expected columns."""
    actual = _result_signature(list(actual_rows), columns)
    expected = _result_signature(expected_rows, columns)
    if actual is None or expected is None:
        return False
    return actual == expected


def _expected_rows(spark: SparkSession, case: EvalCase) -> list[dict[str, Any]]:
    frame = spark.sql(case.expected_sql)
    return [row.asDict(recursive=True) for row in frame.collect()]


def run_eval(
    settings: Settings,
    spark: SparkSession,
    *,
    cases: tuple[EvalCase, ...] | None = None,
    generator: SqlGenerator | None = None,
) -> EvalSummary:
    """Run every case and return a summary suitable for JSON/Markdown reports."""
    cases = cases or load_cases()
    for case in cases:  # fail fast on a bad reference query, before any model call
        validate_sql(case.expected_sql, settings)

    catalog = Catalog(spark, settings)
    required_tables = [name.removeprefix("gold_") for name in settings.ai.allowed_tables]
    if not all(catalog.exists("gold", name) for name in required_tables):
        raise RuntimeError(
            "Gold tables are missing; run 'python run_all.py --steps gold' before the evaluation"
        )
    catalog.register_layer("gold")

    generator = generator or build_generator(settings)
    started = time.perf_counter()
    results: list[EvalResult] = []

    for case in cases:
        case_started = time.perf_counter()
        try:
            answer = ask(case.question, settings, spark, generator=generator)
            expected_rows = _expected_rows(spark, case)
            passed = frames_match(answer.rows, expected_rows, case.expected_columns)
            result = EvalResult(
                case_id=case.id,
                question=case.question,
                passed=passed,
                sql=answer.sql,
                error="" if passed else "result does not match the reference answer",
                latency_seconds=time.perf_counter() - case_started,
                rows_returned=answer.row_count,
            )
        except (AssistantError, ValueError) as exc:
            result = EvalResult(
                case_id=case.id,
                question=case.question,
                passed=False,
                sql="",
                error=f"{type(exc).__name__}: {exc}",
                latency_seconds=time.perf_counter() - case_started,
                rows_returned=0,
            )
        except Exception as exc:  # a broken provider must not hide the other cases
            result = EvalResult(
                case_id=case.id,
                question=case.question,
                passed=False,
                sql="",
                error=f"{type(exc).__name__}: {exc}",
                latency_seconds=time.perf_counter() - case_started,
                rows_returned=0,
            )

        results.append(result)
        logger.info(
            "eval %s %-4s %s",
            case.id,
            "PASS" if result.passed else "FAIL",
            result.error,
        )

    summary = EvalSummary(
        provider=generator.name,
        results=tuple(results),
        duration_seconds=time.perf_counter() - started,
        generated_at=datetime.now(timezone.utc),
    )
    logger.info(
        "evaluation complete: %d/%d passed (%.1f%%) in %.2fs provider=%s",
        summary.passed,
        summary.total,
        summary.accuracy * 100,
        summary.duration_seconds,
        summary.provider,
    )
    return summary


def render_markdown(summary: EvalSummary) -> str:
    """Human-readable report committed alongside the JSON output."""
    lines = [
        "# Pipeline Guard - NL-to-SQL evaluation",
        "",
        f"- provider: **{summary.provider}**",
        f"- generated: {summary.generated_at.isoformat()}",
        f"- execution accuracy: **{summary.passed}/{summary.total} "
        f"({summary.accuracy:.1%})**",
        f"- duration: {summary.duration_seconds:.2f}s",
        "",
        "| case | result | rows | question |",
        "|---|---|---|---|",
    ]
    for result in summary.results:
        flag = "PASS" if result.passed else "FAIL"
        question = result.question.replace("|", "\\|")
        lines.append(f"| {result.case_id} | {flag} | {result.rows_returned} | {question} |")

    failures = [result for result in summary.results if not result.passed]
    if failures:
        lines.extend(["", "## Failures", ""])
        for result in failures:
            lines.append(f"### {result.case_id}")
            lines.append("")
            lines.append(f"- question: {result.question}")
            lines.append(f"- error: `{result.error}`")
            if result.sql:
                lines.extend(["```sql", result.sql, "```"])
            lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def write_report(summary: EvalSummary, directory: Path) -> tuple[Path, Path]:
    """Write ``ai_eval.json`` and ``ai_eval.md``; return both paths."""
    directory.mkdir(parents=True, exist_ok=True)
    json_path = directory / "ai_eval.json"
    markdown_path = directory / "ai_eval.md"
    json_path.write_text(
        json.dumps(summary.as_dict(), indent=2) + "\n", encoding="utf-8"
    )
    markdown_path.write_text(render_markdown(summary), encoding="utf-8")
    return json_path, markdown_path
