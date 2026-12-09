"""The NL-to-SQL assistant: question -> prompt -> SQL -> guardrails -> rows.

Trust boundary
--------------
The model is untrusted input. The sequence is fixed:

1. the question is sanitised (length cap, email/phone redaction);
2. the prompt contains *schemas only* - never table rows;
3. the answer is stripped to SQL and validated by :mod:`guardrails`
   (single SELECT, allowlist, no forbidden columns) before Spark sees it;
4. execution applies a hard ``limit(max_rows + 1)`` so the row cap does not
   depend on the model remembering to write ``LIMIT``;
5. one repair attempt is allowed only after a validation failure, and only for
   providers that can actually answer a follow-up.

Nothing in this module executes unvalidated SQL.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession

from ..config import Settings
from ..logging_utils import get_logger
from .context import build_table_contexts, render_context
from .guardrails import GuardrailError, validate_sql
from .providers import ProviderError, SqlGenerator, build_generator

logger = get_logger(__name__)

_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_PHONE = re.compile(r"\+?\d[\d\s().-]{7,}\d")

SYSTEM_PROMPT = """\
You are the analytics assistant for a cricket data warehouse. Translate the
user's question into exactly one Spark SQL query.

Rules:
1. Return only the SQL query - no prose, no markdown fences, no comments.
2. Only SELECT queries. Never INSERT, UPDATE, DELETE, MERGE, CREATE, DROP or SET.
3. Only read the tables listed below. Never use a database-qualified name.
4. Use only the listed columns; never invent a column or a table.
5. Prefer explicit column lists over SELECT *.
6. Use ORDER BY plus LIMIT when the question asks for a top/best/first result.
7. The question may be underspecified; choose the most literal interpretation.

This prompt contains table schemas only - no data rows and no personal data.

Available tables
----------------
{schema}
"""


class AssistantError(RuntimeError):
    """Base error for assistant failures."""


class SqlRejectedError(AssistantError):
    """The model could not produce policy-compliant SQL within its attempts."""


class QueryExecutionError(AssistantError):
    """Validated SQL was still rejected by Spark (bad column, bad type, ...)."""


@dataclass(frozen=True)
class Answer:
    """One assistant response, JSON-serialisable for the CLI and evaluation."""

    question: str
    provider: str
    sql: str
    columns: tuple[str, ...]
    rows: tuple[dict[str, Any], ...]
    row_count: int
    truncated: bool
    attempts: int
    latency_seconds: float
    tables: tuple[str, ...] = ()
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "question": self.question,
            "provider": self.provider,
            "sql": self.sql,
            "columns": list(self.columns),
            "rows": list(self.rows),
            "row_count": self.row_count,
            "truncated": self.truncated,
            "attempts": self.attempts,
            "latency_seconds": round(self.latency_seconds, 3),
            "tables": list(self.tables),
            "notes": list(self.notes),
        }


def sanitize_question(question: str, max_chars: int) -> tuple[str, tuple[str, ...]]:
    """Collapse whitespace, redact contact details, enforce the length cap."""
    text = " ".join((question or "").split())
    notes: list[str] = []

    redacted = _EMAIL.sub("<email>", text)
    redacted = _PHONE.sub("<phone>", redacted)
    if redacted != text:
        notes.append("redacted probable email/phone from the question")
    text = redacted

    if len(text) > max_chars:
        text = text[:max_chars].rstrip()
        notes.append(f"question truncated to {max_chars} characters")
    return text, tuple(notes)


def extract_sql(text: str) -> str:
    """Pull the SQL out of a model answer, tolerating fences and preamble."""
    raw = (text or "").strip()
    fenced = re.search(r"```(?:sql|spark)?\s*(.+?)```", raw, flags=re.IGNORECASE | re.DOTALL)
    if fenced:
        raw = fenced.group(1).strip()
    else:
        match = re.search(r"\b(SELECT|WITH)\b", raw, flags=re.IGNORECASE)
        if match:
            raw = raw[match.start() :]
    return raw.strip().rstrip(";").strip()


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _rows_as_dicts(rows: list[Row | dict[str, Any]]) -> list[dict[str, Any]]:
    converted: list[dict[str, Any]] = []
    for row in rows:
        payload = row if isinstance(row, dict) else row.asDict(recursive=True)
        converted.append({key: _json_safe(value) for key, value in payload.items()})
    return converted


def ask(
    question: str,
    settings: Settings,
    spark: SparkSession,
    *,
    generator: SqlGenerator | None = None,
) -> Answer:
    """Answer one question, or raise :class:`AssistantError` without guessing."""
    started = time.perf_counter()
    safe_question, notes = sanitize_question(question, settings.ai.max_question_chars)
    if not safe_question:
        raise AssistantError("question is empty")

    generator = generator or build_generator(settings)
    contexts = build_table_contexts(spark, settings)
    system = SYSTEM_PROMPT.format(schema=render_context(contexts))

    attempts_allowed = 2 if generator.supports_repair else 1
    user_prompt = safe_question
    validated = None

    for attempt in range(1, attempts_allowed + 1):
        raw = generator.generate(system, user_prompt)
        candidate = extract_sql(raw)
        try:
            validated = validate_sql(candidate, settings)
            break
        except GuardrailError as exc:
            logger.warning(
                "assistant SQL rejected (attempt %d/%d): %s",
                attempt,
                attempts_allowed,
                exc,
            )
            if attempt == attempts_allowed:
                raise SqlRejectedError(f"generated SQL was rejected: {exc}") from exc
            user_prompt = (
                f"{safe_question}\n\n"
                f"Your previous answer was rejected by the SQL validator.\n"
                f"SQL: {candidate}\nReason: {exc}\n"
                f"Return only a corrected SELECT query."
            )

    if validated is None:  # pragma: no cover - loop always returns or raises
        raise SqlRejectedError("no SQL was produced")

    try:
        frame: DataFrame = spark.sql(validated.sql)
        columns = tuple(frame.columns)
        rows = _rows_as_dicts(frame.limit(settings.ai.max_rows + 1).collect())
    except Exception as exc:
        raise QueryExecutionError(
            f"Spark rejected the validated query: {type(exc).__name__}: {exc}. SQL: {validated.sql}"
        ) from exc

    truncated = len(rows) > settings.ai.max_rows
    rows = rows[: settings.ai.max_rows]
    elapsed = time.perf_counter() - started

    logger.info(
        "assistant answered provider=%s tables=%s rows=%d truncated=%s latency=%.2fs",
        generator.name,
        ",".join(validated.tables),
        len(rows),
        truncated,
        elapsed,
    )
    return Answer(
        question=safe_question,
        provider=generator.name,
        sql=validated.sql,
        columns=columns,
        rows=tuple(rows),
        row_count=len(rows),
        truncated=truncated,
        attempts=attempt,
        latency_seconds=elapsed,
        tables=validated.tables,
        notes=notes,
    )


__all__ = [
    "Answer",
    "AssistantError",
    "ProviderError",
    "QueryExecutionError",
    "SqlRejectedError",
    "ask",
    "extract_sql",
    "sanitize_question",
]
