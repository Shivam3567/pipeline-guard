"""NL-to-SQL assistant with read-only guardrails and an execution-accuracy eval."""

from .assistant import (
    Answer,
    AssistantError,
    QueryExecutionError,
    SqlRejectedError,
    ask,
    extract_sql,
    sanitize_question,
)
from .evaluation import (
    EvalCase,
    EvalResult,
    EvalSummary,
    load_cases,
    render_markdown,
    run_eval,
    write_report,
)
from .guardrails import GuardrailError, ValidatedSql, validate_sql
from .providers import ProviderError, build_generator

__all__ = [
    "Answer",
    "AssistantError",
    "EvalCase",
    "EvalResult",
    "EvalSummary",
    "GuardrailError",
    "ProviderError",
    "QueryExecutionError",
    "SqlRejectedError",
    "ValidatedSql",
    "ask",
    "build_generator",
    "extract_sql",
    "load_cases",
    "render_markdown",
    "run_eval",
    "sanitize_question",
    "validate_sql",
    "write_report",
]
