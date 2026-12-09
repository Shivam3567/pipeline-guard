"""Fail-closed SQL validation for the assistant.

Every model answer passes through :func:`validate_sql` *before* Spark sees it.
The validator is intentionally narrow: one read-only ``SELECT`` (or ``UNION``
of selects) over the configured Gold allowlist, with no database-qualified
names, no forbidden columns and no statements that can mutate state.

Row limiting happens at execution time (``DataFrame.limit``), not by trusting a
``LIMIT`` clause the model may have omitted or inflated. Validation and
enforcement therefore do not depend on the model behaving well.
"""

from __future__ import annotations

from dataclasses import dataclass

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

from ..config import Settings

# Statement kinds that can write, change privileges or escape the allowlist.
# exp.Command covers SHOW/DESCRIBE/SET-style commands parsed as raw text.
DISALLOWED_NODES: tuple[type[exp.Expression], ...] = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
    exp.Create,
    exp.Drop,
    exp.Alter,
    exp.TruncateTable,
    exp.Command,
    exp.Use,
    exp.Set,
    exp.Grant,
    exp.Copy,
    exp.Export,
    exp.Into,
    exp.Lock,
    exp.Analyze,
    exp.Pragma,
)

MAX_SQL_CHARS = 8_000


class GuardrailError(ValueError):
    """Raised when generated SQL violates the read-only allowlist policy."""


@dataclass(frozen=True)
class ValidatedSql:
    """A parsed, policy-compliant statement plus the facts used to check it."""

    sql: str
    tables: tuple[str, ...]
    columns: tuple[str, ...]


def validate_sql(sql: str, settings: Settings) -> ValidatedSql:
    """Parse ``sql`` and enforce the assistant's read-only allowlist policy."""
    text = (sql or "").strip()
    if not text:
        raise GuardrailError("the model returned an empty SQL statement")
    if len(text) > MAX_SQL_CHARS:
        raise GuardrailError(f"SQL is longer than {MAX_SQL_CHARS} characters")

    try:
        statements = sqlglot.parse(text, read="spark")
    except ParseError as exc:
        raise GuardrailError(f"SQL could not be parsed: {exc}") from exc

    statements = [statement for statement in statements if statement is not None]
    if len(statements) != 1:
        raise GuardrailError(
            f"exactly one statement is allowed, got {len(statements)}"
        )
    tree = statements[0]

    if not isinstance(tree, (exp.Select, exp.Union)):
        raise GuardrailError(
            f"only SELECT queries are allowed, got {type(tree).__name__}"
        )

    for node_type in DISALLOWED_NODES:
        offending = tree.find(node_type)
        if offending is not None:
            raise GuardrailError(
                f"statement contains a disallowed {node_type.__name__} expression"
            )

    cte_names = {
        cte.alias_or_name.lower()
        for cte in tree.find_all(exp.CTE)
        if cte.alias_or_name
    }

    tables: list[str] = []
    for table in tree.find_all(exp.Table):
        name = (table.name or "").lower()
        if not name or name in cte_names:
            continue
        # ``db.table`` / ``catalog.db.table`` could point outside the allowlist.
        if table.db or table.catalog:
            raise GuardrailError(
                f"qualified table name '{table.sql(dialect='spark')}' is not allowed; "
                f"use one of {list(settings.ai.allowed_tables)}"
            )
        tables.append(name)

    unknown = sorted(set(tables) - set(settings.ai.allowed_tables))
    if unknown:
        raise GuardrailError(
            f"table(s) {unknown} are not on the assistant allowlist "
            f"{list(settings.ai.allowed_tables)}"
        )
    if not tables:
        raise GuardrailError("the query does not read any allowlisted table")

    columns = sorted(
        {
            column.name.lower()
            for column in tree.find_all(exp.Column)
            if column.name
        }
    )
    forbidden = set(settings.ai.forbidden_columns)
    leaked = sorted(set(columns) & forbidden)
    if leaked:
        raise GuardrailError(f"forbidden column(s) requested: {leaked}")

    return ValidatedSql(
        sql=tree.sql(dialect="spark"),
        tables=tuple(sorted(set(tables))),
        columns=tuple(columns),
    )
