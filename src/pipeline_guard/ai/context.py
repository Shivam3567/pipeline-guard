"""Prompt context for the NL-to-SQL assistant.

The assistant never sees data rows. Context is built from the *schemas* of the
Gold tables on an explicit allowlist, minus any column named in
``ai.forbidden_columns``. That keeps raw PII out of prompts by construction:
adding a PII column to a Gold table cannot leak it into the prompt unless it is
also removed from ``forbidden_columns``.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession

from ..config import Settings


@dataclass(frozen=True)
class TableContext:
    """One table's prompt-visible contract."""

    name: str
    purpose: str
    columns: tuple[tuple[str, str], ...]

    def render(self) -> str:
        rendered = ", ".join(f"{name} {data_type}" for name, data_type in self.columns)
        return f"{self.name}: {self.purpose}\n  columns: {rendered}"


# The purpose strings are prompt context, not documentation. They state the
# grain so the model cannot compare rows across grains by accident.
TABLE_PURPOSE: dict[str, str] = {
    "gold_top_scorers": (
        "one row per (season, batter) for the top 10 run scorers of that season. "
        "season_rank = 1 is the leading scorer; runs is the aggregate."
    ),
    "gold_bowler_economy": (
        "one row per (season, bowler) who bowled at least 60 balls that season. "
        "economy_rank = 1 is the best economy; economy is runs conceded per over."
    ),
    "gold_team_wins_running": (
        "one row per (team, match) with a running win total. outcome is "
        "won/lost/tie/no_result; cumulative_wins and cumulative_win_pct are "
        "cumulative through that match."
    ),
    "gold_season_summary": (
        "one row per season: matches, runs, wickets, fours, sixes, runs per "
        "match, champion_team and champion_wins."
    ),
}

DEFAULT_PURPOSE = "Gold table on the assistant allowlist."


def build_table_contexts(spark: SparkSession, settings: Settings) -> tuple[TableContext, ...]:
    """Read every allowlisted table's schema, excluding forbidden columns."""
    forbidden = {column.lower() for column in settings.ai.forbidden_columns}
    contexts: list[TableContext] = []
    for name in settings.ai.allowed_tables:
        schema = spark.table(name).schema
        columns = tuple(
            (field.name, field.dataType.simpleString())
            for field in schema.fields
            if field.name.lower() not in forbidden
        )
        if not columns:
            continue
        contexts.append(
            TableContext(
                name=name,
                purpose=TABLE_PURPOSE.get(name, DEFAULT_PURPOSE),
                columns=columns,
            )
        )
    if not contexts:
        raise ValueError("no usable Gold tables in ai.allowed_tables; build the Gold step first")
    return tuple(contexts)


def render_context(contexts: tuple[TableContext, ...]) -> str:
    """The schema block inserted into the system prompt."""
    return "\n\n".join(context.render() for context in contexts)
