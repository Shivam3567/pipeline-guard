"""Unit tests for the NL-to-SQL assistant: guardrails, prompt hygiene, eval."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pipeline_guard.ai import (
    AssistantError,
    GuardrailError,
    ProviderError,
    QueryExecutionError,
    SqlRejectedError,
    ask,
    build_generator,
    extract_sql,
    load_cases,
    sanitize_question,
    validate_sql,
)
from pipeline_guard.ai.context import build_table_contexts
from pipeline_guard.ai.evaluation import frames_match
from pipeline_guard.ai.offline import OfflineSqlGenerator, OfflineUnsupportedError
from pipeline_guard.ai.providers import OpenAiCompatibleGenerator
from pipeline_guard.config import load_settings


@pytest.fixture(scope="module")
def settings():
    return load_settings()


# --------------------------------------------------------------------------- #
# Offline provider + evaluation contract
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("case", load_cases(), ids=lambda case: case.id)
def test_offline_provider_answers_every_eval_case(case, settings):
    generator = OfflineSqlGenerator(settings)
    sql = generator.generate("", case.question)
    validated = validate_sql(sql, settings)
    assert validated.tables
    assert set(validated.tables) <= set(settings.ai.allowed_tables)


def test_eval_set_is_the_documented_twenty(settings):
    cases = load_cases()
    assert len(cases) == 20
    assert len({case.id for case in cases}) == 20
    assert len({case.question for case in cases}) == 20
    for case in cases:
        assert case.expected_columns
        validate_sql(case.expected_sql, settings)


def test_offline_provider_refuses_unknown_questions(settings):
    generator = OfflineSqlGenerator(settings)
    with pytest.raises(OfflineUnsupportedError, match="only understands"):
        generator.generate("", "Write me a poem about cricket")


# --------------------------------------------------------------------------- #
# Guardrails
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("", "empty"),
        ("DELETE FROM gold_top_scorers", "only SELECT"),
        ("INSERT INTO gold_top_scorers VALUES (1)", "only SELECT"),
        ("DROP TABLE gold_top_scorers", "only SELECT"),
        ("SHOW TABLES", "only SELECT"),
        ("SELECT * FROM silver_matches", "not on the assistant allowlist"),
        ("SELECT * FROM main.gold_top_scorers", "qualified table name"),
        ("SELECT player_email FROM gold_top_scorers", "forbidden column"),
        (
            "SELECT * FROM gold_top_scorers; SELECT * FROM gold_season_summary",
            "exactly one statement",
        ),
    ],
)
def test_guardrails_reject_unsafe_sql(sql, message, settings):
    with pytest.raises(GuardrailError, match=message):
        validate_sql(sql, settings)


def test_guardrails_accept_cte_and_union(settings):
    sql = """
    WITH leaders AS (
        SELECT batter, runs FROM gold_top_scorers WHERE season_rank = 1
    )
    SELECT batter FROM leaders
    UNION
    SELECT bowler FROM gold_bowler_economy WHERE economy_rank = 1
    """
    validated = validate_sql(sql, settings)
    assert set(validated.tables) == {"gold_top_scorers", "gold_bowler_economy"}
    assert "WITH" in validated.sql.upper()


def test_guardrails_strip_comments_in_rendered_sql(settings):
    validated = validate_sql(
        "SELECT batter -- only the name\nFROM gold_top_scorers", settings
    )
    assert "--" not in validated.sql


# --------------------------------------------------------------------------- #
# Prompt hygiene
# --------------------------------------------------------------------------- #
def test_sanitizer_redacts_contact_details():
    text, notes = sanitize_question(
        "Who scored most? mail me at fan@example.com or +91 98765 43210", 500
    )
    assert "fan@example.com" not in text
    assert "98765" not in text
    assert "<email>" in text and "<phone>" in text
    assert any("redacted" in note for note in notes)


def test_sanitizer_truncates_and_collapses_whitespace():
    text, notes = sanitize_question("  who   scored\n\nmost  runs in 2018  ", 12)
    assert text == "who scored m"
    assert any("truncated" in note for note in notes)


def test_schema_context_excludes_forbidden_columns(settings):
    schema = StructType(
        [
            StructField("season", IntegerType()),
            StructField("batter", StringType()),
            StructField("player_email", StringType()),
        ]
    )

    class FakeSpark:
        def table(self, name):  # noqa: ARG002 - same schema for every table
            return SimpleNamespace(schema=schema)

    contexts = build_table_contexts(FakeSpark(), settings)
    assert contexts
    for context in contexts:
        names = {name for name, _ in context.columns}
        assert "player_email" not in names
        assert "season" in names


def test_extract_sql_handles_fences_and_preamble():
    assert extract_sql("```sql\nSELECT 1;\n```") == "SELECT 1"
    assert (
        extract_sql("Here you go:\nSELECT batter FROM gold_top_scorers;")
        == "SELECT batter FROM gold_top_scorers"
    )


# --------------------------------------------------------------------------- #
# Provider configuration
# --------------------------------------------------------------------------- #
def test_default_provider_is_offline_instance(settings):
    offline = replace(settings, ai=replace(settings.ai, provider="offline"))
    generator = build_generator(offline)
    assert isinstance(generator, OfflineSqlGenerator)
    assert generator.name == "offline"


def test_hosted_provider_requires_api_key(settings, monkeypatch):
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    hosted = replace(settings, ai=replace(settings.ai, provider="groq"))
    with pytest.raises(ProviderError, match="GROQ_API_KEY"):
        build_generator(hosted)


def test_hosted_provider_builds_openai_compatible_client(settings, monkeypatch):
    monkeypatch.setenv("GROQ_API_KEY", "test-key")
    hosted = replace(settings, ai=replace(settings.ai, provider="groq"))
    generator = build_generator(hosted)
    assert isinstance(generator, OpenAiCompatibleGenerator)
    assert generator.endpoint == "https://api.groq.com/openai/v1/chat/completions"
    assert generator.api_key == "test-key"


# --------------------------------------------------------------------------- #
# Assistant orchestration (fake Spark, scripted generator)
# --------------------------------------------------------------------------- #
class FakeFrame:
    def __init__(self, rows):
        self._rows = list(rows)
        self.columns = tuple(self._rows[0]) if self._rows else ("answer",)

    def limit(self, count):
        return FakeFrame(self._rows[:count])

    def collect(self):
        return list(self._rows)


class FakeSpark:
    def __init__(self, rows):
        self._rows = rows
        schema = StructType([StructField("batter", StringType())])

        class _Table:
            pass

        self._table = _Table()
        self._table.schema = schema

    def table(self, name):  # noqa: ARG002
        return self._table

    def sql(self, statement):  # noqa: ARG002
        return FakeFrame(self._rows)


class ScriptedGenerator:
    supports_repair = True

    def __init__(self, *answers):
        self.name = "scripted"
        self._answers = list(answers)

    def generate(self, system, user):  # noqa: ARG002
        return self._answers.pop(0)


def test_assistant_repairs_one_invalid_answer(settings):
    generator = ScriptedGenerator(
        "DELETE FROM gold_top_scorers",
        "SELECT batter FROM gold_top_scorers",
    )
    answer = ask("who leads?", settings, FakeSpark([{"batter": "A"}]), generator=generator)
    assert answer.attempts == 2
    assert answer.rows == ({"batter": "A"},)
    assert answer.sql.upper().startswith("SELECT")
    assert answer.provider == "scripted"


def test_assistant_stops_after_second_rejection(settings):
    generator = ScriptedGenerator("DELETE FROM gold_top_scorers", "DROP TABLE gold_top_scorers")
    with pytest.raises(SqlRejectedError, match="rejected"):
        ask("who leads?", settings, FakeSpark([]), generator=generator)


def test_assistant_enforces_row_limit(settings):
    rows = [{"batter": str(index)} for index in range(settings.ai.max_rows + 5)]
    answer = ask(
        "list batters",
        settings,
        FakeSpark(rows),
        generator=ScriptedGenerator("SELECT batter FROM gold_top_scorers"),
    )
    assert answer.row_count == settings.ai.max_rows
    assert answer.truncated is True


def test_assistant_reports_spark_execution_failure(settings):
    class BrokenSpark(FakeSpark):
        def sql(self, statement):
            raise RuntimeError("boom")

    with pytest.raises(QueryExecutionError, match="boom"):
        ask(
            "who leads?",
            settings,
            BrokenSpark([]),
            generator=ScriptedGenerator("SELECT batter FROM gold_top_scorers"),
        )


def test_assistant_rejects_empty_question(settings):
    with pytest.raises(AssistantError, match="empty"):
        ask("   ", settings, FakeSpark([]), generator=ScriptedGenerator())


# --------------------------------------------------------------------------- #
# Result comparison
# --------------------------------------------------------------------------- #
def test_frame_comparison_is_order_insensitive_and_projects_columns():
    expected = [{"season": 2024, "sixes": 100}, {"season": 2023, "sixes": 90}]
    actual = [
        {"season": 2023, "sixes": 90, "extra": 1},
        {"season": 2024, "sixes": 100, "extra": 2},
    ]
    assert frames_match(actual, expected, ("season", "sixes"))
    assert not frames_match(actual, expected, ("season", "runs"))


def test_frame_comparison_detects_different_values():
    expected = [{"season": 2024, "sixes": 100}]
    actual = [{"season": 2024, "sixes": 99}]
    assert not frames_match(actual, expected, ("season", "sixes"))


def test_cases_file_is_packaged():
    from pipeline_guard.ai import evaluation

    assert Path(evaluation.CASES_PATH).is_file()
