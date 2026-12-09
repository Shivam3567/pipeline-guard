"""Execution-accuracy evaluation on the small fixture warehouse."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from pipeline_guard.ai import load_cases, run_eval, write_report
from pipeline_guard.ai.offline import OfflineSqlGenerator


def test_offline_evaluation_passes_every_case(settings, spark, warehouse):
    summary = run_eval(
        settings, spark, generator=OfflineSqlGenerator(settings)
    )

    assert summary.provider == "offline"
    assert summary.total == 20
    assert summary.passed == 20
    assert summary.accuracy == 1.0
    assert [result.case_id for result in summary.results] == [
        case.id for case in load_cases()
    ]
    assert all(result.rows_returned >= 0 for result in summary.results)
    # A real query ran, not just an empty short-circuit.
    assert any(result.rows_returned > 0 for result in summary.results)


def test_report_writers_create_both_artifacts(settings, spark, warehouse, tmp_path):
    summary = run_eval(
        settings, spark, generator=OfflineSqlGenerator(settings)
    )
    json_path, markdown_path = write_report(summary, tmp_path)

    assert json_path == tmp_path / "ai_eval.json"
    assert markdown_path == tmp_path / "ai_eval.md"

    payload = json.loads(json_path.read_text(encoding="utf-8"))
    assert payload["provider"] == "offline"
    assert payload["total"] == 20
    assert payload["passed"] == 20
    assert payload["accuracy"] == 1.0
    assert len(payload["results"]) == 20

    markdown = markdown_path.read_text(encoding="utf-8")
    assert "execution accuracy: **20/20 (100.0%)**" in markdown
    assert "| q01 | PASS |" in markdown


def test_evaluation_requires_gold_tables(settings, spark, warehouse, tmp_path):
    empty = replace(
        settings,
        paths=replace(settings.paths, lakehouse=tmp_path / "empty-lakehouse"),
    )
    with pytest.raises(RuntimeError, match="Gold tables are missing"):
        run_eval(empty, spark, generator=OfflineSqlGenerator(settings))
