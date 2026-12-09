"""Configuration loading: profiles, overlays, env expansion and validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline_guard.config import ConfigError, apply_cli_overrides, load_settings

CONFIG = Path(__file__).resolve().parents[1] / "conf" / "config.yaml"

_ENV_KEYS = (
    "PG_PROFILE",
    "PG_CONFIG",
    "PG_LANDING",
    "PG_REFERENCE",
    "PG_LAKEHOUSE",
    "PG_LOGS",
    "PG_EVAL",
    "PG_DELTA_JARS",
    "LLM_PROVIDER",
    "LLM_MODEL",
    "LLM_BASE_URL",
)


@pytest.fixture
def clean_env(monkeypatch):
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


def _load_modified(tmp_path: Path, *replacements: tuple[str, str]):
    text = CONFIG.read_text(encoding="utf-8")
    for old, new in replacements:
        assert old in text, old
        text = text.replace(old, new)
    path = tmp_path / "config.yaml"
    path.write_text(text, encoding="utf-8")
    return load_settings(config_path=path)


def test_local_defaults_and_inventory(clean_env):
    settings = load_settings()
    assert settings.profile == "local"
    assert settings.project_name == "pipeline-guard"
    assert settings.storage.backend == "path"
    assert settings.storage.catalog is None
    assert settings.ingestion.write_mode == "overwrite"
    assert settings.tables_for("bronze") == ("matches", "deliveries", "players")
    assert settings.tables_for("audit") == ("pipeline_runs", "pipeline_run_checks")
    assert len(settings.tables_for("gold")) == 5
    assert settings.source("matches").format == "csv"
    assert settings.source("deliveries").format == "parquet"
    assert settings.source("players").format == "json"
    assert settings.ai.max_rows == 200
    assert settings.ai.provider == "groq"
    assert len(settings.ai.allowed_tables) == 4


def test_source_paths_follow_the_landing_directory(clean_env):
    settings = load_settings()
    assert settings.source("matches").path == settings.paths.landing / "matches.csv"


def test_landing_override_moves_sources(clean_env, tmp_path):
    clean_env.setenv("PG_LANDING", str(tmp_path / "landing"))
    settings = load_settings()
    assert settings.source("matches").path == (tmp_path / "landing").resolve() / "matches.csv"


def test_absolute_source_paths_are_kept(clean_env, tmp_path):
    absolute = (tmp_path / "elsewhere.csv").as_posix()
    settings = _load_modified(tmp_path, ("    path: matches.csv", f"    path: {absolute}"))
    assert settings.source("matches").path == Path(absolute)


def test_databricks_profile_is_a_deep_merged_overlay(clean_env):
    local = load_settings(profile="local")
    cloud = load_settings(profile="databricks")
    assert cloud.profile == "databricks"
    assert cloud.storage.backend == "unity"
    assert cloud.storage.catalog == "workspace.pipeline_guard"
    assert str(cloud.paths.lakehouse).replace("\\", "/").startswith("/Volumes/")
    # Only genuine differences are overlaid; contracts must be identical.
    assert cloud.tables == local.tables
    assert cloud.dq.critical_checks == local.dq.critical_checks
    assert cloud.ai.allowed_tables == local.ai.allowed_tables
    assert cloud.dq.null_pct_max("deliveries") == 1.0
    assert cloud.spark.master is None
    assert str(cloud.source("matches").path).replace("\\", "/") == (
        "/Volumes/workspace/pipeline_guard/landing/matches.csv"
    )


def test_unknown_profile_is_rejected(clean_env):
    with pytest.raises(ConfigError, match="unknown profile"):
        load_settings(profile="not-a-profile")


def test_missing_config_file_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="config file not found"):
        load_settings(config_path=tmp_path / "missing.yaml")


def test_env_expansion_overrides_paths(clean_env, tmp_path):
    lakehouse = tmp_path / "custom-lakehouse"
    clean_env.setenv("PG_LAKEHOUSE", str(lakehouse))
    settings = load_settings()
    assert settings.paths.lakehouse == lakehouse.resolve()


def test_empty_env_value_falls_back_to_default(clean_env):
    # ${VAR:-default} with VAR set to the empty string keeps the default.
    clean_env.setenv("PG_LAKEHOUSE", "")
    settings = load_settings()
    assert settings.paths.lakehouse.name == "lakehouse"


def test_invalid_storage_backend_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="storage.backend"):
        _load_modified(tmp_path, ("  backend: path", "  backend: s3"))


def test_unity_backend_requires_catalog(tmp_path):
    with pytest.raises(ConfigError, match="storage.catalog is required"):
        _load_modified(
            tmp_path,
            ("  backend: path", "  backend: unity"),
            ("  catalog: null", "  catalog:"),
        )


def test_invalid_schema_drift_action_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="schema_drift_action"):
        _load_modified(tmp_path, ("  schema_drift_action: warn", "  schema_drift_action: ignore"))


def test_freshness_percentage_must_be_a_pct(tmp_path):
    with pytest.raises(ConfigError, match="between 0 and 100"):
        _load_modified(tmp_path, ("  freshness_max_stale_pct: 10.0", "  freshness_max_stale_pct: 140"))


def test_invalid_ai_provider_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="ai.provider"):
        _load_modified(
            tmp_path,
            ("  provider: ${LLM_PROVIDER:-groq}", "  provider: magic-model"),
        )


def test_null_thresholds_fall_back_to_default(clean_env):
    settings = load_settings()
    assert settings.dq.null_pct_max("matches") == 2.0
    assert settings.dq.null_pct_max("deliveries") == 1.0
    assert settings.dq.null_pct_max("players") == 5.0
    assert settings.dq.is_critical("uniqueness_matches_pk")
    assert not settings.dq.is_critical("timeliness_players_freshness")


def test_layer_path_rejects_undeclared_tables(clean_env):
    settings = load_settings()
    assert settings.layer_path("bronze", "matches").name == "matches"
    with pytest.raises(ConfigError, match="not declared"):
        settings.layer_path("bronze", "not_a_table")


def test_unknown_layer_and_source_are_rejected(clean_env):
    settings = load_settings()
    with pytest.raises(ConfigError, match="unknown layer"):
        settings.tables_for("platinum")
    with pytest.raises(ConfigError, match="unknown source"):
        settings.source("umpires")


def test_cli_override_only_changes_the_lakehouse(clean_env, tmp_path):
    settings = load_settings()
    overridden = apply_cli_overrides(settings, lakehouse=str(tmp_path / "scratch"))
    assert overridden.paths.lakehouse == (tmp_path / "scratch").resolve()
    assert overridden.paths.landing == settings.paths.landing
    assert overridden.dq == settings.dq
    assert apply_cli_overrides(settings, lakehouse=None) is settings


def test_summary_is_log_safe(clean_env):
    summary = load_settings().summary()
    assert summary["backend"] == "path"
    assert set(summary) == {
        "profile",
        "backend",
        "landing",
        "lakehouse",
        "sources",
        "writer_mode",
        "ai_provider",
    }
