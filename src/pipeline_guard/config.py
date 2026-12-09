"""Configuration loading for Pipeline Guard.

Design rules
------------
1. ``conf/config.yaml`` is the single source of truth for paths, table
   inventory and thresholds. Python code never hardcodes a location.
2. A profile is a *deep-merged overlay* (``conf/config.<profile>.yaml``) so
   local and Databricks runs are guaranteed to share thresholds and AI
   settings. Only genuine differences are declared per profile.
3. ``${VAR}`` / ``${VAR:-default}`` tokens are expanded from the environment,
   which is how secrets (LLM keys) and CI overrides
   (``PG_LAKEHOUSE``) get in without touching YAML.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "conf" / "config.yaml"

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
_MISSING = object()


class ConfigError(RuntimeError):
    """Raised when configuration is missing or internally inconsistent."""


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def _get(raw: Mapping[str, Any], key_path: str, default: Any = _MISSING) -> Any:
    """Fetch a dotted key path, raising a readable error when required."""
    node: Any = raw
    for part in key_path.split("."):
        if not isinstance(node, Mapping) or part not in node:
            if default is _MISSING:
                raise ConfigError(f"missing required config key: '{key_path}'")
            return default
        node = node[part]
    return node


def _expand_env(value: Any) -> Any:
    """Recursively expand ``${VAR}`` and ``${VAR:-default}`` in config values."""
    if isinstance(value, str):
        def _replace(match: re.Match[str]) -> str:
            name, default = match.group(1), match.group(2)
            configured = os.environ.get(name)
            # POSIX ``${VAR:-default}`` semantics: an empty value also falls
            # back to the default, which is how CI passes "unset" through.
            if configured is None or configured == "":
                return default if default is not None else ""
            return configured

        return _ENV_PATTERN.sub(_replace, value)
    if isinstance(value, Mapping):
        return {key: _expand_env(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_env(item) for item in value]
    return value


def _merge(base: Mapping[str, Any], overlay: Mapping[str, Any]) -> dict[str, Any]:
    """Recursively merge ``overlay`` into ``base`` (overlay wins)."""
    merged: dict[str, Any] = dict(base)
    for key, value in overlay.items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
            merged[key] = _merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def _resolve_path(value: str) -> Path:
    """Resolve relative paths against the repository root, not the CWD.

    Absolute POSIX paths (``/Volumes/...`` in the Databricks profile) are kept
    as-is even when the config is inspected on Windows, where ``Path`` would
    otherwise prepend the current drive.
    """
    path = Path(value).expanduser()
    if path.is_absolute() or value.startswith("/"):
        return path
    return (PROJECT_ROOT / path).resolve()


def _resolve_source_path(value: str, landing: Path) -> Path:
    """Resolve a source path relative to the landing directory.

    Sources live in the landing directory by definition, so a bare filename
    follows ``paths.landing`` when a profile moves it (e.g. to a UC Volume).
    Absolute paths are an escape hatch for data kept elsewhere.
    """
    path = Path(value).expanduser()
    if path.is_absolute() or value.startswith("/"):
        return path
    return landing / path


def _load_dotenv() -> None:
    """Load .env when python-dotenv is available (never overrides real env)."""
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover - optional dependency
        return
    load_dotenv(PROJECT_ROOT / ".env", override=False)


# --------------------------------------------------------------------------- #
# Typed configuration sections
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Paths:
    landing: Path
    reference: Path
    lakehouse: Path
    logs: Path
    eval: Path

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> Paths:
        return cls(
            landing=_resolve_path(str(_get(raw, "landing"))),
            reference=_resolve_path(str(_get(raw, "reference"))),
            lakehouse=_resolve_path(str(_get(raw, "lakehouse"))),
            logs=_resolve_path(str(_get(raw, "logs"))),
            eval=_resolve_path(str(_get(raw, "eval"))),
        )


@dataclass(frozen=True)
class StorageConfig:
    backend: str  # "path" | "unity"
    catalog: str | None

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> StorageConfig:
        backend = str(_get(raw, "backend", "path")).lower()
        if backend not in {"path", "unity"}:
            raise ConfigError(f"storage.backend must be 'path' or 'unity', got '{backend}'")
        catalog = _get(raw, "catalog", None)
        if backend == "unity" and not catalog:
            raise ConfigError("storage.catalog is required when storage.backend is 'unity'")
        return cls(backend=backend, catalog=str(catalog) if catalog else None)


@dataclass(frozen=True)
class SourceConfig:
    name: str
    format: str
    path: Path
    options: dict[str, str]

    @classmethod
    def from_dict(cls, name: str, raw: Mapping[str, Any], landing: Path) -> SourceConfig:
        fmt = str(_get(raw, "format")).lower()
        if fmt not in {"csv", "json", "parquet"}:
            raise ConfigError(f"source '{name}': unsupported format '{fmt}'")
        options = _get(raw, "options", {}) or {}
        return cls(
            name=name,
            format=fmt,
            path=_resolve_source_path(str(_get(raw, "path")), landing),
            options={str(key): str(value) for key, value in options.items()},
        )


@dataclass(frozen=True)
class IngestionConfig:
    write_mode: str
    source_system: str

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> IngestionConfig:
        write_mode = str(_get(raw, "write_mode", "overwrite")).lower()
        if write_mode not in {"overwrite", "append"}:
            raise ConfigError(f"ingestion.write_mode must be 'overwrite' or 'append', got '{write_mode}'")
        return cls(write_mode=write_mode, source_system=str(_get(raw, "source_system", "unknown")))


@dataclass(frozen=True)
class SparkConfig:
    master: str | None
    shuffle_partitions: int
    ui_enabled: bool
    delta_jars_dir: Path | None
    config: dict[str, str]

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> SparkConfig:
        master = _get(raw, "master", None)
        conf = _get(raw, "config", {}) or {}
        jars_dir = _get(raw, "delta_jars_dir", None)
        return cls(
            master=str(master) if master else None,
            shuffle_partitions=int(_get(raw, "shuffle_partitions", 8)),
            ui_enabled=bool(_get(raw, "ui_enabled", False)),
            delta_jars_dir=_resolve_path(str(jars_dir)) if jars_dir else None,
            config={str(key): str(value) for key, value in conf.items()},
        )


@dataclass(frozen=True)
class DqConfig:
    null_pct_max_by_table: dict[str, float]
    freshness_max_hours: float
    freshness_max_stale_pct: float
    schema_drift_action: str
    reconciliation_tolerance: int
    critical_checks: tuple[str, ...]

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> DqConfig:
        thresholds = _get(raw, "null_pct_max_by_table", {"default": 2.0}) or {"default": 2.0}
        action = str(_get(raw, "schema_drift_action", "warn")).lower()
        if action not in {"warn", "fail"}:
            raise ConfigError("dq.schema_drift_action must be 'warn' or 'fail'")
        stale_pct = float(_get(raw, "freshness_max_stale_pct", 10.0))
        if not 0.0 <= stale_pct <= 100.0:
            raise ConfigError("dq.freshness_max_stale_pct must be between 0 and 100")
        return cls(
            null_pct_max_by_table={str(k): float(v) for k, v in thresholds.items()},
            freshness_max_hours=float(_get(raw, "freshness_max_hours", 24)),
            freshness_max_stale_pct=stale_pct,
            schema_drift_action=action,
            reconciliation_tolerance=int(_get(raw, "reconciliation_tolerance", 0)),
            critical_checks=tuple(str(c) for c in _get(raw, "critical_checks", [])),
        )

    def null_pct_max(self, table: str) -> float:
        """Table-specific threshold, falling back to ``default``."""
        return float(self.null_pct_max_by_table.get(table, self.null_pct_max_by_table["default"]))

    def is_critical(self, check_id: str) -> bool:
        return check_id in self.critical_checks


@dataclass(frozen=True)
class AiConfig:
    provider: str
    model: str
    base_url: str
    max_rows: int
    temperature: float
    timeout_seconds: int
    max_question_chars: int
    allowed_tables: tuple[str, ...]
    forbidden_columns: tuple[str, ...]

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> AiConfig:
        provider = str(_get(raw, "provider", "offline")).lower()
        if provider not in {"groq", "openai", "ollama", "offline"}:
            raise ConfigError(f"ai.provider must be groq|openai|ollama|offline, got '{provider}'")
        allowed = _get(raw, "allowed_tables", [])
        if not allowed:
            raise ConfigError("ai.allowed_tables must list at least one Gold table")
        return cls(
            provider=provider,
            model=str(_get(raw, "model", "llama-3.3-70b-versatile")),
            base_url=str(_get(raw, "base_url", "") or ""),
            max_rows=int(_get(raw, "max_rows", 200)),
            temperature=float(_get(raw, "temperature", 0.0)),
            timeout_seconds=int(_get(raw, "timeout_seconds", 45)),
            max_question_chars=int(_get(raw, "max_question_chars", 500)),
            allowed_tables=tuple(str(t) for t in allowed),
            forbidden_columns=tuple(str(c).lower() for c in _get(raw, "forbidden_columns", [])),
        )


@dataclass(frozen=True)
class Settings:
    profile: str
    project_name: str
    paths: Paths
    storage: StorageConfig
    sources: dict[str, SourceConfig]
    tables: dict[str, tuple[str, ...]]
    ingestion: IngestionConfig
    spark: SparkConfig
    dq: DqConfig
    ai: AiConfig

    # -- lookups ------------------------------------------------------------ #
    def source(self, name: str) -> SourceConfig:
        try:
            return self.sources[name]
        except KeyError as exc:
            raise ConfigError(f"unknown source '{name}' (known: {sorted(self.sources)})") from exc

    def tables_for(self, layer: str) -> tuple[str, ...]:
        try:
            return self.tables[layer]
        except KeyError as exc:
            raise ConfigError(f"unknown layer '{layer}'") from exc

    def layer_path(self, layer: str, name: str) -> Path:
        """Local Delta directory for a logical table."""
        if name not in self.tables_for(layer):
            raise ConfigError(f"table '{layer}.{name}' is not declared in config.tables")
        return self.paths.lakehouse / layer / name

    @property
    def is_unity(self) -> bool:
        return self.storage.backend == "unity"

    def summary(self) -> dict[str, str]:
        """Compact dict used in the startup log line."""
        return {
            "profile": self.profile,
            "backend": self.storage.backend,
            "landing": str(self.paths.landing),
            "lakehouse": str(self.paths.lakehouse),
            "sources": ",".join(sorted(self.sources)),
            "writer_mode": self.ingestion.write_mode,
            "ai_provider": self.ai.provider,
        }

    # -- construction ------------------------------------------------------- #
    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> Settings:
        tables = {str(layer): tuple(str(n) for n in names) for layer, names in _get(raw, "tables").items()}
        for layer in ("bronze", "silver", "gold"):
            if layer not in tables or not tables[layer]:
                raise ConfigError(f"config.tables.{layer} must declare at least one table")
        paths = Paths.from_dict(_get(raw, "paths"))
        sources = {
            str(name): SourceConfig.from_dict(str(name), spec, paths.landing)
            for name, spec in _get(raw, "sources").items()
        }
        return cls(
            profile=str(_get(raw, "profile", "local")),
            project_name=str(_get(raw, "project_name", "pipeline-guard")),
            paths=paths,
            storage=StorageConfig.from_dict(_get(raw, "storage", {})),
            sources=sources,
            tables=tables,
            ingestion=IngestionConfig.from_dict(_get(raw, "ingestion", {})),
            spark=SparkConfig.from_dict(_get(raw, "spark", {})),
            dq=DqConfig.from_dict(_get(raw, "dq", {})),
            ai=AiConfig.from_dict(_get(raw, "ai", {})),
        )


def load_settings(profile: str | None = None, config_path: str | Path | None = None) -> Settings:
    """Load, overlay and validate configuration.

    Precedence: explicit argument > environment (PG_PROFILE / PG_CONFIG) >
    value in the base YAML.
    """
    _load_dotenv()
    base_path = Path(config_path or os.environ.get("PG_CONFIG") or DEFAULT_CONFIG_PATH)
    if not base_path.is_file():
        raise ConfigError(f"config file not found: {base_path}")

    raw = yaml.safe_load(base_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, Mapping):
        raise ConfigError(f"{base_path} must contain a YAML mapping")

    chosen = profile or os.environ.get("PG_PROFILE") or str(raw.get("profile", "local"))
    if chosen != raw.get("profile"):
        overlay_path = base_path.with_name(f"config.{chosen}.yaml")
        if overlay_path.is_file():
            overlay = yaml.safe_load(overlay_path.read_text(encoding="utf-8")) or {}
            raw = _merge(raw, overlay)
        elif chosen != "local":
            raise ConfigError(f"unknown profile '{chosen}': no {overlay_path.name} next to {base_path.name}")

    raw = _expand_env(dict(raw))
    raw["profile"] = chosen
    return Settings.from_dict(raw)


def apply_cli_overrides(settings: Settings, lakehouse: str | None = None) -> Settings:
    """Return a copy of ``settings`` with CLI path overrides applied.

    Used by scripts to point a run at a scratch lakehouse (e.g. CI) without
    mutating process-wide environment variables.
    """
    if not lakehouse:
        return settings
    from dataclasses import replace

    return replace(settings, paths=replace(settings.paths, lakehouse=_resolve_path(lakehouse)))
