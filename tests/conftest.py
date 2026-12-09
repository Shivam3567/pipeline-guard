"""Shared fixtures.

The Spark session is created once per test session. The expensive part - a real
Bronze -> Silver -> Gold -> DQ run - happens once too, against a small generated
dataset in a temporary lakehouse, so the integration tests assert real Delta
tables without paying for the full 130k-row demo on every test.

Tests that request ``spark`` are marked ``slow`` automatically, so the fast
unit suite is ``pytest -m "not slow"``.
"""

from __future__ import annotations

import importlib.util
import random
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from pipeline_guard.catalog import Catalog
from pipeline_guard.config import Settings, load_settings
from pipeline_guard.dq import DqReport, run_checks
from pipeline_guard.logging_utils import configure_logging
from pipeline_guard.pipeline import PipelineSummary, run_pipeline
from pipeline_guard.spark import build_spark, stop_spark

REPO_ROOT = Path(__file__).resolve().parents[1]


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Every test that boots Spark is a slow test.

    ``item.fixturenames`` is pytest's full fixture closure, so tests that get
    Spark indirectly (``warehouse`` -> ``settings`` -> ``spark``) are marked too.
    """
    for item in items:
        if "spark" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.slow)


def _load_generator_module():
    path = REPO_ROOT / "scripts" / "generate_sample_data.py"
    spec = importlib.util.spec_from_file_location("generate_sample_data", path)
    if spec is None or spec.loader is None:  # pragma: no cover - defensive
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["generate_sample_data"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def base_settings() -> Settings:
    return load_settings(profile="local")


@pytest.fixture(scope="session")
def generator_module():
    return _load_generator_module()


@pytest.fixture(scope="session")
def spark(base_settings):
    configure_logging(level="WARNING")
    session = build_spark(base_settings, "pytest")
    yield session
    stop_spark()


@pytest.fixture(scope="session")
def settings(spark, base_settings, generator_module, tmp_path_factory) -> Settings:
    """A small, deterministic dataset and an isolated lakehouse."""
    options = generator_module.GeneratorOptions(
        seed=7,
        seasons=(2018,),
        matches_per_season=20,
        alias_probability=0.5,
        duplicate_matches=1,
        duplicate_deliveries=2,
    )
    root = tmp_path_factory.mktemp("pipeline-guard")
    landing = root / "landing"
    landing.mkdir()

    aliases = generator_module.load_aliases(base_settings.paths.reference)
    rosters = generator_module.build_players(random.Random(options.seed + 1))
    matches, deliveries, _ = generator_module.build_dataset(options, aliases, rosters)

    generator_module.write_csv(
        landing / "matches.csv", matches, generator_module.MATCHES_SOURCE_COLUMNS
    )
    generator_module.write_csv(
        landing / "deliveries.csv", deliveries, generator_module.DELIVERIES_SOURCE_COLUMNS
    )
    generator_module.write_json(landing / "players.json", rosters)

    # The brief requires all three source formats; mirror the production path
    # (CSV -> Parquet happens in scripts/csv_to_parquet.py).
    (
        spark.read.option("header", "true")
        .csv(str(landing / "deliveries.csv"))
        .write.mode("overwrite")
        .parquet(str(landing / "deliveries.parquet"))
    )

    paths = replace(
        base_settings.paths,
        landing=landing,
        lakehouse=root / "lakehouse",
        logs=root / "logs",
        eval=root / "eval",
    )
    # Sources are resolved against paths.landing when the config is loaded, so
    # replacing paths alone would leave them pointing at the repository's data.
    sources = {
        name: replace(source, path=paths.landing / Path(source.path).name)
        for name, source in base_settings.sources.items()
    }
    return replace(base_settings, paths=paths, sources=sources)


@pytest.fixture(scope="session")
def catalog(settings, spark) -> Catalog:
    return Catalog(spark, settings)


@pytest.fixture(scope="session")
def warehouse(settings, spark) -> PipelineSummary:
    """Build Bronze -> Silver -> Gold -> DQ once for the read-only tests."""
    return run_pipeline(settings, spark=spark, run_id="pytest-warehouse")


@pytest.fixture(scope="session")
def dq_report(warehouse, settings, spark, catalog) -> DqReport:
    from datetime import datetime, timezone

    return run_checks(catalog, spark, settings, now=datetime.now(timezone.utc))
