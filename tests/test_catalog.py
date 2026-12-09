"""Catalog behaviour: Delta round-trips, append/overwrite, views, deletion."""

from __future__ import annotations

from dataclasses import replace

import pytest

from pipeline_guard.catalog import Catalog, CatalogError, view_name


@pytest.fixture
def scratch(settings, spark, tmp_path):
    scoped = replace(settings, paths=replace(settings.paths, lakehouse=tmp_path / "lh"))
    return Catalog(spark, scoped)


@pytest.fixture
def frame(spark):
    return spark.createDataFrame([(1, "alpha"), (2, "beta")], "id int, name string")


def test_delta_round_trip(scratch, frame):
    target = scratch.write(frame, "bronze", "matches")
    assert scratch.exists("bronze", "matches")
    stored = scratch.read("bronze", "matches")
    assert stored.count() == 2
    assert stored.columns == ["id", "name"]
    assert target.endswith("matches")


def test_append_and_overwrite_modes(scratch, frame):
    scratch.write(frame, "bronze", "matches")
    scratch.write(frame.limit(1), "bronze", "matches", mode="append")
    assert scratch.read("bronze", "matches").count() == 3
    scratch.write(frame, "bronze", "matches", mode="overwrite")
    assert scratch.read("bronze", "matches").count() == 2


def test_overwrite_allows_a_schema_change(scratch, spark, frame):
    scratch.write(frame, "bronze", "matches")
    wider = spark.createDataFrame([(1, "alpha", 9.5)], "id int, name string, score double")
    scratch.write(wider, "bronze", "matches", mode="overwrite")
    assert scratch.read("bronze", "matches").columns == ["id", "name", "score"]


def test_register_exposes_a_sql_view(scratch, frame, spark):
    scratch.write(frame, "bronze", "matches")
    assert scratch.register("bronze", "matches") == "bronze_matches"
    assert spark.sql("SELECT COUNT(*) AS rows FROM bronze_matches").first()["rows"] == 2
    assert "bronze_matches" in scratch.registered_views()


def test_reading_or_registering_missing_tables_fails(scratch):
    with pytest.raises(CatalogError, match="does not exist"):
        scratch.read("silver", "deliveries")
    with pytest.raises(CatalogError, match="cannot register missing table"):
        scratch.register("silver", "deliveries")


def test_delete_table_removes_directory_and_view(scratch, frame):
    scratch.write(frame, "bronze", "matches")
    scratch.register("bronze", "matches")
    scratch.delete_table("bronze", "matches")
    assert not scratch.exists("bronze", "matches")
    assert "bronze_matches" not in scratch.registered_views()


def test_invalid_write_mode_is_rejected(scratch, frame):
    with pytest.raises(CatalogError, match="unsupported write mode"):
        scratch.write(frame, "bronze", "matches", mode="upsert")


def test_unity_table_ids_use_the_catalog(base_settings):
    unity = replace(
        base_settings,
        storage=replace(base_settings.storage, backend="unity", catalog="workspace.pipeline_guard"),
    )
    catalog = Catalog(None, unity)  # table_id is pure string formatting
    assert catalog.table_id("gold", "top_scorers") == "workspace.pipeline_guard.gold_top_scorers"
    assert view_name("gold", "top_scorers") == "gold_top_scorers"
