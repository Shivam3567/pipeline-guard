"""Deterministic synthetic data generator tests (no Spark)."""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta, timezone

import pytest

from pipeline_guard.schemas import (
    DELIVERIES_SOURCE_COLUMNS,
    MATCHES_SOURCE_COLUMNS,
    VALID_PLAYER_ROLES,
)


@pytest.fixture(scope="module")
def gen():
    import importlib.util
    import sys
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "scripts" / "generate_sample_data.py"
    spec = importlib.util.spec_from_file_location("generate_sample_data", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["generate_sample_data"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dataset(gen, base_settings):
    options = gen.GeneratorOptions(
        seed=11,
        seasons=(2022,),
        matches_per_season=12,
        alias_probability=0.5,
        duplicate_matches=2,
        duplicate_deliveries=3,
    )
    aliases = gen.load_aliases(base_settings.paths.reference)
    rosters = gen.build_players(random.Random(options.seed + 1))
    matches, deliveries, _ = gen.build_dataset(options, aliases, rosters)
    return options, aliases, rosters, matches, deliveries


def test_parse_seasons_supports_ranges_and_lists(gen):
    assert gen.parse_seasons("2022-2025") == (2022, 2023, 2024, 2025)
    assert gen.parse_seasons("2019,2021") == (2019, 2021)


def test_alias_reference_covers_every_team(gen, base_settings):
    aliases = gen.load_aliases(base_settings.paths.reference)
    assert set(aliases) == set(gen.TEAM_META)
    for canonical, spellings in aliases.items():
        assert canonical in spellings
        assert all(spelling.strip() for spelling in spellings)


def test_player_rosters_are_complete_and_have_stale_records(dataset, gen):
    _, _, rosters, _, _ = dataset
    players = [player for roster in rosters.values() for player in roster]
    assert len(players) == 140
    assert len({player["player_id"] for player in players}) == 140
    assert len({player["player_name"] for player in players}) == 140
    assert {player["role"] for player in players} <= set(VALID_PLAYER_ROLES)
    assert all(player["country"] for player in players)

    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
    stale = [
        player
        for player in players
        if datetime.fromisoformat(player["updated_at"]) < cutoff
    ]
    # Two stale records per franchise is the deliberate freshness signal.
    assert len(stale) == 20


def test_dataset_is_deterministic(gen, dataset):
    options, aliases, rosters, matches, deliveries = dataset
    again_matches, again_deliveries, _ = gen.build_dataset(
        options, aliases, rosters
    )
    assert again_matches == matches
    assert again_deliveries == deliveries


def test_duplicates_are_injected_at_the_configured_count(dataset, gen):
    options, aliases, rosters, matches, deliveries = dataset
    base_options = gen.GeneratorOptions(
        seed=options.seed,
        seasons=options.seasons,
        matches_per_season=options.matches_per_season,
        alias_probability=options.alias_probability,
        duplicate_matches=0,
        duplicate_deliveries=0,
    )
    base_matches, base_deliveries, _ = gen.build_dataset(base_options, aliases, rosters)
    assert len(matches) == len(base_matches) + options.duplicate_matches
    assert len(deliveries) == len(base_deliveries) + options.duplicate_deliveries
    assert len({match["id"] for match in matches}) == len(matches) - options.duplicate_matches
    keys = ("match_id", "inning", "over", "ball")
    distinct = {tuple(row[key] for key in keys) for row in deliveries}
    assert len(distinct) == len(deliveries) - options.duplicate_deliveries


def test_aliases_appear_when_enabled(dataset, gen):
    options, aliases, rosters, _, _ = dataset
    canonical = set(gen.TEAM_META)
    matches, _, _ = gen.build_dataset(options, aliases, rosters)
    assert any(match["team1"] not in canonical for match in matches)


def test_every_delivery_row_is_internally_consistent(dataset):
    _, _, _, matches, deliveries = dataset
    assert {row["match_id"] for row in deliveries} <= {match["id"] for match in matches}
    for row in deliveries[:500]:
        assert 1 <= row["inning"] <= 2
        assert 1 <= row["over"] <= 20
        assert row["ball"] >= 1
        assert row["total_runs"] == row["batsman_runs"] + row["extra_runs"]
        assert row["batsman_runs"] >= 0
        assert row["extra_runs"] >= 0


def test_season_team_expansion_is_regenerated(gen):
    assert len(gen.SEASON_TEAMS[2018]) == 8
    assert len(gen.SEASON_TEAMS[2022]) == 10
    assert set(gen.SEASON_TEAMS[2022]) > set(gen.SEASON_TEAMS[2018])


def test_writers_emit_csv_and_json(gen, dataset, tmp_path):
    _, _, rosters, matches, deliveries = dataset
    csv_path = tmp_path / "matches.csv"
    json_path = tmp_path / "players.json"
    gen.write_csv(csv_path, matches, MATCHES_SOURCE_COLUMNS)
    gen.write_csv(tmp_path / "deliveries.csv", deliveries, DELIVERIES_SOURCE_COLUMNS)
    gen.write_json(json_path, rosters)

    with csv_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        assert tuple(reader.fieldnames) == MATCHES_SOURCE_COLUMNS
        assert len(list(reader)) == len(matches)

    players = json.loads(json_path.read_text(encoding="utf-8"))
    assert len(players) == 140
    assert players == sorted(players, key=lambda player: player["player_id"])


def test_simulate_innings_respects_run_identity(gen):
    rng = random.Random(3)
    rosters = gen.build_players(random.Random(4))
    rows, runs, wickets = gen.simulate_innings(
        rng, 1, 1, "Mumbai Indians", "Chennai Super Kings", rosters,
        "Mumbai Indians", "Chennai Super Kings",
    )
    assert rows
    assert runs == sum(row["total_runs"] for row in rows)
    assert wickets <= 10
    assert all(row["inning"] == 1 for row in rows)
