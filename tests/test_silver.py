"""Silver transformations: typing, standardisation, de-duplication, contracts."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from pipeline_guard.schemas import SILVER_SCHEMAS
from pipeline_guard.transform.silver import (
    SilverTransformError,
    TeamStandardizer,
    align_to_schema,
    dedupe,
    load_team_mapping,
    transform_deliveries,
    transform_matches,
    transform_players,
)

INGESTED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def teams(settings):
    return TeamStandardizer(load_team_mapping(settings.paths.reference))


def test_alias_mapping_is_case_insensitive_and_keeps_unknowns(teams, spark):
    frame = spark.createDataFrame(
        [("MI",), ("chennai super kings",), ("Unknown XI",), ("   ",)],
        "team string",
    )
    resolved = {
        row["team"]
        for row in frame.select(teams.canonical("team").alias("team")).collect()
    }
    assert resolved == {"Mumbai Indians", "Chennai Super Kings", "Unknown XI", None}


def test_transform_matches_types_and_normalises(teams, spark):
    frame = spark.createDataFrame(
        [
            {
                "id": "1",
                "season": "2018",
                "city": "",
                "date": "2018-04-07",
                "team1": "MI",
                "team2": "CSK",
                "toss_winner": "MI",
                "toss_decision": "BAT",
                "result": "NORMAL",
                "dl_applied": True,
                "winner": "",
                "win_by_runs": "10",
                "win_by_wickets": None,
                "player_of_match": "Tushar Menon",
                "venue": "Wankhede Stadium",
                "umpire1": "U1",
                "umpire2": "U2",
                "umpire3": "",
                "_ingested_at": INGESTED_AT,
            }
        ],
        schema=(
            "id string, season string, city string, date string, team1 string, "
            "team2 string, toss_winner string, toss_decision string, result string, "
            "dl_applied boolean, winner string, win_by_runs string, "
            "win_by_wickets string, player_of_match string, venue string, "
            "umpire1 string, umpire2 string, umpire3 string, _ingested_at timestamp"
        ),
    )
    row = transform_matches(frame, teams).first()
    assert row.match_id == 1
    assert row.season == 2018
    assert row.city is None
    assert row.match_date == date(2018, 4, 7)
    assert (row.team1, row.team2) == ("Mumbai Indians", "Chennai Super Kings")
    assert row.toss_decision == "bat"
    assert row.result == "normal"
    assert row.is_dl_applied is True
    assert row.winner is None
    assert row.win_by_runs == 10
    assert row.win_by_wickets == 0
    # umpire3 is not part of the Silver contract; it is dropped, not renamed.
    assert "umpire3" not in row.asDict()


def test_transform_deliveries_renames_over_and_cleans_extras(teams, spark):
    frame = spark.createDataFrame(
        [
            {
                "match_id": "5",
                "inning": "2",
                "over": "7",
                "ball": "3",
                "batting_team": "RCB",
                "bowling_team": "KKR",
                "batter": "Sanjay Bumrah",
                "bowler": "Imran Khan",
                "non_striker": "Rohit Sharma",
                "batsman_runs": "4",
                "extra_runs": "0",
                "total_runs": "4",
                "extras_type": "",
                "is_wicket": False,
                "dismissal_kind": "",
                "player_dismissed": "",
                "fielder": "   ",
                "_ingested_at": INGESTED_AT,
            }
        ]
    )
    row = transform_deliveries(frame, teams).first()
    assert row.match_id == 5
    assert (row.inning, row.over_no, row.ball) == (2, 7, 3)
    assert row.batting_team == "Royal Challengers Bengaluru"
    assert row.bowling_team == "Kolkata Knight Riders"
    assert row.batter_runs == 4
    assert row.extras_type is None
    assert row.is_wicket is False
    assert row.fielder is None


def test_transform_players_lowercases_roles_and_parses_dates(teams, spark):
    frame = spark.createDataFrame(
        [
            {
                "player_id": "P0001",
                "player_name": "Sanjay Bumrah",
                "team": "MI",
                "role": "ALL-ROUNDER",
                "country": "India",
                "date_of_birth": "1993-06-01",
                "updated_at": "2026-01-01T10:00:00",
                "_ingested_at": INGESTED_AT,
            }
        ]
    )
    row = transform_players(frame, teams).first()
    assert row.player_id == "P0001"
    assert row.team == "Mumbai Indians"
    assert row.role == "all-rounder"
    assert row.date_of_birth == date(1993, 6, 1)
    # Compare against Spark's own parse so the assertion does not hardcode the
    # session timezone (the string carries no offset, so Spark decides).
    expected = spark.sql(
        "SELECT to_timestamp('2026-01-01T10:00:00') AS ts"
    ).first()["ts"]
    assert row.updated_at == expected


def test_dedupe_keeps_the_latest_ingestion(spark):
    frame = spark.createDataFrame(
        [
            (1, "old", datetime(2026, 1, 1, tzinfo=timezone.utc)),
            (1, "new", datetime(2026, 1, 2, tzinfo=timezone.utc)),
            (2, "only", datetime(2026, 1, 1, tzinfo=timezone.utc)),
        ],
        "id int, payload string, _ingested_at timestamp",
    )
    payloads = {row.id: row.payload for row in dedupe(frame, ("id",)).collect()}
    assert payloads == {1: "new", 2: "only"}


def test_align_to_schema_rejects_a_missing_column(spark):
    frame = spark.createDataFrame([(1,)], "id int")
    with pytest.raises(SilverTransformError, match="does not match its Silver schema"):
        align_to_schema(frame, SILVER_SCHEMAS["matches"], "matches")


def test_missing_alias_reference_fails_loudly(tmp_path):
    with pytest.raises(SilverTransformError, match="team alias reference not found"):
        load_team_mapping(tmp_path)


def test_conflicting_alias_rows_are_rejected(tmp_path):
    path = tmp_path / "team_aliases.csv"
    path.write_text(
        "raw_name,canonical_team\nMI,Mumbai Indians\nMI,Chennai Super Kings\n",
        encoding="utf-8",
    )
    with pytest.raises(SilverTransformError, match="maps to both"):
        load_team_mapping(tmp_path)


def test_blank_alias_rows_are_rejected(tmp_path):
    path = tmp_path / "team_aliases.csv"
    path.write_text("raw_name,canonical_team\n,Mumbai Indians\n", encoding="utf-8")
    with pytest.raises(SilverTransformError, match="blank alias row"):
        load_team_mapping(tmp_path)


def test_identity_mappings_are_added_for_canonical_names(tmp_path):
    path = tmp_path / "team_aliases.csv"
    path.write_text("raw_name,canonical_team\nMI,Mumbai Indians\n", encoding="utf-8")
    mapping = load_team_mapping(tmp_path)
    assert mapping["MI"] == "Mumbai Indians"
    assert mapping["MUMBAI INDIANS"] == "Mumbai Indians"
