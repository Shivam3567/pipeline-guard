"""Generate a deterministic, IPL-shaped dataset (matches.csv, deliveries.csv, players.json).

Why synthetic data?
-------------------
The Kaggle IPL dataset cannot be committed (licence + size). This generator
reproduces its shape faithfully enough to exercise every part of the pipeline:

* 8 seasons (2018-2025) with the real 8->10 team expansion in 2022
* ball-by-ball deliveries with extras, wickets, strike rotation and chases
* deliberate warts the pipeline must handle:
    - duplicate match and delivery rows              -> Silver de-duplication
    - mixed team aliases ("MI", "RCB", ...)          -> Silver standardisation
    - NULLs in optional columns (city, winner, ...)  -> completeness checks
    - stale player records                            -> freshness check
* deterministic for a given --seed, so tests and demos are reproducible

Swapping in real Kaggle files
-----------------------------
Drop ``matches.csv`` and ``deliveries.csv`` into ``data/landing/`` and run
``scripts/csv_to_parquet.py``; the schemas in ``pipeline_guard.schemas`` match
the Kaggle column names, so nothing else changes.

Usage::

    python scripts/generate_sample_data.py
    python scripts/generate_sample_data.py --seed 7 --seasons 2022-2025
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from itertools import combinations
from pathlib import Path

from pipeline_guard.config import load_settings
from pipeline_guard.logging_utils import configure_logging, get_logger
from pipeline_guard.schemas import DELIVERIES_SOURCE_COLUMNS, MATCHES_SOURCE_COLUMNS

logger = get_logger("generate_sample_data")

# --------------------------------------------------------------------------- #
# Domain reference
# --------------------------------------------------------------------------- #
TEAM_META: dict[str, dict[str, str]] = {
    "Mumbai Indians": {"city": "Mumbai", "venue": "Wankhede Stadium"},
    "Chennai Super Kings": {"city": "Chennai", "venue": "M. A. Chidambaram Stadium"},
    "Royal Challengers Bengaluru": {"city": "Bengaluru", "venue": "M. Chinnaswamy Stadium"},
    "Kolkata Knight Riders": {"city": "Kolkata", "venue": "Eden Gardens"},
    "Delhi Capitals": {"city": "Delhi", "venue": "Arun Jaitley Stadium"},
    "Rajasthan Royals": {"city": "Jaipur", "venue": "Sawai Mansingh Stadium"},
    "Sunrisers Hyderabad": {"city": "Hyderabad", "venue": "Rajiv Gandhi International Stadium"},
    "Punjab Kings": {"city": "Mohali", "venue": "Punjab Cricket Association Stadium"},
    "Gujarat Titans": {"city": "Ahmedabad", "venue": "Narendra Modi Stadium"},
    "Lucknow Super Giants": {"city": "Lucknow", "venue": "Ekana Cricket Stadium"},
}

EIGHT_TEAMS = list(TEAM_META)[:8]
TEN_TEAMS = list(TEAM_META)

SEASON_TEAMS: dict[int, list[str]] = {
    2018: EIGHT_TEAMS,
    2019: EIGHT_TEAMS,
    2020: EIGHT_TEAMS,
    2021: EIGHT_TEAMS,
    2022: TEN_TEAMS,
    2023: TEN_TEAMS,
    2024: TEN_TEAMS,
    2025: TEN_TEAMS,
}

FIRST_NAMES = (
    "Arjun", "Rohan", "Karan", "Vikram", "Aditya", "Rahul", "Siddharth", "Nikhil",
    "Manish", "Pranav", "Yash", "Ishan", "Dev", "Aryan", "Kabir", "Varun", "Sanjay",
    "Harsh", "Ankit", "Rohit", "Suresh", "Deepak", "Mohit", "Tushar", "Jaydev",
    "Lachlan", "Josh", "Trent", "Kane", "Mitchell", "Quinton", "Kagiso", "Imran",
    "Rashid", "Mujeeb", "Daryl", "Glenn", "Marcus", "Ben", "Sam", "Ollie", "Liam",
)
LAST_NAMES = (
    "Sharma", "Kohli", "Iyer", "Patel", "Singh", "Nair", "Menon", "Reddy", "Kumar",
    "Joshi", "Chahal", "Bumrah", "Siraj", "Gill", "Rana", "Pandey", "Yadav", "Rao",
    "Shah", "Khan", "Bhatia", "Deshmukh", "Kulkarni", "Mishra", "Verma", "Naik",
    "Cummins", "Warner", "Boult", "Williamson", "Starc", "de Kock", "Rabada",
    "Ashwin", "Afridi", "Maxwell", "Maxy", "Smith", "Curran", "Root", "Livingstone",
)

ROLE_PLAN = (
    ["batter"] * 5
    + ["all-rounder"] * 3
    + ["bowler"] * 4
    + ["wicketkeeper"] * 2
)

UMPIRES = (
    "Nitin Menon", "Anil Chaudhary", "KN Ananthapadmanabhan", "Chris Gaffaney",
    "Virender Sharma", "Jayaraman Madanagopal", "Richard Illingworth", "Nikhil Patwardhan",
    "Akshay Totre", "Rohan Pandit", "Michael Gough", "Ulhas Gandhe",
)

COUNTRIES = (
    ["India"] * 14
    + ["Australia", "England", "South Africa", "New Zealand", "West Indies", "Afghanistan", "Sri Lanka"]
)

DISMISSALS = (
    ["caught"] * 55
    + ["bowled"] * 20
    + ["lbw"] * 10
    + ["run out"] * 8
    + ["stumped"] * 5
    + ["caught and bowled"] * 2
)

# Batter outcome distribution mirrors T20 scoring: dots and singles dominate.
BATTER_RUNS = [0] * 45 + [1] * 30 + [2] * 10 + [3] * 3 + [4] * 9 + [6] * 3


@dataclass(frozen=True)
class GeneratorOptions:
    seed: int
    seasons: tuple[int, ...]
    matches_per_season: int
    alias_probability: float
    duplicate_matches: int
    duplicate_deliveries: int


# --------------------------------------------------------------------------- #
# Players
# --------------------------------------------------------------------------- #
def load_aliases(reference_dir: Path) -> dict[str, list[str]]:
    """Read team_aliases.csv into ``canonical -> [raw spellings]``.

    The same file drives Silver standardisation, so the generator can only ever
    emit spellings the transformation knows how to normalise.
    """
    path = reference_dir / "team_aliases.csv"
    if not path.is_file():
        raise FileNotFoundError(f"missing team alias reference: {path}")
    aliases: dict[str, list[str]] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            aliases.setdefault(row["canonical_team"].strip(), []).append(row["raw_name"].strip())
    unknown = sorted(set(aliases) - set(TEAM_META))
    if unknown:
        raise ValueError(f"team_aliases.csv has teams unknown to the generator: {unknown}")
    return aliases


def build_players(rng: random.Random) -> dict[str, list[dict]]:
    """Create 14 players per franchise with unique names and plausible attributes."""
    used_names: set[str] = set()
    rosters: dict[str, list[dict]] = {}
    player_number = 1
    now = datetime.now(timezone.utc).replace(microsecond=0)

    for team in TEN_TEAMS:
        players: list[dict] = []
        for role in ROLE_PLAN:
            while True:
                name = f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}"
                if name not in used_names:
                    used_names.add(name)
                    break
            dob = date(1987, 1, 1) + timedelta(days=rng.randint(0, 16 * 365))
            updated = now - timedelta(hours=rng.randint(1, 20))
            players.append(
                {
                    "player_id": f"P{player_number:04d}",
                    "player_name": name,
                    "team": team,
                    "role": role,
                    "country": rng.choice(COUNTRIES),
                    "date_of_birth": dob.isoformat(),
                    "updated_at": updated.isoformat(),
                }
            )
            player_number += 1
        # Two records are intentionally stale so the freshness check has signal.
        players[3]["updated_at"] = (now - timedelta(days=45)).isoformat()
        players[9]["updated_at"] = (now - timedelta(days=60)).isoformat()
        rosters[team] = players
    return rosters


# --------------------------------------------------------------------------- #
# Ball-by-ball simulation
# --------------------------------------------------------------------------- #
def _pick_display(rng: random.Random, team: str, aliases: dict[str, list[str]], p: float) -> str:
    """Return the canonical name or one of its real-world aliases."""
    if rng.random() < p:
        return rng.choice(aliases[team])
    return team


def simulate_innings(
    rng: random.Random,
    match_id: int,
    inning: int,
    batting_team: str,
    bowling_team: str,
    rosters: dict[str, list[dict]],
    display_batting: str,
    display_bowling: str,
    target: int | None = None,
) -> tuple[list[dict], int, int]:
    """Simulate one innings; return (delivery rows, runs scored, wickets lost)."""
    batters = rosters[batting_team]
    bowlers = [p for p in rosters[bowling_team] if p["role"] in {"bowler", "all-rounder"}][:5]
    if not bowlers:  # defensive: every roster has bowlers, but never index an empty list
        bowlers = rosters[bowling_team][:5]

    striker, non_striker, next_batter = 0, 1, 2
    runs = wickets = 0
    rows: list[dict] = []

    def add_row(
        over_no: int,
        ball_no: int,
        bowler: dict,
        batter_runs: int,
        extra_runs: int,
        extras_type: str,
        is_wicket: int,
        dismissal_kind: str,
        player_dismissed: str,
        fielder: str,
    ) -> None:
        rows.append(
            {
                "match_id": match_id,
                "inning": inning,
                "batting_team": display_batting,
                "bowling_team": display_bowling,
                "over": over_no,
                "ball": ball_no,
                "batter": batters[striker]["player_name"],
                "bowler": bowler["player_name"],
                "non_striker": batters[non_striker]["player_name"],
                "batsman_runs": batter_runs,
                "extra_runs": extra_runs,
                "total_runs": batter_runs + extra_runs,
                "extras_type": extras_type,
                "is_wicket": is_wicket,
                "dismissal_kind": dismissal_kind,
                "player_dismissed": player_dismissed,
                "fielder": fielder,
            }
        )

    for over_no in range(1, 21):
        bowler = bowlers[(over_no - 1) % len(bowlers)]
        legal_balls = 0
        delivery_no = 0
        while legal_balls < 6:
            delivery_no += 1
            roll = rng.random()

            # --- extras ---------------------------------------------------- #
            if roll < 0.035:  # wide: one run, not a legal ball
                runs += 1
                add_row(over_no, delivery_no, bowler, 0, 1, "wides", 0, "", "", "")
                continue
            if roll < 0.05:  # no-ball: one run, not a legal ball
                runs += 1
                add_row(over_no, delivery_no, bowler, 0, 1, "noballs", 0, "", "", "")
                continue

            legal_balls += 1
            batter_runs = rng.choice(BATTER_RUNS)
            extra_runs, extras_type = 0, ""
            if rng.random() < 0.015:  # byes / leg byes are legal deliveries
                extra_runs = rng.randint(1, 2)
                extras_type = rng.choice(["byes", "legbyes"])
                batter_runs = 0

            is_wicket = 0
            dismissal_kind = ""
            player_dismissed = ""
            fielder = ""
            if rng.random() < 0.05 and wickets < 10:
                is_wicket = 1
                dismissal_kind = rng.choice(DISMISSALS)
                player_dismissed = batters[striker]["player_name"]
                if dismissal_kind in {"caught", "run out", "stumped"}:
                    fielder = rng.choice(rosters[bowling_team])["player_name"]

            add_row(
                over_no,
                delivery_no,
                bowler,
                batter_runs,
                extra_runs,
                extras_type,
                is_wicket,
                dismissal_kind,
                player_dismissed,
                fielder,
            )

            runs += batter_runs + extra_runs

            if is_wicket:
                wickets += 1
                if wickets >= 10:
                    break
                striker = next_batter
                next_batter += 1
                if striker >= len(batters):
                    break
            elif batter_runs % 2 == 1:
                striker, non_striker = non_striker, striker

            if target is not None and runs > target:
                break

        if wickets >= 10 or (target is not None and runs > target):
            break
        striker, non_striker = non_striker, striker  # over change swaps ends
        if striker >= len(batters):
            break

    return rows, runs, wickets


# --------------------------------------------------------------------------- #
# Matches
# --------------------------------------------------------------------------- #
def build_dataset(options: GeneratorOptions, aliases: dict[str, list[str]], rosters: dict[str, list[dict]]):
    rng = random.Random(options.seed)
    matches: list[dict] = []
    deliveries: list[dict] = []
    match_id = 0

    for season in options.seasons:
        teams = SEASON_TEAMS[season]
        season_matches = options.matches_per_season or (60 if len(teams) == 8 else 74)
        pairs = list(combinations(teams, 2))
        schedule: list[tuple[str, str]] = []
        while len(schedule) < season_matches:
            shuffled = pairs[:]
            rng.shuffle(shuffled)
            schedule.extend(shuffled)
        schedule = schedule[:season_matches]
        season_start = date(season, 3, 22)

        for index, (team_a, team_b) in enumerate(schedule):
            match_id += 1
            home, away = (team_a, team_b) if index % 2 == 0 else (team_b, team_a)
            match_date = season_start + timedelta(days=index // 2)

            toss_winner = rng.choice([home, away])
            toss_decision = "bat" if rng.random() < 0.6 else "field"
            first_batting = toss_winner if toss_decision == "bat" else (away if toss_winner == home else home)
            second_batting = away if first_batting == home else home

            first_display = _pick_display(rng, first_batting, aliases, options.alias_probability)
            second_display = _pick_display(rng, second_batting, aliases, options.alias_probability)

            innings_one, score_one, wickets_one = simulate_innings(
                rng, match_id, 1, first_batting, second_batting, rosters, first_display, second_display
            )
            innings_two, score_two, wickets_two = simulate_innings(
                rng, match_id, 2, second_batting, first_batting, rosters,
                second_display, first_display, target=score_one,
            )
            deliveries.extend(innings_one)
            deliveries.extend(innings_two)

            is_no_result = rng.random() < 0.03
            if is_no_result:
                result, winner, win_by_runs, win_by_wickets = "no result", "", 0, 0
            elif score_two > score_one:
                result, winner = "normal", second_batting
                win_by_runs, win_by_wickets = 0, max(1, 10 - wickets_two)
            elif score_one > score_two:
                result, winner = "normal", first_batting
                win_by_runs, win_by_wickets = score_one - score_two, 0
            else:
                result, winner, win_by_runs, win_by_wickets = "tie", "", 0, 0

            venue_team = home if rng.random() < 0.85 else rng.choice(teams)
            city = TEAM_META[venue_team]["city"] if rng.random() > 0.05 else ""
            potm_pool = rosters[winner] if winner else rosters[home]

            matches.append(
                {
                    "id": match_id,
                    "season": season,
                    "city": city,
                    "date": match_date.isoformat(),
                    "team1": _pick_display(rng, home, aliases, options.alias_probability),
                    "team2": _pick_display(rng, away, aliases, options.alias_probability),
                    "toss_winner": _pick_display(rng, toss_winner, aliases, options.alias_probability),
                    "toss_decision": toss_decision,
                    "result": result,
                    "dl_applied": 1 if rng.random() < 0.06 else 0,
                    "winner": _pick_display(rng, winner, aliases, options.alias_probability) if winner else "",
                    "win_by_runs": win_by_runs,
                    "win_by_wickets": win_by_wickets,
                    "player_of_match": rng.choice(potm_pool)["player_name"],
                    "venue": TEAM_META[venue_team]["venue"],
                    "umpire1": rng.choice(UMPIRES),
                    "umpire2": rng.choice(UMPIRES),
                    "umpire3": "" if rng.random() < 0.85 else rng.choice(UMPIRES),
                }
            )

    # --- deliberate duplicates (Silver must collapse these) ----------------- #
    for _ in range(options.duplicate_matches):
        matches.append(dict(rng.choice(matches)))
    for _ in range(options.duplicate_deliveries):
        deliveries.append(dict(rng.choice(deliveries)))

    return matches, deliveries, rosters


# --------------------------------------------------------------------------- #
# Writers
# --------------------------------------------------------------------------- #
def write_csv(path: Path, rows: list[dict], columns: tuple[str, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(columns), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    logger.info("wrote %s rows=%d columns=%d", path, len(rows), len(columns))


def write_json(path: Path, players: dict[str, list[dict]]) -> None:
    rows = sorted((p for roster in players.values() for p in roster), key=lambda p: p["player_id"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2), encoding="utf-8")
    logger.info("wrote %s players=%d", path, len(rows))


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def parse_seasons(value: str) -> tuple[int, ...]:
    """Accept ``2022-2025`` or a comma list like ``2018,2020,2022``."""
    if "-" in value and "," not in value:
        start, end = (int(part) for part in value.split("-", 1))
        return tuple(range(start, end + 1))
    return tuple(int(part) for part in value.split(",") if part.strip())


def main(argv: list[str] | None = None) -> int:
    settings = load_settings()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--seasons", default="2018-2025", help="e.g. 2022-2025 or 2019,2021")
    parser.add_argument(
        "--matches-per-season",
        type=int,
        default=0,
        help="0 = auto (60 for 8-team seasons, 74 for 10-team seasons)",
    )
    parser.add_argument("--alias-probability", type=float, default=0.18)
    parser.add_argument("--duplicate-matches", type=int, default=2)
    parser.add_argument("--duplicate-deliveries", type=int, default=15)
    parser.add_argument("--landing-dir", default=None, help="override landing directory")
    args = parser.parse_args(argv)

    configure_logging(settings=settings)
    seasons = parse_seasons(args.seasons)
    if not set(seasons).issubset(SEASON_TEAMS):
        raise SystemExit(f"supported seasons: {sorted(SEASON_TEAMS)}")

    options = GeneratorOptions(
        seed=args.seed,
        seasons=seasons,
        matches_per_season=max(0, args.matches_per_season),
        alias_probability=args.alias_probability,
        duplicate_matches=args.duplicate_matches,
        duplicate_deliveries=args.duplicate_deliveries,
    )

    aliases = load_aliases(settings.paths.reference)
    rosters = build_players(random.Random(options.seed + 1))
    matches, deliveries, _ = build_dataset(options, aliases, rosters)

    landing = Path(args.landing_dir) if args.landing_dir else settings.paths.landing
    write_csv(landing / "matches.csv", matches, MATCHES_SOURCE_COLUMNS)
    write_csv(landing / "deliveries.csv", deliveries, DELIVERIES_SOURCE_COLUMNS)
    write_json(landing / "players.json", rosters)

    alias_share = sum(
        1 for row in matches if row["team1"] not in TEAM_META
    ) / max(1, len(matches))
    print(
        f"\nGenerated {len(matches):,} matches, {len(deliveries):,} deliveries, "
        f"{sum(len(r) for r in rosters.values())} players "
        f"({alias_share:.0%} of matches start with an aliased team name)"
    )
    print(f"Duplicates injected: matches={options.duplicate_matches}, "
          f"deliveries={options.duplicate_deliveries}")
    print(f"Landing directory: {landing}")
    print("Next: python scripts/csv_to_parquet.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())
