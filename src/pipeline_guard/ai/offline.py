"""Credential-free fallback "provider".

``offline`` is deliberately **not** a language model. It is a small, fully
deterministic intent matcher that maps the question shapes used by the demo and
the evaluation to hand-written Spark SQL. It exists so that:

* ``pytest`` and CI can exercise the assistant end to end without an API key;
* an air-gapped reviewer can reproduce the demo;
* the evaluation harness, guardrails and execution path are testable before a
  single token is spent.

It refuses questions it was not taught instead of guessing, and the README says
plainly that hosted-model accuracy must be measured with ``LLM_PROVIDER=groq``.
"""

from __future__ import annotations

import csv
import re
from pathlib import Path

from ..config import Settings
from .providers import ProviderError


class OfflineUnsupportedError(ProviderError):
    """Raised when the offline matcher does not recognise a question."""


_TEAM_CACHE: dict[Path, tuple[str, ...]] = {}


def _known_teams(reference_dir: Path) -> tuple[str, ...]:
    """All canonical and alias spellings, longest first."""
    if reference_dir in _TEAM_CACHE:
        return _TEAM_CACHE[reference_dir]
    path = reference_dir / "team_aliases.csv"
    names: set[str] = set()
    if path.is_file():
        with path.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                for key in ("canonical_team", "raw_name"):
                    value = (row.get(key) or "").strip()
                    if value:
                        names.add(value)
    ordered = tuple(sorted(names, key=len, reverse=True))
    _TEAM_CACHE[reference_dir] = ordered
    return ordered


def _find_team(question: str, reference_dir: Path) -> str | None:
    lowered = question.lower()
    for name in _known_teams(reference_dir):
        pattern = rf"(?<![a-z0-9]){re.escape(name.lower())}(?![a-z0-9])"
        if re.search(pattern, lowered):
            # Return the canonical spelling for aliases.
            return _canonical_for(name, reference_dir)
    return None


def _canonical_for(name: str, reference_dir: Path) -> str:
    path = reference_dir / "team_aliases.csv"
    if not path.is_file():
        return name
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if (row.get("raw_name") or "").strip().lower() == name.lower():
                return (row.get("canonical_team") or name).strip()
    return name


def _season(question: str) -> int | None:
    match = re.search(r"\b(20\d{2})\b", question)
    return int(match.group(1)) if match else None


def _top_n(question: str) -> int:
    match = re.search(r"\btop\s+(\d+)\b", question.lower())
    return max(1, min(int(match.group(1)), 100)) if match else 1


def _quote(value: str) -> str:
    return value.replace("'", "''")


class OfflineSqlGenerator:
    """Deterministic question -> SQL matcher for the supported demo questions."""

    name = "offline"
    supports_repair = False

    def __init__(self, settings: Settings) -> None:
        self.reference_dir = settings.paths.reference

    def generate(self, system: str, user: str) -> str:
        question = user.strip()
        if not question:
            raise OfflineUnsupportedError("empty question")
        sql = self._match(question)
        if sql is None:
            raise OfflineUnsupportedError(
                "the offline provider only understands run scorer, economy, "
                "wicket, team-win and season-summary questions. "
                "Set LLM_PROVIDER=groq (and GROQ_API_KEY) for free-form questions."
            )
        return sql

    # ------------------------------------------------------------------ #
    # Intent routing (order matters)
    # ------------------------------------------------------------------ #
    def _match(self, question: str) -> str | None:
        q = question.lower()
        season = _season(question)

        if "champion" in q and any(word in q for word in ("list", "all ", "each", "from ")):
            return (
                "SELECT season, champion_team, champion_wins\n"
                "FROM gold_season_summary\n"
                "ORDER BY season"
            )

        team = _find_team(question, self.reference_dir)
        if team is not None:
            if season is None:
                return None
            if "percent" in q or "win rate" in q:
                return (
                    "SELECT ROUND(SUM(is_win) * 100.0 / COUNT(*), 2) AS win_pct\n"
                    "FROM gold_team_wins_running\n"
                    f"WHERE team = '{_quote(team)}' AND season = {season}"
                )
            if "win" in q:
                return (
                    "SELECT COUNT(*) AS wins\n"
                    "FROM gold_team_wins_running\n"
                    f"WHERE team = '{_quote(team)}' AND season = {season} "
                    "AND outcome = 'won'"
                )
            return (
                "SELECT COUNT(*) AS matches_played\n"
                "FROM gold_team_wins_running\n"
                f"WHERE team = '{_quote(team)}' AND season = {season}"
            )

        if "champion" in q or "most wins" in q:
            if season is None:
                return None
            return (
                "SELECT season, champion_team, champion_wins\n"
                "FROM gold_season_summary\n"
                f"WHERE season = {season}"
            )

        if "wicket" in q and any(word in q for word in ("most", "leading", "top")):
            if season is None:
                return None
            return (
                "SELECT bowler, team, wickets\n"
                "FROM gold_bowler_economy\n"
                f"WHERE season = {season}\n"
                "ORDER BY wickets DESC, economy ASC, bowler ASC\n"
                f"LIMIT {_top_n(question)}"
            )

        if "economy" in q:
            if season is None:
                return None
            return (
                "SELECT economy_rank, bowler, team, economy\n"
                "FROM gold_bowler_economy\n"
                f"WHERE season = {season} AND economy_rank <= {_top_n(question)}\n"
                "ORDER BY economy_rank"
            )

        if "scorer" in q or "most runs" in q or re.search(r"top\s+\d+\s+.*runs", q):
            if season is None:
                return None
            return (
                "SELECT season_rank, batter, team, runs\n"
                "FROM gold_top_scorers\n"
                f"WHERE season = {season} AND season_rank <= {_top_n(question)}\n"
                "ORDER BY season_rank"
            )

        if "sixes" in q:
            if "which season" in q or "most" in q:
                return (
                    "SELECT season, sixes\n"
                    "FROM gold_season_summary\n"
                    "ORDER BY sixes DESC, season ASC\n"
                    "LIMIT 1"
                )
            if season is None:
                return None
            return f"SELECT sixes FROM gold_season_summary WHERE season = {season}"

        if "runs per match" in q or "average" in q:
            if "which season" in q or "highest" in q:
                return (
                    "SELECT season, runs_per_match\n"
                    "FROM gold_season_summary\n"
                    "ORDER BY runs_per_match DESC, season ASC\n"
                    "LIMIT 1"
                )
            if season is None:
                return None
            return (
                f"SELECT runs_per_match FROM gold_season_summary WHERE season = {season}"
            )

        if "total" in q and "runs" in q or "runs scored" in q or "runs were scored" in q:
            if season is None:
                return None
            return f"SELECT total_runs FROM gold_season_summary WHERE season = {season}"

        if "no result" in q or "no-result" in q:
            if season is None:
                return None
            return (
                f"SELECT no_result_matches FROM gold_season_summary WHERE season = {season}"
            )

        if "teams" in q:
            if season is None:
                return None
            return f"SELECT teams FROM gold_season_summary WHERE season = {season}"

        if "matches" in q:
            if season is None:
                return None
            return (
                f"SELECT matches_played FROM gold_season_summary WHERE season = {season}"
            )

        return None
