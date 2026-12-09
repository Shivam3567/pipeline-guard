-- gold_season_summary
-- -------------------
-- Grain: one row per season. This is the broadest table in the AI allowlist
-- and supports questions such as:
--   * How many matches were played in 2022?
--   * Which season had the most sixes?
--   * What was the average score per match in 2024?
--   * Who won the most matches in 2019?
--
-- `champion_team` is the team with the most wins in the season, selected with
-- ROW_NUMBER(). Ties in wins are broken alphabetically so the output is stable.

WITH match_totals AS (
    SELECT
        season,
        COUNT(*) AS matches_played,
        SUM(CASE WHEN result = 'no result' THEN 1 ELSE 0 END) AS no_result_matches,
        SUM(CASE WHEN result = 'tie' THEN 1 ELSE 0 END) AS tie_matches
    FROM silver_matches
    GROUP BY season
),
teams_per_season AS (
    SELECT
        season,
        COUNT(DISTINCT team) AS teams
    FROM (
        SELECT season, team1 AS team FROM silver_matches
        UNION ALL
        SELECT season, team2 AS team FROM silver_matches
    ) AS participants
    GROUP BY season
),
batting_totals AS (
    SELECT
        m.season,
        SUM(d.total_runs) AS total_runs,
        SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS total_wickets,
        SUM(CASE WHEN d.batter_runs = 4 THEN 1 ELSE 0 END) AS fours,
        SUM(CASE WHEN d.batter_runs = 6 THEN 1 ELSE 0 END) AS sixes
    FROM silver_deliveries AS d
    INNER JOIN silver_matches AS m
        ON d.match_id = m.match_id
    GROUP BY m.season
),
team_wins AS (
    SELECT
        season,
        winner AS team,
        COUNT(*) AS wins
    FROM silver_matches
    WHERE winner IS NOT NULL
    GROUP BY season, winner
),
ranked_wins AS (
    SELECT
        season,
        team,
        wins,
        ROW_NUMBER() OVER (
            PARTITION BY season
            ORDER BY wins DESC, team ASC
        ) AS team_rank
    FROM team_wins
)
SELECT
    m.season,
    t.teams,
    m.matches_played,
    m.matches_played - m.no_result_matches AS completed_matches,
    m.no_result_matches,
    m.tie_matches,
    b.total_runs,
    b.total_wickets,
    b.fours,
    b.sixes,
    ROUND(b.total_runs * 1.0 / NULLIF(m.matches_played, 0), 2) AS runs_per_match,
    ROUND(b.total_runs * 1.0 / NULLIF(b.total_wickets, 0), 2) AS runs_per_wicket,
    r.team AS champion_team,
    r.wins AS champion_wins
FROM match_totals AS m
INNER JOIN teams_per_season AS t
    ON t.season = m.season
INNER JOIN batting_totals AS b
    ON b.season = m.season
LEFT JOIN ranked_wins AS r
    ON r.season = m.season
    AND r.team_rank = 1
ORDER BY m.season
