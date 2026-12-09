-- gold_top_scorers
-- -----------------
-- Grain: one row per (season, batter), limited to the top 10 run scorers of
-- each season. `season_rank` is a ROW_NUMBER() over runs, so the leading
-- scorer of a season is always `season_rank = 1`.
--
-- Team resolution: a player can represent more than one franchise in a season,
-- so the team is the one they batted for most often (a second window function)
-- rather than an arbitrary row.
--
-- Balls faced excludes wides (they are not faced) but includes no-balls.
-- Dismissals are credited only when this batter was the player dismissed.

WITH batting AS (
    SELECT
        m.season,
        d.batter,
        d.batting_team AS team,
        d.match_id,
        d.batter_runs,
        d.extras_type,
        d.is_wicket,
        d.player_dismissed
    FROM silver_deliveries AS d
    INNER JOIN silver_matches AS m
        ON d.match_id = m.match_id
),
team_appearances AS (
    SELECT
        season,
        batter,
        team,
        COUNT(*) AS balls
    FROM batting
    GROUP BY season, batter, team
),
preferred_team AS (
    SELECT
        season,
        batter,
        team,
        ROW_NUMBER() OVER (
            PARTITION BY season, batter
            ORDER BY balls DESC, team ASC
        ) AS team_rank
    FROM team_appearances
),
season_batting AS (
    SELECT
        season,
        batter,
        COUNT(DISTINCT match_id) AS matches_played,
        SUM(
            CASE WHEN COALESCE(extras_type, '') <> 'wides' THEN 1 ELSE 0 END
        ) AS balls_faced,
        SUM(batter_runs) AS runs,
        SUM(CASE WHEN batter_runs = 4 THEN 1 ELSE 0 END) AS fours,
        SUM(CASE WHEN batter_runs = 6 THEN 1 ELSE 0 END) AS sixes,
        SUM(
            CASE WHEN is_wicket AND player_dismissed = batter THEN 1 ELSE 0 END
        ) AS dismissals
    FROM batting
    GROUP BY season, batter
),
metrics AS (
    SELECT
        s.season,
        s.batter,
        t.team,
        s.matches_played,
        s.balls_faced,
        s.runs,
        s.fours,
        s.sixes,
        s.dismissals,
        ROUND(s.runs * 100.0 / NULLIF(s.balls_faced, 0), 2) AS strike_rate,
        CASE
            WHEN s.dismissals > 0 THEN ROUND(s.runs * 1.0 / s.dismissals, 2)
            ELSE NULL
        END AS batting_average
    FROM season_batting AS s
    INNER JOIN preferred_team AS t
        ON t.season = s.season
        AND t.batter = s.batter
        AND t.team_rank = 1
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY season
            ORDER BY runs DESC, batter ASC
        ) AS season_rank
    FROM metrics
)
SELECT
    season,
    season_rank,
    batter,
    team,
    matches_played,
    balls_faced,
    runs,
    fours,
    sixes,
    dismissals,
    strike_rate,
    batting_average
FROM ranked
WHERE season_rank <= 10
ORDER BY season, season_rank
