-- gold_bowler_economy
-- -------------------
-- Grain: one row per (season, bowler), restricted to bowlers who delivered at
-- least 60 balls (`MIN_BALLS`) in that season so that a one-over cameo cannot
-- top the table. `economy_rank` uses RANK() among qualifiers.
--
-- Economy uses the standard convention:
--   runs conceded  = batter runs + wides + no-balls   (byes/leg-byes excluded)
--   balls bowled   = legal deliveries                 (wides/no-balls excluded)
--   economy        = runs conceded * 6 / balls bowled
-- Wickets exclude run outs, which are not credited to the bowler.

WITH deliveries AS (
    SELECT
        m.season,
        d.bowler,
        d.bowling_team AS team,
        d.match_id,
        d.batter_runs,
        d.extra_runs,
        d.extras_type,
        d.is_wicket,
        d.dismissal_kind
    FROM silver_deliveries AS d
    INNER JOIN silver_matches AS m
        ON d.match_id = m.match_id
),
team_appearances AS (
    SELECT
        season,
        bowler,
        team,
        COUNT(*) AS balls
    FROM deliveries
    GROUP BY season, bowler, team
),
preferred_team AS (
    SELECT
        season,
        bowler,
        team,
        ROW_NUMBER() OVER (
            PARTITION BY season, bowler
            ORDER BY balls DESC, team ASC
        ) AS team_rank
    FROM team_appearances
),
season_bowling AS (
    SELECT
        season,
        bowler,
        COUNT(DISTINCT match_id) AS matches_played,
        SUM(
            CASE
                WHEN COALESCE(extras_type, '') NOT IN ('wides', 'noballs')
                    THEN 1 ELSE 0
            END
        ) AS balls_bowled,
        SUM(
            batter_runs
            + CASE WHEN extras_type IN ('wides', 'noballs') THEN extra_runs ELSE 0 END
        ) AS runs_conceded,
        SUM(
            CASE
                WHEN is_wicket
                    AND COALESCE(dismissal_kind, '') NOT IN (
                        'run out', 'retired hurt', 'obstructing the field'
                    )
                    THEN 1 ELSE 0
            END
        ) AS wickets
    FROM deliveries
    GROUP BY season, bowler
),
qualified AS (
    SELECT
        s.season,
        s.bowler,
        t.team,
        s.matches_played,
        s.balls_bowled,
        ROUND(s.balls_bowled / 6.0, 1) AS overs_bowled,
        s.runs_conceded,
        s.wickets,
        ROUND(s.runs_conceded * 6.0 / NULLIF(s.balls_bowled, 0), 2) AS economy,
        CASE
            WHEN s.wickets > 0 THEN ROUND(s.runs_conceded * 1.0 / s.wickets, 2)
            ELSE NULL
        END AS bowling_average,
        CASE
            WHEN s.wickets > 0 THEN ROUND(s.balls_bowled * 1.0 / s.wickets, 2)
            ELSE NULL
        END AS bowling_strike_rate
    FROM season_bowling AS s
    INNER JOIN preferred_team AS t
        ON t.season = s.season
        AND t.bowler = s.bowler
        AND t.team_rank = 1
    WHERE s.balls_bowled >= 60
),
ranked AS (
    SELECT
        *,
        RANK() OVER (
            PARTITION BY season
            ORDER BY economy ASC, bowler ASC
        ) AS economy_rank
    FROM qualified
)
SELECT
    season,
    economy_rank,
    bowler,
    team,
    matches_played,
    balls_bowled,
    overs_bowled,
    runs_conceded,
    wickets,
    economy,
    bowling_average,
    bowling_strike_rate
FROM ranked
ORDER BY season, economy_rank
