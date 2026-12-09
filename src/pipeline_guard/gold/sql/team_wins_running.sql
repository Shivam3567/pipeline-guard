-- gold_team_wins_running
-- -----------------------
-- Grain: one row per team per match. Each match contributes two rows (one per
-- participant), which makes this a convenient table for "wins over time"
-- questions rather than a single wide row per fixture.
--
-- `cumulative_wins` is a running SUM() window over the team's matches in
-- chronological order. `cumulative_matches` is the same window with COUNT(*),
-- so the percentage is calculated without a self-join.
--
-- Ties and no-results are retained: they count as matches played but not wins.
-- `team_match_no` gives a deterministic sequence per team even when two
-- fixtures share a date.

WITH participants AS (
    SELECT
        match_id,
        season,
        match_date,
        team1 AS team,
        team2 AS opponent,
        result,
        winner
    FROM silver_matches
    UNION ALL
    SELECT
        match_id,
        season,
        match_date,
        team2 AS team,
        team1 AS opponent,
        result,
        winner
    FROM silver_matches
),
outcomes AS (
    SELECT
        match_id,
        season,
        match_date,
        team,
        opponent,
        result,
        CASE
            WHEN result = 'no result' THEN 'no_result'
            WHEN result = 'tie' THEN 'tie'
            WHEN winner = team THEN 'won'
            ELSE 'lost'
        END AS outcome,
        CASE WHEN winner = team THEN 1 ELSE 0 END AS is_win
    FROM participants
),
ordered AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY team
            ORDER BY match_date ASC, match_id ASC
        ) AS team_match_no
    FROM outcomes
),
running AS (
    SELECT
        *,
        SUM(is_win) OVER (
            PARTITION BY team
            ORDER BY match_date ASC, match_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_wins,
        COUNT(*) OVER (
            PARTITION BY team
            ORDER BY match_date ASC, match_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_matches
    FROM ordered
)
SELECT
    team,
    season,
    match_date,
    match_id,
    opponent,
    outcome,
    is_win,
    team_match_no,
    cumulative_wins,
    cumulative_matches,
    ROUND(cumulative_wins * 100.0 / NULLIF(cumulative_matches, 0), 2)
        AS cumulative_win_pct
FROM running
ORDER BY team, match_date, match_id
