-- gold_deliveries_dedup
-- ---------------------
-- Demonstrates the canonical de-duplication pattern on the raw Bronze feed:
--
--   ROW_NUMBER() OVER (
--       PARTITION BY natural_key
--       ORDER BY _ingested_at DESC
--   ) = 1
--
-- The retained row is `load_rank = 1`. `duplicate_count` records how many
-- copies arrived, which makes the injected duplicates visible without keeping
-- them. The result should reconcile exactly to silver_deliveries (one row per
-- match_id, inning, over_no, ball).
--
-- This is a Gold audit table, not an aggregate, so it is intentionally absent
-- from the AI assistant's table allowlist.

WITH ranked AS (
    SELECT
        CAST(match_id AS INT) AS match_id,
        CAST(inning AS INT) AS inning,
        CAST(`over` AS INT) AS over_no,
        CAST(ball AS INT) AS ball,
        batting_team,
        bowling_team,
        batter,
        bowler,
        CAST(batsman_runs AS INT) AS batter_runs,
        CAST(extra_runs AS INT) AS extra_runs,
        CAST(total_runs AS INT) AS total_runs,
        extras_type,
        CAST(is_wicket AS BOOLEAN) AS is_wicket,
        _ingested_at,
        COUNT(*) OVER (
            PARTITION BY match_id, inning, `over`, ball
        ) AS duplicate_count,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, inning, `over`, ball
            ORDER BY _ingested_at DESC
        ) AS load_rank
    FROM bronze_deliveries
)
SELECT
    match_id,
    inning,
    over_no,
    ball,
    batting_team,
    bowling_team,
    batter,
    bowler,
    batter_runs,
    extra_runs,
    total_runs,
    extras_type,
    is_wicket,
    _ingested_at,
    duplicate_count
FROM ranked
WHERE load_rank = 1
ORDER BY match_id, inning, over_no, ball
