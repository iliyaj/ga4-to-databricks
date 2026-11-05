-- Read-only checks for gold.fact_sessions after publication.
WITH silver AS
     (
         SELECT
             COUNT(*)                          AS row_count
             ,
             COUNT(DISTINCT session_key)       AS distinct_session_keys
             ,
             COALESCE(SUM(event_count), 0)     AS silver_event_total
             ,
             COALESCE(SUM(page_view_count), 0) AS silver_page_view_total
         FROM
             analytics_dev.silver.ga4_sessions )
     ,
     gold AS
     (
         SELECT
             COUNT(*)                          AS row_count
             ,
             COUNT(DISTINCT session_key)       AS distinct_session_keys
             ,
             COALESCE(SUM(session_count), 0)   AS session_count_total
             ,
             COALESCE(SUM(event_count), 0)     AS gold_event_total
             ,
             COALESCE(SUM(page_view_count), 0) AS gold_page_view_total
             ,
             COALESCE(SUM(
                 CASE
                     WHEN
                         is_engaged_session
                     THEN 1
                     ELSE 0
                 END), 0)                      AS engaged_sessions
         FROM
             analytics_dev.gold.fact_sessions )
SELECT
    silver.row_count                                          AS silver_sessions
    ,
    gold.row_count                                            AS gold_sessions
    ,
    silver.distinct_session_keys                              AS silver_session_keys
    ,
    gold.distinct_session_keys                                AS gold_session_keys
    ,
    silver.silver_event_total                                 AS silver_event_total
    ,
    gold.gold_event_total                                     AS gold_event_total
    ,
    gold.session_count_total
    ,
    silver.row_count = gold.row_count                         AS row_counts_match
    ,
    silver.distinct_session_keys = gold.distinct_session_keys AS session_keys_match
    ,
    gold.row_count = gold.session_count_total                 AS additive_session_count_matches
    ,
    silver.silver_event_total = gold.gold_event_total         AS event_totals_match
FROM
    silver
CROSS JOIN
    gold;
SELECT
    'silver_without_gold' AS issue
    ,
    silver.session_key
FROM
    analytics_dev.silver.ga4_sessions AS silver LEFT ANTI
JOIN
    analytics_dev.gold.fact_sessions AS gold
ON
    silver.session_key = gold.session_key

UNION ALL

SELECT
    'gold_without_silver' AS issue
    ,
    gold.session_key
FROM
    analytics_dev.gold.fact_sessions AS gold LEFT ANTI
JOIN
    analytics_dev.silver.ga4_sessions AS silver
ON
    gold.session_key = silver.session_key;
SELECT
    COUNT(*)                                  AS keyed_event_facts
    ,
    (
        SELECT
            COALESCE(SUM(event_count), 0)
        FROM
            analytics_dev.gold.fact_sessions) AS session_event_total
    ,
    COUNT(*) =
    (
        SELECT
            COALESCE(SUM(event_count), 0)
        FROM
            analytics_dev.gold.fact_sessions) AS event_session_coverage_matches
FROM
    analytics_dev.gold.fact_events
WHERE
    session_key IS NOT NULL;
SELECT
    'event_orphan_session_key' AS issue
    ,
    fact.event_key
FROM
    analytics_dev.gold.fact_events AS fact LEFT ANTI
JOIN
    analytics_dev.gold.fact_sessions AS session_fact
ON
    fact.session_key = session_fact.session_key
WHERE
    fact.session_key IS NOT NULL

UNION ALL

SELECT
    'event_missing_session_key' AS issue
    ,
    fact.event_key
FROM
    analytics_dev.gold.fact_events AS fact LEFT ANTI
JOIN
    analytics_dev.silver.ga4_sessions AS silver_session
ON
    fact.event_key IN
    (
        SELECT
            event_key
        FROM
            analytics_dev.silver.ga4_events AS silver_event
        WHERE
            silver_event.session_key IS NOT NULL)
WHERE
    fact.session_key IS NULL;
SELECT
    fact.session_key
    ,
    fact.event_count            AS session_fact_event_count
    ,
    COUNT(event_fact.event_key) AS joined_event_rows
FROM
    analytics_dev.gold.fact_sessions AS fact
LEFT JOIN
    analytics_dev.gold.fact_events AS event_fact
ON
    fact.session_key = event_fact.session_key
GROUP BY
    fact.session_key
    ,
    fact.event_count
HAVING
    fact.event_count <> COUNT(event_fact.event_key);
SELECT
    session_key
    ,
    session_key_version
    ,
    COUNT(*) AS fact_rows
FROM
    analytics_dev.gold.fact_sessions
GROUP BY
    session_key
    ,
    session_key_version
HAVING
    COUNT(*) > 1;
SELECT
    session_key
    ,
    session_count
FROM
    analytics_dev.gold.fact_sessions
WHERE
    session_count <> 1;
SELECT
    session_key
    ,
    session_key_version
FROM
    analytics_dev.gold.fact_sessions
WHERE
    user_key = '';
SELECT
    event_key
FROM
    analytics_dev.silver.ga4_events
WHERE
    session_key = '';