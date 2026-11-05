-- Read-only checks for gold.fact_events after publication.
WITH silver AS
     (
         SELECT
             COUNT(*)                  AS row_count
             ,
             COUNT(DISTINCT event_key) AS distinct_event_keys
         FROM
             analytics_dev.silver.ga4_events )
     ,
     gold AS
     (
         SELECT
             COUNT(*)                      AS row_count
             ,
             COUNT(DISTINCT event_key)     AS distinct_event_keys
             ,
             COALESCE(SUM(event_count), 0) AS event_count_total
         FROM
             analytics_dev.gold.fact_events )
SELECT
    silver.row_count                                      AS silver_rows
    ,
    gold.row_count                                        AS gold_rows
    ,
    silver.distinct_event_keys                            AS silver_event_keys
    ,
    gold.distinct_event_keys                              AS gold_event_keys
    ,
    gold.event_count_total
    ,
    silver.row_count = gold.row_count                     AS row_counts_match
    ,
    silver.distinct_event_keys = gold.distinct_event_keys AS event_keys_match
    ,
    gold.row_count = gold.event_count_total               AS additive_count_matches
FROM
    silver
CROSS JOIN
    gold;
SELECT
    'silver_without_gold' AS issue
    ,
    silver.event_key
    ,
    silver.key_version
FROM
    analytics_dev.silver.ga4_events AS silver LEFT ANTI
JOIN
    analytics_dev.gold.fact_events AS gold
ON
    silver.event_key   = gold.event_key
AND silver.key_version = gold.event_key_version

UNION ALL

SELECT
    'gold_without_silver' AS issue
    ,
    gold.event_key
    ,
    gold.event_key_version
FROM
    analytics_dev.gold.fact_events AS gold LEFT ANTI
JOIN
    analytics_dev.silver.ga4_events AS silver
ON
    gold.event_key         = silver.event_key
AND gold.event_key_version = silver.key_version;
WITH dimension_members AS
     (
         SELECT
             'date'                                                               AS dimension
             ,
             TO_JSON(NAMED_STRUCT('key', date_key))                               AS scoped_key
             ,
             TO_JSON(NAMED_STRUCT('unknown', is_unknown, 'full_date', full_date)) AS natural_key
         FROM
             analytics_dev.gold.dim_date

         UNION ALL

         SELECT
             'page'
             ,
             TO_JSON(NAMED_STRUCT('property_id', property_id, 'key', page_key))
             ,
             TO_JSON(NAMED_STRUCT( 'property_id', property_id, 'unknown', is_unknown, 'hostname', page_hostname, 'path', page_path, 'query', page_query ))
         FROM
             analytics_dev.gold.dim_page

         UNION ALL

         SELECT
             'device'
             ,
             TO_JSON(NAMED_STRUCT('property_id', property_id, 'key', device_key))
             ,
             TO_JSON(NAMED_STRUCT( 'property_id', property_id, 'unknown', is_unknown, 'category', device_category, 'os', device_os, 'browser', device_browser ))
         FROM
             analytics_dev.gold.dim_device

         UNION ALL

         SELECT
             'geo'
             ,
             TO_JSON(NAMED_STRUCT('property_id', property_id, 'key', geo_key))
             ,
             TO_JSON(NAMED_STRUCT( 'property_id', property_id, 'unknown', is_unknown, 'city', geo_city, 'region', geo_region, 'country', geo_country ))
         FROM
             analytics_dev.gold.dim_geo )
     ,
     duplicates AS
     (
         SELECT
             dimension
             ,
             'surrogate_key' AS issue
             ,
             scoped_key      AS key_value
             ,
             COUNT(*)        AS member_count
         FROM
             dimension_members
         GROUP BY
             dimension
             ,
             scoped_key
         HAVING
             COUNT(*) > 1

         UNION ALL

         SELECT
             dimension
             ,
             'natural_key'
             ,
             natural_key
             ,
             COUNT(*)
         FROM
             dimension_members
         GROUP BY
             dimension
             ,
             natural_key
         HAVING
             COUNT(*) > 1 )
SELECT
    *
FROM
    duplicates
ORDER BY
    dimension
    ,
    issue
    ,
    key_value;
SELECT
    COUNT(*) AS unknown_date_members
FROM
    analytics_dev.gold.dim_date
WHERE
    is_unknown
HAVING
    COUNT(*) <> 1;
SELECT
    'page' AS dimension
    ,
    properties.property_id
FROM
    (
        SELECT DISTINCT
            property_id
        FROM
            analytics_dev.gold.fact_events) AS properties
LEFT JOIN
    analytics_dev.gold.dim_page AS members
ON
    properties.property_id = members.property_id
AND members.is_unknown
WHERE
    members.page_key IS NULL

UNION ALL

SELECT
    'device'
    ,
    properties.property_id
FROM
    (
        SELECT DISTINCT
            property_id
        FROM
            analytics_dev.gold.fact_events) AS properties
LEFT JOIN
    analytics_dev.gold.dim_device AS members
ON
    properties.property_id = members.property_id
AND members.is_unknown
WHERE
    members.device_key IS NULL

UNION ALL

SELECT
    'geo'
    ,
    properties.property_id
FROM
    (
        SELECT DISTINCT
            property_id
        FROM
            analytics_dev.gold.fact_events) AS properties
LEFT JOIN
    analytics_dev.gold.dim_geo AS members
ON
    properties.property_id = members.property_id
AND members.is_unknown
WHERE
    members.geo_key IS NULL;
SELECT
    COUNT(*)                                AS joined_rows
    ,
    (
        SELECT
            COUNT(*)
        FROM
            analytics_dev.gold.fact_events) AS fact_rows
    ,
    COUNT(DISTINCT fact.event_key)          AS distinct_fact_events
    ,
    SUM(
        CASE
            WHEN
                dim_date.date_key IS NULL
            THEN 1
            ELSE 0
        END)                                AS missing_date_members
    ,
    SUM(
        CASE
            WHEN
                dim_page.page_key IS NULL
            THEN 1
            ELSE 0
        END)                                AS missing_page_members
    ,
    SUM(
        CASE
            WHEN
                dim_device.device_key IS NULL
            THEN 1
            ELSE 0
        END)                                AS missing_device_members
    ,
    SUM(
        CASE
            WHEN
                dim_geo.geo_key IS NULL
            THEN 1
            ELSE 0
        END)                                AS missing_geo_members
FROM
    analytics_dev.gold.fact_events AS fact
LEFT JOIN
    analytics_dev.gold.dim_date AS dim_date
ON
    fact.date_key = dim_date.date_key
LEFT JOIN
    analytics_dev.gold.dim_page AS dim_page
ON
    fact.property_id = dim_page.property_id
AND fact.page_key    = dim_page.page_key
LEFT JOIN
    analytics_dev.gold.dim_device AS dim_device
ON
    fact.property_id = dim_device.property_id
AND fact.device_key  = dim_device.device_key
LEFT JOIN
    analytics_dev.gold.dim_geo AS dim_geo
ON
    fact.property_id = dim_geo.property_id
AND fact.geo_key     = dim_geo.geo_key;
SELECT
    event_key
    ,
    event_key_version
    ,
    COUNT(*) AS fact_rows
FROM
    analytics_dev.gold.fact_events
GROUP BY
    event_key
    ,
    event_key_version
HAVING
    COUNT(*) > 1;
SELECT
    event_key
    ,
    event_key_version
    ,
    event_count
FROM
    analytics_dev.gold.fact_events
WHERE
    event_count <> 1;
SELECT
    event_key
    ,
    event_key_version
FROM
    analytics_dev.gold.fact_events
WHERE
    user_key    = ''
OR  session_key = '';
SELECT
    'orphan_session_key' AS issue
    ,
    fact.event_key
FROM
    analytics_dev.gold.fact_events AS fact LEFT ANTI
JOIN
    analytics_dev.gold.fact_sessions AS sessions
ON
    fact.session_key = sessions.session_key
WHERE
    fact.session_key IS NOT NULL;
SELECT
    fact.session_key
    ,
    COUNT(*) AS joined_rows
FROM
    analytics_dev.gold.fact_events AS fact
WHERE
    fact.session_key IS NOT NULL
GROUP BY
    fact.session_key
ORDER BY
    fact.session_key;