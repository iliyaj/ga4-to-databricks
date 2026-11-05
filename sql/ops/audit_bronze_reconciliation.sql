-- Read-only Bronze reconciliation audit; compare with `audit_source_counts_bq.sql`.
-- Never record credential values or user identifiers beyond what the audit needs.
-- Per-date counts, distinct row hashes, distinct users
SELECT
    event_date
    ,
    COUNT(*)                             AS bronze_rows
    ,
    COUNT(DISTINCT _databricks_row_hash) AS distinct_row_hash
    ,
    COUNT(DISTINCT user_pseudo_id)       AS distinct_users
FROM
    `analytics_dev`.`bronze`.`ga4_events`
GROUP BY
    event_date
ORDER BY
    event_date;
-- Totals for the unchanged-rerun check
SELECT
    COUNT(*)                             AS bronze_rows
    ,
    COUNT(DISTINCT _databricks_row_hash) AS distinct_row_hash
FROM
    `analytics_dev`.`bronze`.`ga4_events`;
-- Same-moment events sharing timestamp, name and bundle sequence; Silver resolves them.
SELECT
    event_timestamp
    ,
    event_name
    ,
    event_bundle_sequence_id
    ,
    COUNT(*) AS rows_in_bronze
FROM
    `analytics_dev`.`bronze`.`ga4_events`
GROUP BY
    1
    ,
    2
    ,
    3
HAVING
    COUNT(*) > 1
ORDER BY
    event_timestamp;
-- Nested payload sample for one source event
-- (compare against the matching BigQuery sample in audit_source_counts_bq.sql)
SELECT
    event_timestamp
    ,
    event_name
    ,
    user_pseudo_id
    ,
    stream_id
    ,
    event_params
    ,
    device
    ,
    geo
    ,
    privacy_info
    ,
    traffic_source
    ,
    collected_traffic_source
    ,
    session_traffic_source_last_click
FROM
    `analytics_dev`.`bronze`.`ga4_events`
WHERE
    user_pseudo_id  = '<sample-user>'
AND event_timestamp = <sample-timestamp>
AND event_name      = '<sample-event>';
-- Provenance manifest for Bronze runs
SELECT
    run_id
    ,
    pipeline_update_id
    ,
    started_at_utc
    ,
    ended_at_utc
    ,
    status
    ,
    destination_table
    ,
    destination_row_count
    ,
    destination_date_counts_json
    ,
    destination_schema_fingerprint
    ,
    notes
FROM
    `analytics_dev`.`ops`.`ingestion_runs`
ORDER BY
    started_at_utc;
-- Schema fingerprint (must equal the recorded one)
SELECT
    SHA2(ARRAY_JOIN(ARRAY_SORT(ARRAY_AGG(CONCAT(column_name, ':', full_data_type))), ','), 256)
FROM
    `analytics_dev`.`information_schema`.`columns`
WHERE
    table_catalog = 'analytics_dev'
AND table_schema  = 'bronze'
AND table_name    = 'ga4_events';