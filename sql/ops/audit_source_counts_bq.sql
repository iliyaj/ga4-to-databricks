-- Read-only BigQuery source counts: `bq query --use_legacy_sql=false < <this file>`.
-- Compare with `audit_bronze_reconciliation.sql`; user identifiers stay in the output only.
-- Per-date source row counts and stored bytes
SELECT
    table_id
    ,
    row_count
    ,
    size_bytes
FROM
    `your-gcp-project`.`analytics_123456789`.__TABLES__
WHERE
    table_id LIKE 'events_%'
ORDER BY
    table_id;
-- Source total across daily tables
SELECT
    SUM(row_count) AS source_rows_total
FROM
    `your-gcp-project`.`analytics_123456789`.__TABLES__
WHERE
    table_id LIKE 'events_%';
-- Nested payload sample; fill in the same user, timestamp and event as the Bronze audit.
SELECT
    event_timestamp
    ,
    event_name
    ,
    user_pseudo_id
    ,
    user_id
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
    session_traffic_source
FROM
    `your-gcp-project`.`analytics_123456789`.events_YYYYMMDD
WHERE
    user_pseudo_id  = '<sample-user>'
AND event_timestamp = <sample-timestamp>
AND event_name      = '<sample-event>';