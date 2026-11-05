CREATE SCHEMA IF NOT EXISTS analytics_dev.restricted_staging COMMENT 'Restricted source snapshots for GA4 replay';
CREATE TABLE IF NOT EXISTS analytics_dev.restricted_staging.ga4_replay_rows
    (
        replay_id   STRING NOT NULL,
        property_id STRING NOT NULL,
        event_date  DATE NOT NULL  ,
        row_ordinal BIGINT NOT NULL,
        row_hash    STRING NOT NULL,
        row_json    STRING NOT NULL
    )
COMMENT 'Immutable source snapshot rows for bounded GA4 replay';
CREATE TABLE IF NOT EXISTS analytics_dev.ops.replay_manifest
    (
        replay_id                  STRING NOT NULL   ,
        property_id                STRING NOT NULL   ,
        start_date                 DATE NOT NULL     ,
        end_date                   DATE NOT NULL     ,
        reason                     STRING NOT NULL   ,
        status                     STRING NOT NULL   ,
        started_at_utc             TIMESTAMP NOT NULL,
        completed_at_utc           TIMESTAMP         ,
        source_snapshot_json       STRING NOT NULL   ,
        estimated_bytes            BIGINT NOT NULL   ,
        source_row_count           BIGINT NOT NULL   ,
        prior_row_count            BIGINT NOT NULL   ,
        affected_event_keys_json   STRING NOT NULL   ,
        affected_session_keys_json STRING NOT NULL
    )
COMMENT 'One completed row activates all dates in a source snapshot';
CREATE TABLE IF NOT EXISTS analytics_dev.ops.replay_lock
    (
        property_id     STRING NOT NULL,
        replay_id       STRING         ,
        acquired_at_utc TIMESTAMP
    )
COMMENT 'One preinitialized row per property serializes replay writers';
CREATE TABLE IF NOT EXISTS analytics_dev.ops.source_missing_checks
    (
        property_id     STRING NOT NULL   ,
        source_dataset  STRING NOT NULL   ,
        event_date      DATE NOT NULL     ,
        check_id        STRING NOT NULL   ,
        run_id          STRING NOT NULL   ,
        status          STRING NOT NULL   ,
        checked_at_utc  TIMESTAMP NOT NULL,
        resolved_at_utc TIMESTAMP
    )
COMMENT 'Distinct missing-export attempts and later source resolution';