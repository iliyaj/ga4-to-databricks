-- One provenance row per Bronze ingestion run, as the connector has no per-row provenance.
-- Safe to rerun.
CREATE TABLE IF NOT EXISTS analytics_dev.ops.ingestion_runs
    (
        run_id                         STRING NOT NULL COMMENT 'Local run identifier'                     ,
        pipeline_id                    STRING NOT NULL COMMENT 'Lakeflow pipeline id'                     ,
        pipeline_update_id             STRING COMMENT 'Lakeflow update id for the run'                    ,
        connection_name                STRING NOT NULL COMMENT 'UC connection referenced by name'         ,
        property_id                    STRING NOT NULL COMMENT 'GA4 property id'                          ,
        source_catalog                 STRING NOT NULL COMMENT 'GCP project id (BigQuery source_catalog)' ,
        source_schema                  STRING NOT NULL COMMENT 'BigQuery export dataset'                  ,
        source_table_families          STRING NOT NULL COMMENT 'Comma-separated family names, e.g. events',
        requested_window_start         DATE COMMENT 'Bounded replay window start, if any'                 ,
        requested_window_end           DATE COMMENT 'Bounded replay window end, if any'                   ,
        started_at_utc                 TIMESTAMP NOT NULL COMMENT 'Run initiation time (UTC)'             ,
        ended_at_utc                   TIMESTAMP COMMENT 'Run terminal-state time (UTC)'                  ,
        status                         STRING NOT NULL COMMENT 'COMPLETED, FAILED or CANCELED'            ,
        destination_catalog            STRING NOT NULL                                                    ,
        destination_schema             STRING NOT NULL                                                    ,
        destination_table              STRING NOT NULL COMMENT 'Physical Bronze table name'               ,
        destination_row_count          BIGINT COMMENT 'Rows after the run; null when the run failed'      ,
        destination_date_counts_json   STRING COMMENT 'JSON object of event_date to row count'            ,
        destination_schema_fingerprint STRING COMMENT 'SHA-256 of sorted column name:type pairs'          ,
        source_evidence_json           STRING COMMENT 'Filled from audit reconciliation when captured'    ,
        notes                          STRING
    )
COMMENT 'One row per Bronze ingestion run';