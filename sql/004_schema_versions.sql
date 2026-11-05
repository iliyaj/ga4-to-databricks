-- One row per new Bronze schema version plus one per drift finding.
-- Identical reruns insert nothing.
CREATE TABLE IF NOT EXISTS analytics_dev.ops.schema_versions
    (
        schema_version_id    STRING NOT NULL COMMENT 'Detection batch identifier'                            ,
        run_id               STRING COMMENT 'ops.ingestion_runs run id; null for manual checks'              ,
        pipeline_update_id   STRING COMMENT 'Lakeflow update id for the run'                                 ,
        destination_catalog  STRING NOT NULL                                                                 ,
        destination_schema   STRING NOT NULL                                                                 ,
        destination_table    STRING NOT NULL COMMENT 'Physical Bronze table name'                            ,
        source_family        STRING NOT NULL COMMENT 'Table family, e.g. events'                             ,
        source_date_min      DATE COMMENT 'Earliest event_date covered by the run'                           ,
        source_date_max      DATE COMMENT 'Latest event_date covered by the run'                             ,
        detection_time_utc   TIMESTAMP NOT NULL                                                              ,
        contract_version     INT NOT NULL COMMENT 'Version of the Bronze contract module used'               ,
        observed_schema_hash STRING NOT NULL COMMENT 'SHA-256 of sorted column name:type pairs'              ,
        baseline_schema_hash STRING COMMENT 'Previously observed hash, when compared run over run'           ,
        baseline_kind        STRING NOT NULL COMMENT 'contract (first observation) or previous_run'          ,
        observed_fields_json STRING NOT NULL COMMENT 'Column name to full type map for the next comparison'  ,
        field_path           STRING COMMENT 'Drift field path; null on the observation row'                  ,
        observed_type        STRING COMMENT 'Observed type at the field path'                                ,
        baseline_type        STRING COMMENT 'Contract or previous type at the field path'                    ,
        compatibility_class  STRING NOT NULL COMMENT 'schema_version, additive_field, missing_field, removed_field, renamed_field, type_change, parameter_set_change',
        compatibility_result STRING NOT NULL COMMENT 'compatible, non_structural or incompatible'            ,
        detail               STRING
    )
COMMENT 'One observation per new Bronze schema version plus drift findings';
