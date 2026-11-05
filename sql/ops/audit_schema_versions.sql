-- Read-only audit of recent Bronze schema versions and drift findings.
SELECT
    detection_time_utc
    ,
    run_id
    ,
    baseline_kind
    ,
    observed_schema_hash
    ,
    contract_version
    ,
    compatibility_class
    ,
    compatibility_result
    ,
    field_path
    ,
    observed_type
    ,
    baseline_type
    ,
    detail
FROM
    analytics_dev.ops.schema_versions
ORDER BY
    detection_time_utc DESC
    ,
    field_path NULLS LAST
LIMIT 100;