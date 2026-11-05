-- Canonical Silver events and a lossless copy of every event parameter.
-- Matches the live schema; safe to rerun.
CREATE TABLE IF NOT EXISTS analytics_dev.silver.ga4_events
    (
        event_key                STRING COMMENT 'Canonical event identity (key version 1)' ,
        key_version              INT                                                       ,
        schema_version           INT                                                       ,
        property_id              STRING                                                    ,
        stream_id                STRING                                                    ,
        event_date               DATE COMMENT 'Property-local Sydney date'      ,
        event_timestamp          TIMESTAMP COMMENT 'UTC event time'                        ,
        event_timestamp_micros   BIGINT                                                    ,
        event_name               STRING                                                    ,
        user_pseudo_id           STRING COMMENT 'Restricted Silver identity column'        ,
        user_id                  STRING COMMENT 'Restricted Silver identity column'        ,
        user_key                 STRING COMMENT 'Always null; no user key rule yet'        ,
        session_key              STRING COMMENT 'SHA-256 scoped session identity'          ,
        ga_session_id            BIGINT                                                    ,
        ga_session_number        BIGINT                                                    ,
        page_location            STRING COMMENT 'Sanitized URL, sanitizer version 1'       ,
        page_title               STRING                                                    ,
        page_referrer            STRING COMMENT 'Sanitized URL, sanitizer version 1'       ,
        link_url                 STRING COMMENT 'Sanitized URL, sanitizer version 1'       ,
        file_name                STRING                                                    ,
        file_extension           STRING                                                    ,
        engagement_time_msec     BIGINT                                                    ,
        device_category          STRING                                                    ,
        device_os                STRING                                                    ,
        device_browser           STRING                                                    ,
        geo_city                 STRING                                                    ,
        geo_region               STRING                                                    ,
        geo_country              STRING                                                    ,
        platform                 STRING                                                    ,
        collision_status         STRING                                                    ,
        event_ordinal            INT                                                       ,
        duplicate_rows_collapsed INT                                                       ,
        identity_available       BOOLEAN                                                   ,
        url_sanitizer_version    INT
    )
COMMENT 'Canonical Silver events, one row per event_key';
CREATE TABLE IF NOT EXISTS analytics_dev.silver.ga4_event_params
    (
        event_key     STRING COMMENT 'References silver.ga4_events'                   ,
        event_date    DATE                                                            ,
        param_ordinal INT COMMENT '1-based position in the source event_params array' ,
        param_name    STRING                                                          ,
        string_value  STRING                                                          ,
        int_value     BIGINT                                                          ,
        float_value   DOUBLE                                                          ,
        double_value  DOUBLE
    )
COMMENT 'Lossless typed copy of every parameter occurrence';