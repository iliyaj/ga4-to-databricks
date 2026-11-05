-- Silver session entity, rule version 1: one row per user and ga_session_id.
-- Safe to rerun.
CREATE TABLE IF NOT EXISTS analytics_dev.silver.ga4_sessions
    (
        session_key              STRING NOT NULL COMMENT 'SHA-256 scoped session identity'                       ,
        session_key_version      INT NOT NULL                                                                               ,
        session_rule_version     INT NOT NULL COMMENT 'Engaged-session and ordering rule version'                           ,
        schema_version           INT NOT NULL                                                                               ,
        property_id              STRING NOT NULL                                                                            ,
        stream_id                STRING                                                                                     ,
        user_key                 STRING COMMENT 'Website user key; null until a user key rule exists'                      ,
        ga_session_id            BIGINT NOT NULL                                                                            ,
        session_date             DATE NOT NULL COMMENT 'Property-local Sydney date of session start'             ,
        session_start_timestamp  TIMESTAMP NOT NULL COMMENT 'UTC start of the eligible event window'                        ,
        session_end_timestamp    TIMESTAMP NOT NULL COMMENT 'UTC end of the eligible event window'                          ,
        session_duration_seconds DOUBLE NOT NULL COMMENT 'Elapsed UTC seconds, start to end'                                ,
        engagement_seconds       DOUBLE NOT NULL COMMENT 'Sum of engagement_time_msec contributions; 0 when none'           ,
        landing_page             STRING COMMENT 'page_location of the first page-scoped eligible event'                     ,
        exit_page                STRING COMMENT 'page_location of the last page-scoped eligible event'                      ,
        device_category          STRING COMMENT 'First available device observation, whole tuple'                           ,
        device_os                STRING                                                                                     ,
        device_browser           STRING                                                                                     ,
        geo_city                 STRING COMMENT 'First available geo observation, whole tuple'                              ,
        geo_region               STRING                                                                                     ,
        geo_country              STRING                                                                                     ,
        event_count              BIGINT NOT NULL                                                                            ,
        page_view_count          BIGINT NOT NULL                                                                            ,
        is_engaged_session       BOOLEAN NOT NULL COMMENT 'Any eligible event carried session_engaged = 1 (rule version 1)' ,
        CONSTRAINT ga4_sessions_pk PRIMARY KEY (session_key) NOT ENFORCED
    )
USING DELTA COMMENT 'Silver session entity, rule version 1';