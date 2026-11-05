-- Session-grain Gold fact: one row per accepted canonical Silver session.
CREATE TABLE IF NOT EXISTS analytics_dev.gold.fact_sessions
    (
        session_key              STRING NOT NULL COMMENT 'Silver session identity'                                               ,
        session_key_version      INT NOT NULL                                                                                    ,
        session_rule_version     INT NOT NULL                                                                                    ,
        fact_schema_version      INT NOT NULL                                                                                    ,
        property_id              STRING NOT NULL COMMENT 'Scopes page, device and geo dimension joins'                           ,
        stream_id                STRING                                                                                          ,
        user_key                 STRING COMMENT 'Null until a user key rule exists; no raw identifier'                          ,
        session_date             DATE NOT NULL COMMENT 'Property-local Sydney date of session start'                             ,
        session_start_timestamp  TIMESTAMP NOT NULL COMMENT 'UTC start'                                                          ,
        session_end_timestamp    TIMESTAMP NOT NULL COMMENT 'UTC end'                                                            ,
        session_duration_seconds DOUBLE NOT NULL COMMENT 'Elapsed UTC seconds, start to end'                                     ,
        engagement_seconds       DOUBLE NOT NULL COMMENT 'Sum of event engagement contributions; separate from elapsed duration' ,
        date_key                 INT NOT NULL COMMENT 'Session start date; date metrics use this key'                            ,
        landing_page_key         STRING NOT NULL COMMENT 'Unknown member when no eligible event had a page'                      ,
        exit_page_key            STRING NOT NULL                                                                                 ,
        device_key               STRING NOT NULL                                                                                 ,
        geo_key                  STRING NOT NULL                                                                                 ,
        event_count              BIGINT NOT NULL COMMENT 'Eligible events in the session; additive to eligible event totals'     ,
        page_view_count          BIGINT NOT NULL                                                                                 ,
        is_engaged_session       BOOLEAN NOT NULL                                                                                ,
        session_count            BIGINT NOT NULL COMMENT 'Always 1 per canonical Silver session'                                 ,
        CONSTRAINT fact_sessions_pk PRIMARY KEY (session_key) NOT ENFORCED
    )
USING DELTA COMMENT 'Session-grain Gold fact';