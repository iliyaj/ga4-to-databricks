-- Event-grain Gold fact: one row per canonical Silver event.
CREATE TABLE IF NOT EXISTS analytics_dev.gold.fact_events
    (
        event_key           STRING NOT NULL COMMENT 'Canonical Silver event identity'               ,
        event_key_version   INT NOT NULL                                                            ,
        fact_schema_version INT NOT NULL                                                            ,
        property_id         STRING NOT NULL COMMENT 'Scopes page, device and geo dimension joins'   ,
        stream_id           STRING                                                                  ,
        event_date          DATE COMMENT 'Property-local date from Silver; Australia/Sydney'        ,
        event_timestamp     TIMESTAMP COMMENT 'UTC event time'                                      ,
        event_name          STRING NOT NULL                                                         ,
        user_key            STRING COMMENT 'Nullable website identity key; no raw identifier'       ,
        session_key         STRING COMMENT 'Nullable until the Silver session contract is available',
        date_key            INT NOT NULL                                                            ,
        page_key            STRING NOT NULL                                                         ,
        device_key          STRING NOT NULL                                                         ,
        geo_key             STRING NOT NULL                                                         ,
        engagement_seconds  DOUBLE COMMENT 'Event engagement_time_msec divided by 1000'             ,
        event_count         BIGINT NOT NULL COMMENT 'Always 1 per canonical Silver event'           ,
        CONSTRAINT fact_events_pk PRIMARY KEY (event_key, event_key_version) NOT ENFORCED
    )
USING DELTA COMMENT 'Canonical event-grain Gold fact';