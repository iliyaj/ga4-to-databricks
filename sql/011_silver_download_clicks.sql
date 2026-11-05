CREATE TABLE IF NOT EXISTS analytics_dev.silver.ga4_download_clicks
    (
        event_key                   STRING COMMENT 'Canonical Silver event key' ,
        property_id                 STRING                                      ,
        event_date                  DATE                                        ,
        event_timestamp             TIMESTAMP                                   ,
        user_key                    STRING                                      ,
        session_key                 STRING                                      ,
        origin_page                 STRING                                      ,
        destination_url             STRING                                      ,
        asset_key                   STRING                                      ,
        file_name                   STRING                                      ,
        file_extension              STRING                                      ,
        target_os                   STRING                                      ,
        architecture                STRING                                      ,
        version                     STRING                                      ,
        classification_rule_version INT                                         ,
        classification_status       STRING                                      ,
        metadata_source             STRING
    )
COMMENT 'Website download-intent clicks, one row per accepted canonical event';