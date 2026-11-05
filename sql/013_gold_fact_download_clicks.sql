-- Download-click Gold fact: one row per accepted Silver download click.
CREATE TABLE IF NOT EXISTS analytics_dev.gold.fact_download_clicks
    (
        event_key                   STRING NOT NULL COMMENT 'Canonical Silver event identity'                     ,
        property_id                 STRING NOT NULL                                                               ,
        event_date                  DATE NOT NULL COMMENT 'Property-local click date; not the session start date' ,
        event_timestamp             TIMESTAMP NOT NULL COMMENT 'UTC click time'                                   ,
        click_type                  STRING NOT NULL COMMENT 'cta (to /downloads/) or installer (file link)'       ,
        session_key                 STRING COMMENT 'Nullable; clicks without a session still count as clicks'     ,
        date_key                    INT NOT NULL                                                                  ,
        origin_page_key             STRING NOT NULL COMMENT 'gold.dim_page member of the page clicked on'         ,
        destination_url             STRING NOT NULL COMMENT 'Sanitized link destination'                          ,
        asset_key                   STRING COMMENT 'Installer file name; null when not an installer or unmatched' ,
        file_name                   STRING                                                                        ,
        file_extension              STRING                                                                        ,
        target_os                   STRING COMMENT 'From the file name, never the visitor device'                 ,
        architecture                STRING                                                                        ,
        app_version                 STRING                                                                        ,
        classification_rule_version INT NOT NULL                                                                  ,
        classification_status       STRING NOT NULL                                                               ,
        download_click_count        BIGINT NOT NULL COMMENT 'Always 1'                                            ,
        CONSTRAINT fact_download_clicks_pk PRIMARY KEY (event_key) NOT ENFORCED
    )
USING DELTA COMMENT 'Website download-click fact; counts intent, not completed downloads or installs';