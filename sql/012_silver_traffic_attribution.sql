-- Session traffic attribution, one row per Silver session; safe to rerun.
CREATE TABLE IF NOT EXISTS analytics_dev.silver.ga4_traffic_attribution
    (
        session_key                   STRING NOT NULL COMMENT 'Joins silver.ga4_sessions one-to-one'               ,
        property_id                   STRING NOT NULL                                                              ,
        session_date                  DATE NOT NULL COMMENT 'Property-local Sydney date of session start'          ,
        attribution_rule_version      INT NOT NULL COMMENT 'config/attribution_rules.yaml version'                 ,
        attribution_method            STRING NOT NULL COMMENT 'Which precedence step selected the session source'  ,
        session_source                STRING NOT NULL                                                              ,
        session_medium                STRING NOT NULL                                                              ,
        session_campaign              STRING                                                                       ,
        session_default_channel_group STRING COMMENT 'GA4 channel group, only when exported cross-channel'         ,
        referrer_host                 STRING COMMENT 'External referrer host of the entry event; no path or query' ,
        first_user_source             STRING COMMENT 'traffic_source: how the user was first acquired'             ,
        first_user_medium             STRING                                                                       ,
        first_user_campaign           STRING                                                                       ,
        collected_source              STRING COMMENT 'collected_traffic_source on the entry event'                 ,
        collected_medium              STRING                                                                       ,
        collected_campaign            STRING                                                                       ,
        has_gclid                     BOOLEAN NOT NULL COMMENT 'Click ID present; the ID itself is never stored'   ,
        has_dclid                     BOOLEAN NOT NULL                                                             ,
        has_srsltid                   BOOLEAN NOT NULL                                                             ,
        has_export_attribution        BOOLEAN NOT NULL                                                             ,
        has_first_user_attribution    BOOLEAN NOT NULL                                                             ,
        CONSTRAINT ga4_traffic_attribution_pk PRIMARY KEY (session_key) NOT ENFORCED
    )
USING DELTA COMMENT 'Silver session traffic attribution, rule version 1';