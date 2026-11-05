-- Conformed Gold dimensions; rebuilds overwrite attributes while surrogate keys stay stable.
-- Safe to rerun.
CREATE TABLE IF NOT EXISTS analytics_dev.gold.dim_date
    (
        date_key     INT NOT NULL COMMENT 'YYYYMMDD surrogate key, -1 = unknown member',
        full_date    DATE COMMENT 'Null on the unknown member'                   ,
        year         INT                                                          ,
        quarter      INT                                                          ,
        month        INT                                                          ,
        month_name   STRING                                                       ,
        iso_week     INT COMMENT 'ISO 8601 week number'                           ,
        day_of_month INT                                                          ,
        day_of_week  INT COMMENT 'ISO weekday, Monday = 1'                        ,
        day_name     STRING                                                       ,
        is_weekend   BOOLEAN                                                      ,
        is_unknown   BOOLEAN NOT NULL
    )
COMMENT 'Conformed calendar dates in property reporting years';

CREATE TABLE IF NOT EXISTS analytics_dev.gold.dim_page
    (
        page_key      STRING NOT NULL COMMENT 'SHA-256 scoped surrogate, unknown = literal string unknown',
        property_id   STRING NOT NULL COMMENT 'Key scope'                  ,
        page_hostname STRING COMMENT 'Lowercase, www. stripped, no port'    ,
        page_path     STRING COMMENT 'Trailing slashes removed, otherwise verbatim',
        page_query    STRING COMMENT 'Verbatim from the sanitized URL'      ,
        page_title    STRING COMMENT 'Type-1, deterministic tie-break'      ,
        key_version   INT NOT NULL                                          ,
        is_unknown    BOOLEAN NOT NULL
    )
COMMENT 'One member per normalized page hostname, path and query';

CREATE TABLE IF NOT EXISTS analytics_dev.gold.dim_device
    (
        device_key      STRING NOT NULL COMMENT 'SHA-256 scoped surrogate, unknown = literal string unknown',
        property_id     STRING NOT NULL COMMENT 'Key scope'                ,
        device_category STRING                                             ,
        device_os       STRING                                             ,
        device_browser  STRING                                             ,
        key_version     INT NOT NULL                                        ,
        is_unknown      BOOLEAN NOT NULL
    )
COMMENT 'One member per device category, OS and browser tuple';

CREATE TABLE IF NOT EXISTS analytics_dev.gold.dim_geo
    (
        geo_key      STRING NOT NULL COMMENT 'SHA-256 scoped surrogate, unknown = literal string unknown',
        property_id  STRING NOT NULL COMMENT 'Key scope'                   ,
        geo_city     STRING                                                ,
        geo_region   STRING                                                ,
        geo_country  STRING                                                ,
        key_version  INT NOT NULL                                           ,
        is_unknown   BOOLEAN NOT NULL
    )
COMMENT 'One member per approved coarse geography tuple';
