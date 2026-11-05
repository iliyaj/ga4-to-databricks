-- Creates the dev pipeline catalog and its layer schemas; safe to rerun.
-- The workspace default catalog holds no pipeline state.
CREATE CATALOG
IF NOT EXISTS analytics_dev COMMENT 'GA4 pipeline catalog, dev environment';
    CREATE SCHEMA IF NOT EXISTS analytics_dev.bronze COMMENT 'Connector-managed raw GA4 landing; append-only, not writable';
    CREATE SCHEMA IF NOT EXISTS analytics_dev.silver COMMENT 'Canonical deduplicated GA4 events, sessions and attribution';
    CREATE SCHEMA IF NOT EXISTS analytics_dev.gold COMMENT 'Conformed dimensions and facts for BI serving';
    CREATE SCHEMA IF NOT EXISTS analytics_dev.bi COMMENT 'Governed BI views; the only read path for Superset';
    CREATE SCHEMA IF NOT EXISTS analytics_dev.ops COMMENT 'Ingestion provenance, manifests and operational audit data';