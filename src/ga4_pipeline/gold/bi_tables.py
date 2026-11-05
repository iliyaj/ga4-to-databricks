"""Column contracts and Gold aggregation queries for BI release tables."""

from __future__ import annotations

from dataclasses import dataclass

RELEASE_KEY = (("release_id", "string"), ("property_id", "string"), ("report_date", "date"))
RELEASE_FILTER = "WHERE release_id = :release_id AND property_id = :property_id"
DATE_SCOPE = "BETWEEN CAST(:start_date AS DATE) AND CAST(:end_date AS DATE)"

EVENT_COLUMNS = (*RELEASE_KEY, ("event_name", "string"), ("event_count", "bigint"))
SESSION_COLUMNS = (
    *RELEASE_KEY,
    ("sessions", "bigint"),
    ("engaged_sessions", "bigint"),
    ("page_views", "bigint"),
)
ACQUISITION_COLUMNS = (
    *RELEASE_KEY,
    ("session_source", "string"),
    ("session_medium", "string"),
    ("session_campaign", "string"),
    ("session_default_channel_group", "string"),
    ("landing_page_host", "string"),
    ("landing_page_path", "string"),
    ("sessions", "bigint"),
    ("engaged_sessions", "bigint"),
    ("page_views", "bigint"),
    ("installer_click_sessions", "bigint"),
    ("cta_click_sessions", "bigint"),
)
CLICK_COLUMNS = (
    *RELEASE_KEY,
    ("click_type", "string"),
    ("landing_page_host", "string"),
    ("landing_page_path", "string"),
    ("click_page_path", "string"),
    ("asset_file", "string"),
    ("platform", "string"),
    ("architecture", "string"),
    ("app_version", "string"),
    ("clicks", "bigint"),
)
POINTER_COLUMNS = (("property_id", "string"), ("release_id", "string"), ("published_at", "timestamp"))
MANIFEST_COLUMNS = (
    ("release_id", "string"),
    ("property_id", "string"),
    ("start_date", "date"),
    ("end_date", "date"),
    ("event_rows", "bigint"),
    ("session_rows", "bigint"),
    ("event_count", "bigint"),
    ("session_count", "bigint"),
    ("published_at", "timestamp"),
)


@dataclass(frozen=True)
class BiTable:
    """One release table: its columns, its view, the total checked against Gold and its Gold query."""

    name: str
    view: str
    columns: tuple[tuple[str, str], ...]
    total: str
    gold_sql: str


EVENTS = BiTable("daily_event_groups", "v_daily_events", EVENT_COLUMNS, "event_count", f"""
    SELECT CAST(event_date AS STRING), event_name, SUM(event_count)
    FROM `{{catalog}}`.`gold`.`fact_events`
    WHERE property_id = :property_id AND event_date {DATE_SCOPE}
    GROUP BY event_date, event_name ORDER BY event_date, event_name""")

SESSIONS = BiTable("daily_session_days", "v_daily_sessions", SESSION_COLUMNS, "sessions", f"""
    SELECT CAST(session_date AS STRING), SUM(session_count),
           SUM(CASE WHEN is_engaged_session THEN session_count ELSE 0 END),
           SUM(page_view_count)
    FROM `{{catalog}}`.`gold`.`fact_sessions`
    WHERE property_id = :property_id AND session_date {DATE_SCOPE}
    GROUP BY session_date ORDER BY session_date""")

ACQUISITION = BiTable(
    "daily_session_acquisition", "v_daily_session_acquisition", ACQUISITION_COLUMNS, "sessions", f"""
    SELECT CAST(f.session_date AS STRING), a.session_source, a.session_medium,
           a.session_campaign, a.session_default_channel_group,
           COALESCE(d.page_hostname, '(not set)'), COALESCE(d.page_path, '(not set)'),
           SUM(f.session_count),
           SUM(CASE WHEN f.is_engaged_session THEN f.session_count ELSE 0 END),
           SUM(f.page_view_count),
           SUM(CASE WHEN k.installer = 1 THEN f.session_count ELSE 0 END),
           SUM(CASE WHEN k.cta = 1 THEN f.session_count ELSE 0 END)
    FROM `{{catalog}}`.`silver`.`ga4_traffic_attribution` a
    JOIN `{{catalog}}`.`gold`.`fact_sessions` f
      ON f.session_key = a.session_key AND f.property_id = a.property_id
    LEFT JOIN `{{catalog}}`.`gold`.`dim_page` d
      ON d.page_key = f.landing_page_key AND d.property_id = f.property_id
    LEFT JOIN (
        SELECT property_id, session_key,
               MAX(CASE WHEN click_type = 'installer' THEN 1 ELSE 0 END) AS installer,
               MAX(CASE WHEN click_type = 'cta' THEN 1 ELSE 0 END) AS cta
        FROM `{{catalog}}`.`gold`.`fact_download_clicks`
        WHERE session_key IS NOT NULL GROUP BY property_id, session_key) k
      ON k.session_key = f.session_key AND k.property_id = f.property_id
    WHERE f.property_id = :property_id AND f.session_date {DATE_SCOPE}
    GROUP BY 1, 2, 3, 4, 5, 6, 7 ORDER BY 1, 2, 3, 4, 5, 6, 7""")

CLICKS = BiTable("daily_download_clicks", "v_daily_download_clicks", CLICK_COLUMNS, "clicks", f"""
    SELECT CAST(c.event_date AS STRING), c.click_type, COALESCE(lp.page_hostname, '(not set)'),
           COALESCE(lp.page_path, '(not set)'), COALESCE(op.page_path, '(not set)'),
           CASE WHEN c.click_type = 'installer' THEN COALESCE(c.file_name, '(not set)') END,
           CASE WHEN c.click_type = 'installer' THEN
               COALESCE(CONCAT(c.target_os, ' ', UPPER(c.file_extension)), 'Unknown asset') END,
           CASE WHEN c.click_type = 'installer' THEN COALESCE(c.architecture, 'Unknown') END,
           CASE WHEN c.click_type = 'installer' THEN COALESCE(c.app_version, 'Unknown') END,
           SUM(c.download_click_count)
    FROM `{{catalog}}`.`gold`.`fact_download_clicks` c
    LEFT JOIN `{{catalog}}`.`gold`.`fact_sessions` f
      ON f.session_key = c.session_key AND f.property_id = c.property_id
    LEFT JOIN `{{catalog}}`.`gold`.`dim_page` lp
      ON lp.page_key = f.landing_page_key AND lp.property_id = f.property_id
    LEFT JOIN `{{catalog}}`.`gold`.`dim_page` op
      ON op.page_key = c.origin_page_key AND op.property_id = c.property_id
    WHERE c.property_id = :property_id AND c.event_date {DATE_SCOPE}
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9 ORDER BY 1, 2, 3, 4, 5, 6, 7, 8, 9""")

RELEASE_TABLES = (EVENTS, SESSIONS, ACQUISITION, CLICKS)

CLICK_TOTALS_SQL = f"""
    SELECT CAST(event_date AS STRING), click_type, COUNT(*)
    FROM `{{catalog}}`.`gold`.`fact_download_clicks`
    WHERE property_id = :property_id AND event_date {DATE_SCOPE}
    GROUP BY 1, 2"""
