"""Refresh a local aggregate snapshot of recent GA4 Gold facts."""

import argparse
import csv
import io
import os
import re
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml
from databricks.sdk import WorkspaceClient

from ga4_pipeline.config_files import DOWNLOAD_EVENTS_PATH as HOSTS_PATH
from ga4_pipeline.gold.cli import _ensure_running
from ga4_pipeline.ingestion.runner import run_sql
from superset.local_superset import psql

WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID")


def excluded_host_filter(path: Path = HOSTS_PATH) -> str:
    hosts = yaml.safe_load(path.read_text())["report_excluded_hosts"]
    if not hosts or not all(re.fullmatch(r"[a-z0-9.-]+", host) for host in hosts):
        raise ValueError("report_excluded_hosts must be a non-empty list of lowercase hostnames")
    listed = ", ".join(f"'{host}'" for host in hosts)
    return f"COALESCE(landing_page_host, '(not set)') NOT IN ({listed})"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 9, 21))
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=datetime.now(ZoneInfo("Australia/Sydney")).date() - timedelta(days=1),
    )
    parser.add_argument("--run-id", default=f"manual-{uuid.uuid4().hex}")
    args = parser.parse_args()
    if args.end_date < args.start_date:
        raise ValueError("end date must be on or after start date")
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", args.run_id):
        raise ValueError("invalid run ID")

    host_filter = excluded_host_filter()
    queries = {
        "recent_daily_events": (
            "report_date DATE, event_name TEXT, event_count BIGINT",
            """SELECT CAST(report_date AS STRING), event_name, event_count
               FROM analytics_dev.bi.v_daily_events
               WHERE report_date BETWEEN DATE('{start}') AND DATE('{end}')
               ORDER BY report_date, event_name""",
        ),
        "recent_daily_sessions": (
            "report_date DATE, sessions BIGINT, engaged_sessions BIGINT, page_views BIGINT",
            """SELECT CAST(report_date AS STRING), sessions, engaged_sessions, page_views
               FROM analytics_dev.bi.v_daily_sessions
               WHERE report_date BETWEEN DATE('{start}') AND DATE('{end}')
               ORDER BY report_date""",
        ),
        "recent_session_acquisition": (
            (
                "report_date DATE, session_source TEXT, session_medium TEXT, session_campaign TEXT, "
                "session_default_channel_group TEXT, landing_page_host TEXT, landing_page_path TEXT, "
                "sessions BIGINT, engaged_sessions BIGINT, page_views BIGINT, "
                "installer_click_sessions BIGINT, cta_click_sessions BIGINT"
            ),
            """SELECT CAST(report_date AS STRING), session_source, session_medium, session_campaign,
                      session_default_channel_group, landing_page_host, landing_page_path, sessions,
                      engaged_sessions, page_views, installer_click_sessions, cta_click_sessions
               FROM analytics_dev.bi.v_daily_session_acquisition
               WHERE report_date BETWEEN DATE('{start}') AND DATE('{end}') AND {host_filter}
               ORDER BY report_date, session_source, session_medium, landing_page_host, landing_page_path""",
        ),
        "recent_download_clicks": (
            (
                "report_date DATE, click_type TEXT, landing_page_host TEXT, landing_page_path TEXT, "
                "click_page_path TEXT, asset_file TEXT, platform TEXT, architecture TEXT, "
                "app_version TEXT, clicks BIGINT"
            ),
            """SELECT CAST(report_date AS STRING), click_type, landing_page_host, landing_page_path,
                      click_page_path, asset_file, platform, architecture, app_version, clicks
               FROM analytics_dev.bi.v_daily_download_clicks
               WHERE report_date BETWEEN DATE('{start}') AND DATE('{end}') AND {host_filter}
               ORDER BY report_date, click_type, landing_page_host, landing_page_path, click_page_path, asset_file""",
        ),
    }
    workspace = WorkspaceClient(profile=os.getenv("DATABRICKS_PROFILE"))
    started_here = _ensure_running(workspace, WAREHOUSE_ID)
    try:
        snapshots = {}
        for name, (columns, template) in queries.items():
            rows = run_sql(
                workspace,
                WAREHOUSE_ID,
                template.format(start=args.start_date.isoformat(), end=args.end_date.isoformat(),
                                host_filter=host_filter),
            )
            if not rows and name != "recent_download_clicks":
                raise RuntimeError(f"no Gold rows found for {name} in requested dates")
            snapshots[name] = (columns, rows)

        psql(
            "analytics",
            "CREATE TABLE IF NOT EXISTS reporting.daily_publication_runs ("
            "run_id TEXT PRIMARY KEY, start_date DATE NOT NULL, end_date DATE NOT NULL, "
            "event_rows BIGINT NOT NULL, session_rows BIGINT NOT NULL, published_at TIMESTAMPTZ "
            "NOT NULL DEFAULT now())",
        )
        if psql("analytics", f"SELECT 1 FROM reporting.daily_publication_runs WHERE run_id = '{args.run_id}'"):
            print(f"run {args.run_id} already published")
            return

        suffix = uuid.uuid4().hex[:12]
        stages = {name: f"{name}_stage_{suffix}" for name in snapshots}
        try:
            for name, (columns, rows) in snapshots.items():
                stage = stages[name]
                psql("analytics", f"CREATE TABLE reporting.{stage} ({columns})")
                buffer = io.StringIO()
                csv.writer(buffer).writerows(rows)
                psql("analytics", f"COPY reporting.{stage} FROM STDIN WITH (FORMAT csv)", buffer.getvalue())
                count = int(psql("analytics", f"SELECT COUNT(*) FROM reporting.{stage}"))
                if count != len(rows):
                    raise RuntimeError(f"staged row count mismatch for {name}: {count} != {len(rows)}")

            event_rows = len(snapshots["recent_daily_events"][1])
            session_rows = len(snapshots["recent_daily_sessions"][1])
            swaps = "".join(
                f"DROP TABLE IF EXISTS reporting.{name}; "
                f"ALTER TABLE reporting.{stages[name]} RENAME TO {name}; "
                for name in snapshots
            )
            psql(
                "analytics",
                "BEGIN; "
                f"{swaps}"
                f"GRANT SELECT ON {', '.join(f'reporting.{name}' for name in snapshots)} "
                "TO reporting_reader; "
                "INSERT INTO reporting.daily_publication_runs "
                "(run_id, start_date, end_date, event_rows, session_rows) VALUES "
                f"('{args.run_id}', DATE '{args.start_date}', DATE '{args.end_date}', "
                f"{event_rows}, {session_rows}); COMMIT;",
            )
            acquisition_rows = len(snapshots["recent_session_acquisition"][1])
            click_rows = len(snapshots["recent_download_clicks"][1])
            print(f"published run {args.run_id}: {event_rows} event groups, {session_rows} session days, "
                  f"{acquisition_rows} acquisition rows, {click_rows} click rows")
        finally:
            for stage in stages.values():
                psql("analytics", f"DROP TABLE IF EXISTS reporting.{stage}")
    finally:
        if started_here:
            workspace.warehouses.stop(id=WAREHOUSE_ID)
            print("warehouse stopped")


if __name__ == "__main__":
    main()
