"""Read-only source and layer checks before a daily publication."""

from __future__ import annotations

import argparse
import json
import os
import re
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from databricks.sdk import WorkspaceClient
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ga4_pipeline.gold.cli import _ensure_running
from ga4_pipeline.gold.publish import REPO_ROOT
from ga4_pipeline.ingestion.runner import _param, run_sql
from ga4_pipeline.ingestion.spec import load_spec


@dataclass(frozen=True)
class Readiness:
    event_date: str
    status: str
    source_rows: int | None
    source_modified: str | None
    bronze_rows: int | None
    silver_rows: int | None
    gold_rows: int | None
    installer_download_events: int | None


def source_counts(client: bigquery.Client, table_id: str, day: date) -> tuple[int, int, str] | None:
    try:
        before = client.get_table(table_id)
    except NotFound:
        return None
    query = f"""SELECT COUNT(*) AS source_rows,
                       COUNTIF(event_name = 'installer_download') AS installer_events,
                       COUNTIF(event_date != @day) AS wrong_dates
                FROM `{table_id}`"""
    job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("day", "STRING", day.strftime("%Y%m%d"))
            ],
            use_query_cache=False,
        ),
    )
    result = list(job.result())
    after = client.get_table(table_id)
    if before.modified != after.modified or before.etag != after.etag:
        raise RuntimeError(f"source table changed during readiness check: {table_id}")
    if int(result[0].wrong_dates):
        raise RuntimeError(f"source table contains events from another reporting date: {table_id}")
    return int(result[0].source_rows), int(result[0].installer_events), after.modified.isoformat()


def layer_count(
    w: WorkspaceClient, warehouse_id: str | None, table: str, day: date, *, raw_date: bool = False
) -> int:
    rows = run_sql(
        w,
        warehouse_id,
        f"SELECT COUNT(*) FROM {table} WHERE event_date = :event_date",
        [_param("event_date", day.strftime("%Y%m%d") if raw_date else day.isoformat())],
    )
    return int(rows[0][0])


def assess(
    source_rows: int | None, bronze_rows: int | None, silver_rows: int | None, gold_rows: int | None
) -> str:
    if source_rows is None:
        return "SOURCE_MISSING"
    if bronze_rows is None or silver_rows is None or gold_rows is None:
        return "LAYER_UNAVAILABLE"
    if bronze_rows != source_rows:
        return "BRONZE_MISMATCH"
    if silver_rows != source_rows or gold_rows != source_rows:
        return "PUBLICATION_MISMATCH"
    return "COUNTS_MATCH"


def check(day: date, profile: str, warehouse_id: str | None, catalog: str) -> Readiness:
    spec = load_spec(REPO_ROOT / "resources" / "ingestion" / "ga4_daily.yaml")
    client = bigquery.Client(project=spec.source_catalog, location="australia-southeast2")
    table_id = f"{spec.source_catalog}.{spec.source_schema}.events_{day:%Y%m%d}"
    source = source_counts(client, table_id, day)
    if source is None:
        return Readiness(day.isoformat(), "SOURCE_MISSING", None, None, None, None, None, None)
    source_rows, installer_events, modified = source
    w = WorkspaceClient(profile=profile)
    started_here = _ensure_running(w, warehouse_id)
    try:
        bronze = layer_count(
            w, warehouse_id, f"`{catalog}`.`bronze`.`ga4_events`", day, raw_date=True
        )
        silver = layer_count(w, warehouse_id, f"`{catalog}`.`silver`.`ga4_events`", day)
        gold = layer_count(w, warehouse_id, f"`{catalog}`.`gold`.`fact_events`", day)
    finally:
        if started_here:
            w.warehouses.stop(id=warehouse_id)
    return Readiness(
        day.isoformat(),
        assess(source_rows, bronze, silver, gold),
        source_rows,
        modified,
        bronze,
        silver,
        gold,
        installer_events,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Check one GA4 daily export against Bronze and event facts"
    )
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE"))
    parser.add_argument(
        "--warehouse-id", default=os.getenv("DATABRICKS_WAREHOUSE_ID")
    )
    parser.add_argument("--catalog", default="analytics_dev")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", args.catalog):
        parser.error("invalid catalog")
    day = args.date or datetime.now(ZoneInfo("Australia/Sydney")).date() - timedelta(days=1)
    result = check(day, args.profile, args.warehouse_id, args.catalog)
    print(json.dumps(asdict(result), sort_keys=True))
    return 0 if result.status == "COUNTS_MATCH" else 1


if __name__ == "__main__":
    raise SystemExit(main())
