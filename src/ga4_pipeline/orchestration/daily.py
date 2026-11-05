"""Run one Sydney reporting date through source, Bronze, Gold and BI."""

from __future__ import annotations

import argparse
import base64
import json
import os
import uuid
from datetime import date, timedelta

from databricks.sdk import WorkspaceClient
from google.oauth2 import service_account

from ga4_pipeline.gold import bi_release, publish
from ga4_pipeline.gold.cli import _ensure_running
from ga4_pipeline.ingestion import replay, runner
from ga4_pipeline.ingestion.daily_readiness import layer_count, source_counts
from ga4_pipeline.ingestion.missing_exports import ASSUMED_ZERO_STATUS, MissingExportCheck
from ga4_pipeline.ingestion.spec import IngestionSpec, TableFamily


def _credentials(w: WorkspaceClient, scope: str | None, key: str):
    if not scope:
        return None
    encoded = w.secrets.get_secret(scope=scope, key=key).value
    if not encoded:
        raise RuntimeError("Google service account secret is empty")
    info = json.loads(base64.b64decode(encoded))
    return service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/cloud-platform"]
    )


def run_day(
    *,
    report_date: date,
    run_id: str,
    profile: str | None,
    warehouse_id: str | None,
    catalog: str,
    source_project: str,
    source_dataset: str,
    pipeline_name: str,
    connection_name: str = "ga4_bigquery",
    secret_scope: str | None = None,
    secret_key: str = "gcp-service-account-json",
    lookback_days: int = 3,
    release_start_date: date = date(2026, 9, 21),
    attempt_id: str | None = None,
) -> dict:
    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    credentials = _credentials(w, secret_scope, secret_key)
    property_id = source_dataset.removeprefix("analytics_")
    if source_dataset != f"analytics_{property_id}" or not property_id.isdigit():
        raise ValueError("source dataset must identify one GA4 property")
    source = replay.BigQuerySource(source_project, source_dataset, credentials=credentials)
    table_id = f"{source_project}.{source_dataset}.events_{report_date:%Y%m%d}"
    attempt_id = attempt_id or f"manual-{uuid.uuid4().hex}"
    spec = IngestionSpec(
        version=1, pipeline_name=pipeline_name, schedule=None, source_type="GA4_RAW_DATA",
        connection_name=connection_name, source_catalog=source_project,
        source_schema=source_dataset, table_families=(TableFamily("events", "ga4_events"),),
        destination_catalog=catalog, destination_schema="bronze",
    )
    started_here = _ensure_running(w, warehouse_id) if warehouse_id is not None else False
    locked = False
    try:
        replay.initialize(w, warehouse_id, catalog, spec.property_id)
        replay.claim_lock(w, warehouse_id, catalog, spec.property_id, run_id)
        locked = True
        check = MissingExportCheck(w, warehouse_id, catalog, property_id,
                                   f"{source_project}.{source_dataset}", run_id, attempt_id)
        source.missing_export_check = check
        observed = source_counts(source.client, table_id, report_date)
        start, end = replay.daily_window(w, warehouse_id, catalog, property_id,
                                        report_date, lookback_days)
        snapshots, missing = [], []
        for day in replay.dates_inclusive(start, end):
            try:
                snapshots.append(source.snapshot(day))
            except replay.SourceMissing as exc:
                missing.append(str(exc))
                print(json.dumps({"run_id": run_id, "stage": "source_missing",
                                  "event_date": str(day), "attempt_id": attempt_id,
                                  "missing_checks": check.missing_count(day)}, sort_keys=True))
        if missing:
            raise replay.SourceMissing("; ".join(missing))
        source_date_rows = {str(item.event_date): len(item.rows) for item in snapshots}
        print(json.dumps({"run_id": run_id, "stage": "source_window",
                          "start_date": str(start), "end_date": str(end),
                          "source_date_rows": source_date_rows}, sort_keys=True))
        target_snapshot = next(item for item in snapshots if item.event_date == report_date)
        if observed is None:
            if target_snapshot.zero_event_evidence is not None:
                observed = (0, 0, target_snapshot.table_modified)
            else:
                observed = source_counts(source.client, table_id, report_date)
                if observed is None:
                    raise RuntimeError("SOURCE_CHANGED_DURING_RUN")
        source_rows, installer_events, source_modified = observed
        if source_rows == 0 and target_snapshot.zero_event_evidence is None:
            raise RuntimeError(f"SOURCE_EMPTY_REVIEW: {table_id}")
        print(json.dumps({"run_id": run_id, "stage": "source_ready", "report_date": str(report_date),
                          "source_rows": source_rows, "source_modified": source_modified,
                          "installer_events": installer_events}, sort_keys=True))
        zero_dates = tuple(item.event_date for item in snapshots
                           if item.zero_event_evidence is not None)
        for snapshot in snapshots:
            if snapshot.zero_event_evidence is not None:
                print(json.dumps({"run_id": run_id, "stage": "source_assumed_zero",
                                  **snapshot.zero_event_evidence}, sort_keys=True))
        result = runner.run(w, spec, warehouse_id, notes=f"daily reporting date {report_date}",
                            run_id=run_id)
        if result.status != "COMPLETED" or (result.drift and not result.drift.compatible):
            raise RuntimeError(f"Bronze update failed or schema changed: {result.status}")
        print(json.dumps({"run_id": run_id, "stage": "bronze_complete",
                          "update_id": result.update_id}, sort_keys=True))

        prior = replay.read_effective_rows(w, warehouse_id,
                                           f"{catalog}.bronze.ga4_events", catalog, spec.property_id)
        if any(replay._source_date(row) in zero_dates for row in prior):
            raise RuntimeError("ZERO_EVENT_CONFLICT: existing raw events on an assumed zero-event date")
        for day in zero_dates:
            if layer_count(w, warehouse_id, f"`{catalog}`.`bronze`.`ga4_events`", day, raw_date=True):
                raise RuntimeError(f"ZERO_EVENT_CONFLICT: Bronze events on {day}")
        plan = replay.make_plan(run_id, spec.property_id, start, end,
                                "scheduled daily reconciliation", prior, snapshots)
        replay.apply_plan(w, warehouse_id, catalog, plan, lock_held=True)
        print(json.dumps({"run_id": run_id, "stage": "replay_complete",
                          "source_rows_in_window": plan.source_rows,
                          "affected_event_keys": len(plan.affected_event_keys)}, sort_keys=True))

        effective = replay.read_effective_rows(w, warehouse_id,
                                               f"{catalog}.bronze.ga4_events", catalog, spec.property_id)
        release = publish.build_release(effective, spec.property_id)
        published = publish.publish_release(w, warehouse_id, release, target_catalog=catalog)
        print(json.dumps({"run_id": run_id, "stage": "gold_complete",
                          "event_facts": published["gold.fact_events"],
                          "session_facts": published["gold.fact_sessions"],
                          "download_clicks": published["silver.ga4_download_clicks"],
                          "click_facts": published["gold.fact_download_clicks"],
                          "attribution_rows": published["silver.ga4_traffic_attribution"]}, sort_keys=True))

        after = source_counts(source.client, table_id, report_date)
        if after is None and target_snapshot.zero_event_evidence is not None:
            checked = source.snapshot(report_date)
            after = (0, 0, checked.table_modified)
            if checked.zero_event_evidence != target_snapshot.zero_event_evidence:
                raise RuntimeError("SOURCE_CHANGED_DURING_RUN")
        if after != observed:
            raise RuntimeError("SOURCE_CHANGED_DURING_RUN")
        counts = {
            "source": source_rows,
            "bronze": layer_count(w, warehouse_id, f"`{catalog}`.`bronze`.`ga4_events`",
                                  report_date, raw_date=True),
            "silver": layer_count(w, warehouse_id, f"`{catalog}`.`silver`.`ga4_events`",
                                  report_date),
            "gold": layer_count(w, warehouse_id, f"`{catalog}`.`gold`.`fact_events`",
                                report_date),
        }
        if len(set(counts.values())) != 1:
            raise RuntimeError(f"DATE_COUNT_MISMATCH: {counts}")
        zero_dates = replay.active_zero_event_dates(w, warehouse_id, catalog, spec.property_id)
        bi = bi_release.publish(w, warehouse_id, catalog, spec.property_id, run_id,
                                release_start_date, report_date, zero_event_dates=zero_dates)
        summary = {"run_id": run_id, "report_date": str(report_date), "status": "PUBLISHED",
                   "source_rows": source_rows, "counts": counts, "bi": bi,
                   "assumed_zero_dates": [day.isoformat() for day in zero_dates],
                   "replay_start_date": str(start), "replay_end_date": str(end),
                   "source_date_rows": source_date_rows,
                   "source_status": ASSUMED_ZERO_STATUS if target_snapshot.zero_event_evidence
                   else "REPORTED_EXPORT",
                   "sql_compute": "warehouse" if warehouse_id is not None else "job"}
        print(json.dumps(summary, sort_keys=True))
        return summary
    finally:
        try:
            if locked:
                replay.release_lock(w, warehouse_id, catalog, spec.property_id, run_id)
        finally:
            if started_here:
                w.warehouses.stop(id=warehouse_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one GA4 daily reporting date")
    dates = parser.add_mutually_exclusive_group(required=True)
    dates.add_argument("--report-date", type=date.fromisoformat)
    dates.add_argument("--schedule-date", type=date.fromisoformat)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--attempt-id", help="Unique task attempt ID for missing-export checks")
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE"))
    parser.add_argument("--sql-compute", choices=("job", "warehouse"), default="job")
    parser.add_argument("--warehouse-id", default=None)
    parser.add_argument("--catalog", default="analytics_dev")
    parser.add_argument("--source-project", default=os.getenv("GA4_BIGQUERY_PROJECT"))
    parser.add_argument("--source-dataset", default=os.getenv("GA4_BIGQUERY_DATASET"))
    parser.add_argument("--pipeline-name", default="ga4pi16_ga4_daily_bronze")
    parser.add_argument("--connection-name", default=os.getenv("DATABRICKS_GA4_CONNECTION", "ga4_bigquery"))
    parser.add_argument("--secret-scope", default=None)
    parser.add_argument("--secret-key", default="gcp-service-account-json")
    parser.add_argument("--lookback-days", type=int, default=3)
    args = parser.parse_args()
    if args.sql_compute == "warehouse" and not args.warehouse_id:
        parser.error("--warehouse-id is required with --sql-compute warehouse")
    if args.sql_compute == "job" and args.warehouse_id:
        parser.error("--warehouse-id cannot be used with --sql-compute job")
    report_date = args.report_date or args.schedule_date - timedelta(days=1)
    try:
        run_day(report_date=report_date, run_id=args.run_id, profile=args.profile,
                warehouse_id=args.warehouse_id, catalog=args.catalog,
                source_project=args.source_project, source_dataset=args.source_dataset,
                pipeline_name=args.pipeline_name, connection_name=args.connection_name,
                secret_scope=args.secret_scope,
                secret_key=args.secret_key, lookback_days=args.lookback_days,
                attempt_id=args.attempt_id)
    except Exception as exc:
        print(json.dumps({"run_id": args.run_id, "report_date": str(report_date),
                          "status": "FAILED", "reason": str(exc)}, sort_keys=True))
        raise


if __name__ == "__main__":
    main()
