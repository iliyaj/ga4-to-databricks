"""Plan or apply a bounded GA4 source snapshot replay."""

from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from databricks.sdk import WorkspaceClient

from ga4_pipeline.gold.cli import _ensure_running
from ga4_pipeline.gold.publish import REPO_ROOT
from ga4_pipeline.ingestion import replay
from ga4_pipeline.ingestion.spec import load_spec


def _args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GA4 source reconciliation and replay")
    parser.add_argument("command", choices=("plan", "apply", "init"))
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE"))
    parser.add_argument("--warehouse-id", default=os.getenv("DATABRICKS_WAREHOUSE_ID"))
    parser.add_argument("--catalog", default="analytics_dev")
    parser.add_argument("--bronze-table", default="analytics_dev.bronze.ga4_events")
    parser.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--end-date", type=date.fromisoformat)
    parser.add_argument("--lookback-days", type=int, default=3)
    parser.add_argument("--reason")
    parser.add_argument("--replay-id", default=None)
    parser.add_argument("--source-project", default=None)
    parser.add_argument("--source-dataset", default=None)
    return parser.parse_args()


def main() -> int:
    args = _args()
    spec = load_spec(Path(REPO_ROOT) / "resources" / "ingestion" / "ga4_daily.yaml")
    if not replay._IDENTIFIER.fullmatch(args.catalog):
        raise ValueError("invalid catalog")
    w = WorkspaceClient(profile=args.profile)
    started_here = _ensure_running(w, args.warehouse_id)
    try:
        if args.command == "init":
            replay.initialize(w, args.warehouse_id, args.catalog, spec.property_id)
            print("replay tables and property lock initialized")
            return 0
        if not args.reason:
            raise ValueError("--reason is required")
        if bool(args.start_date) != bool(args.end_date):
            raise ValueError("provide both --start-date and --end-date")
        if args.start_date:
            start, end = args.start_date, args.end_date
        else:
            yesterday = datetime.now(ZoneInfo("Australia/Sydney")).date() - timedelta(days=1)
            start, end = replay.normal_window(yesterday, args.lookback_days)
        days = replay.dates_inclusive(start, end)
        source = replay.BigQuerySource(
            args.source_project or spec.source_catalog,
            args.source_dataset or spec.source_schema,
        )
        snapshots = [source.snapshot(day) for day in days]
        bronze_table = args.bronze_table
        prior = replay.read_effective_rows(
            w, args.warehouse_id, bronze_table, args.catalog, spec.property_id
        )
        plan = replay.make_plan(
            args.replay_id or replay.new_replay_id(),
            spec.property_id,
            start,
            end,
            args.reason,
            prior,
            snapshots,
        )
        print(
            json.dumps(
                {
                    "replay_id": plan.replay_id,
                    "start_date": start.isoformat(),
                    "end_date": end.isoformat(),
                    "source_rows": plan.source_rows,
                    "prior_rows_in_scope": plan.prior_rows,
                    "estimated_bytes": plan.estimated_bytes,
                    "affected_event_keys": len(plan.affected_event_keys),
                    "affected_session_keys": len(plan.affected_session_keys),
                    "source_snapshots": json.loads(replay._snapshot_evidence(plan)),
                },
                sort_keys=True,
            )
        )
        if args.command == "apply":
            replay.initialize(w, args.warehouse_id, args.catalog, spec.property_id)
            changed = replay.apply_plan(w, args.warehouse_id, args.catalog, plan)
            print("snapshot activated" if changed else "identical replay ID already active")
            print("publish Silver and Gold with --catalog", args.catalog)
        return 0
    finally:
        if started_here:
            w.warehouses.stop(id=args.warehouse_id)
            print("warehouse stopped (started by this run)")


if __name__ == "__main__":
    raise SystemExit(main())
