"""Command line entry point for publishing Silver sessions and Gold facts.

``publish`` rebuilds and replaces the target tables; ``audit`` runs read-only checks.
"""

from __future__ import annotations

import argparse
import json
import os
import time
import uuid

from databricks.sdk import WorkspaceClient

from ga4_pipeline.gold import publish
from ga4_pipeline.ingestion import replay

DEFAULT_BRONZE_TABLE = "analytics_dev.bronze.ga4_events"


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GA4 Silver/Gold fact publication")
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE"))
    parser.add_argument("--warehouse-id", default=os.getenv("DATABRICKS_WAREHOUSE_ID"))
    parser.add_argument("--catalog", default="analytics_dev")
    parser.add_argument("--property-id", default=os.getenv("GA4_PROPERTY_ID"))
    parser.add_argument("--bronze-table", default=DEFAULT_BRONZE_TABLE)
    parser.add_argument(
        "--keep-warehouse-running",
        action="store_true",
        help="do not stop the warehouse when this run started it",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("publish", help="rebuild and publish Silver sessions and Gold facts")
    commands.add_parser("audit", help="run read-only reconciliation checks")
    return parser.parse_args()


def _ensure_running(w: WorkspaceClient, warehouse_id: str) -> bool:
    state = w.warehouses.get(warehouse_id).state.name
    if state == "RUNNING":
        return False
    w.warehouses.start(id=warehouse_id)
    for _ in range(60):
        if w.warehouses.get(warehouse_id).state.name == "RUNNING":
            return True
        time.sleep(2)
    raise RuntimeError("SQL warehouse did not start")


def main() -> int:
    args = _parse_args()
    w = WorkspaceClient(profile=args.profile)
    started_here = _ensure_running(w, args.warehouse_id)
    try:
        if args.command == "publish":
            return _publish(w, args)
        return _audit(w, args)
    finally:
        if started_here and not args.keep_warehouse_running:
            w.warehouses.stop(id=args.warehouse_id)
            print("warehouse stopped (started by this run)")


def _publish(w: WorkspaceClient, args: argparse.Namespace) -> int:
    owner_id = f"publish-{uuid.uuid4()}"
    locked = replay.lock_available(w, args.warehouse_id, args.catalog)
    if locked:
        replay.claim_lock(w, args.warehouse_id, args.catalog, args.property_id, owner_id)
    try:
        return _publish_locked(w, args)
    finally:
        if locked:
            replay.release_lock(w, args.warehouse_id, args.catalog, args.property_id, owner_id)


def _publish_locked(w: WorkspaceClient, args: argparse.Namespace) -> int:
    bronze_table = args.bronze_table
    bronze_rows = replay.read_effective_rows(
        w, args.warehouse_id, bronze_table, args.catalog, args.property_id
    )
    release = publish.build_release(bronze_rows, args.property_id)
    print("silver events:", release.silver_events_diagnostics["canonical_events"])
    print("download click diagnostics:", json.dumps(release.download_click_diagnostics, sort_keys=True))
    print("session diagnostics:", json.dumps(_safe(release.session_diagnostics), sort_keys=True))
    print("event fact diagnostics:", json.dumps(_safe(release.event_fact_diagnostics), sort_keys=True))
    print("session fact diagnostics:", json.dumps(_safe(release.session_fact_diagnostics), sort_keys=True))
    print("release validation:", ", ".join(sorted(release.validation)))
    evidence = publish.publish_release(w, args.warehouse_id, release, target_catalog=args.catalog)
    print("published rows:", json.dumps(evidence, sort_keys=True, default=str))
    return 0


def _audit(w: WorkspaceClient, args: argparse.Namespace) -> int:
    audit_root = publish.REPO_ROOT / "sql" / "ops"
    files = [
        audit_root / "audit_gold_fact_events.sql",
        audit_root / "audit_gold_fact_sessions.sql",
    ]
    for sql_file in files:
        print(f"--- {sql_file.name}")
        for statement in publish.split_statements(sql_file.read_text()):
            columns, rows = publish.run_sql(w, args.warehouse_id, publish.retarget(statement, args.catalog))
            if not rows:
                print("(no rows)")
                continue
            print(json.dumps([dict(zip([name for name, _ in columns], row)) for row in rows], default=str))
    return 0


def _safe(diagnostics: dict) -> dict:
    return {key: value for key, value in diagnostics.items() if "groups" not in key}


if __name__ == "__main__":
    raise SystemExit(main())
