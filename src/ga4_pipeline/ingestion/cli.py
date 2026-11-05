"""Command line entry point for GA4 daily Bronze ingestion.

Commands: ``init``, ``deploy``, ``run``, ``schema`` (a read-only contract check) and ``status``.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from . import runner
from .spec import IngestionSpecError, load_spec

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_SQL_FILES = [
    REPO_ROOT / "sql" / "002_pipeline_catalog_schemas.sql",
    REPO_ROOT / "sql" / "003_ingestion_provenance.sql",
    REPO_ROOT / "sql" / "004_schema_versions.sql",
]


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GA4 daily Bronze ingestion operations")
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE"))
    parser.add_argument("--spec", type=Path, default=REPO_ROOT / "resources" / "ingestion" / "ga4_daily.yaml")
    parser.add_argument(
        "--warehouse-id", default=os.getenv("DATABRICKS_WAREHOUSE_ID")
    )
    commands = parser.add_subparsers(dest="command", required=True)

    init = commands.add_parser("init", help="create catalog, schemas and provenance tables")
    init.add_argument("--file", action="append", type=Path, default=None, help="SQL file to execute")

    commands.add_parser("deploy", help="create or update the ingestion pipeline")

    run = commands.add_parser("run", help="run one ingestion update and record provenance")
    run.add_argument("--full-refresh", action="store_true", help="full refresh to repair the Bronze schema")
    run.add_argument("--notes", default=None, help="short note recorded with the run")
    run.add_argument("--timeout-s", type=int, default=1800)

    commands.add_parser("schema", help="check the Bronze schema against the contract (read-only)")

    commands.add_parser("status", help="show pipeline state")

    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    spec = load_spec(args.spec)
    w = runner.connect(args.profile)

    if args.command == "init":
        files = args.file or DEFAULT_SQL_FILES
        for line in runner.init(w, args.warehouse_id, files):
            print(line)
    elif args.command == "deploy":
        pipeline_id = runner.deploy(w, spec)
        print(f"pipeline {spec.pipeline_name}: {pipeline_id}")
        print(runner.status(w, spec.pipeline_name))
    elif args.command == "run":
        result = runner.run(
            w, spec, args.warehouse_id, full_refresh=args.full_refresh, notes=args.notes
        )
        print(f"update {result.update_id} -> {result.status}")
        print(f"destination {spec.destination_catalog}.{spec.destination_schema}.{result.destination_table}")
        print(f"rows: {result.row_count}")
        if result.date_counts:
            for event_date, count in sorted(result.date_counts.items()):
                print(f"  {event_date}: {count}")
        if result.drift:
            _print_drift(result.drift)
        if result.status != "COMPLETED":
            return 1
        if result.drift and not result.drift.compatible:
            print(
                "error: incompatible schema drift recorded in"
                f" {spec.destination_catalog}.ops.schema_versions; review it and update"
                " ingestion/bronze_contract.py",
                file=sys.stderr,
            )
            return 1
    elif args.command == "schema":
        report = runner.check_schema(w, spec, args.warehouse_id)
        print(f"observed fingerprint: {report.observed_fingerprint}")
        for comparison in report.comparisons:
            print(
                f"vs {comparison.baseline_kind}"
                + (f" ({comparison.baseline_fingerprint[:12]}...)" if comparison.baseline_fingerprint else "")
                + f": {comparison.summary()}"
            )
            for finding in comparison.findings:
                observed = finding.observed_type or "-"
                baseline = finding.baseline_type or "-"
                print(f"  {finding.compatibility_result:<14} {finding.compatibility_class:<20} {finding.field_path}")
                print(f"    observed {observed} | baseline {baseline}")
                print(f"    {finding.detail}")
        if not report.compatible:
            print(
                "error: incompatible schema drift; review it and update ingestion/bronze_contract.py",
                file=sys.stderr,
            )
            return 1
    elif args.command == "status":
        print(runner.status(w, spec.pipeline_name))
    return 0


def _print_drift(drift) -> None:
    print(f"schema drift ({drift.baseline_kind} baseline): {drift.summary()}")
    for finding in drift.findings:
        print(f"  {finding.compatibility_result:<14} {finding.compatibility_class:<20} {finding.field_path}")


def _exit_on_spec_error(exc: IngestionSpecError) -> int:
    print(f"error: {exc}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except IngestionSpecError as exc:
        sys.exit(_exit_on_spec_error(exc))
