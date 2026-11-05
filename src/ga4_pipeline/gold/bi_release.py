"""Publish validated daily aggregates behind one BI release pointer."""

from __future__ import annotations

import argparse
import json
import os
import re
from collections import Counter
from datetime import date

from databricks.sdk import WorkspaceClient

from ga4_pipeline.gold.bi_tables import (
    ACQUISITION,
    CLICK_TOTALS_SQL,
    CLICKS,
    EVENTS,
    MANIFEST_COLUMNS,
    POINTER_COLUMNS,
    RELEASE_FILTER,
    RELEASE_TABLES,
    SESSIONS,
    BiTable,
)
from ga4_pipeline.gold.cli import _ensure_running
from ga4_pipeline.gold.table_writer import insert_rows
from ga4_pipeline.ingestion.runner import _param, run_sql


def _bi(catalog: str, name: str) -> str:
    return f"`{catalog}`.`bi`.`{name}`"


def _create_table_sql(catalog: str, name: str, columns: tuple[tuple[str, str], ...]) -> str:
    definition = ", ".join(f"{column} {kind.upper()}" for column, kind in columns)
    return f"CREATE TABLE IF NOT EXISTS {_bi(catalog, name)} ({definition}) USING DELTA"


def _create_view_sql(catalog: str, table: BiTable) -> str:
    selected = ", ".join(f"t.{column}" for column, _ in table.columns[2:])
    return f"""CREATE OR REPLACE VIEW {_bi(catalog, table.view)} AS
        SELECT {selected}
        FROM {_bi(catalog, table.name)} t
        JOIN {_bi(catalog, "daily_release_pointer")} p
          ON p.property_id = t.property_id AND p.release_id = t.release_id"""


def initialize(w: WorkspaceClient, warehouse_id: str | None, catalog: str) -> None:
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", catalog):
        raise ValueError("invalid catalog")
    for table in RELEASE_TABLES:
        run_sql(w, warehouse_id, _create_table_sql(catalog, table.name, table.columns))
    run_sql(w, warehouse_id, _create_table_sql(catalog, "daily_release_pointer", POINTER_COLUMNS))
    run_sql(w, warehouse_id, _create_table_sql(catalog, "daily_release_manifest", MANIFEST_COLUMNS))
    for table in RELEASE_TABLES:
        run_sql(w, warehouse_id, _create_view_sql(catalog, table))


def current_release(w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str) -> str | None:
    rows = run_sql(
        w, warehouse_id,
        f"SELECT release_id FROM {_bi(catalog, 'daily_release_pointer')} WHERE property_id = :property_id",
        [_param("property_id", property_id)],
    )
    if len(rows) > 1:
        raise RuntimeError("multiple BI release pointers for property")
    return str(rows[0][0]) if rows else None


def publish(
    w: WorkspaceClient,
    warehouse_id: str | None,
    catalog: str,
    property_id: str,
    release_id: str,
    start_date: date,
    end_date: date,
    *,
    zero_event_dates: tuple[date, ...] = (),
) -> dict[str, int]:
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", release_id):
        raise ValueError("invalid release ID")
    if end_date < start_date:
        raise ValueError("end date precedes start date")
    initialize(w, warehouse_id, catalog)
    release = [_param("release_id", release_id), _param("property_id", property_id)]
    if current_release(w, warehouse_id, catalog, property_id) == release_id:
        return _published_summary(w, warehouse_id, catalog, release)

    scope = [_param("property_id", property_id), _param("start_date", start_date), _param("end_date", end_date)]
    rows = {
        table: _named_rows(table, run_sql(w, warehouse_id, table.gold_sql.format(catalog=catalog), scope),
                           release_id, property_id)
        for table in RELEASE_TABLES
    }
    click_totals = run_sql(w, warehouse_id, CLICK_TOTALS_SQL.format(catalog=catalog), scope)
    zeros = {day.isoformat() for day in zero_event_dates if start_date <= day <= end_date}
    _check_against_gold(rows, click_totals, zeros, start_date, end_date)
    rows[SESSIONS].extend(
        {"release_id": release_id, "property_id": property_id, "report_date": day,
         "sessions": 0, "engaged_sessions": 0, "page_views": 0}
        for day in sorted(zeros)
    )

    _stage(w, warehouse_id, catalog, release, rows)
    _check_staged(w, warehouse_id, catalog, release, rows)
    manifest = {
        "event_rows": len(rows[EVENTS]),
        "session_rows": len(rows[SESSIONS]),
        "event_count": sum(row["event_count"] for row in rows[EVENTS]),
        "session_count": sum(row["sessions"] for row in rows[SESSIONS]),
    }
    _advance_pointer(w, warehouse_id, catalog, release, start_date, end_date, manifest)
    if current_release(w, warehouse_id, catalog, property_id) != release_id:
        raise RuntimeError("BI release pointer did not advance")
    return {**manifest, "acquisition_rows": len(rows[ACQUISITION]), "click_rows": len(rows[CLICKS])}


def _named_rows(table: BiTable, results: list, release_id: str, property_id: str) -> list[dict]:
    names = [name for name, _ in table.columns[2:]]
    counts = [name for name, kind in table.columns if kind == "bigint"]
    rows = []
    for values in results:
        row = {"release_id": release_id, "property_id": property_id, **dict(zip(names, values, strict=True))}
        rows.append({**row, **{name: int(row[name]) for name in counts}})
    return rows


def _check_against_gold(
    rows: dict[BiTable, list[dict]], click_totals: list, zeros: set[str], start_date: date, end_date: date,
) -> None:
    acquired: Counter[str] = Counter()
    for row in rows[ACQUISITION]:
        acquired[str(row["report_date"])] += row["sessions"]
    sessions = Counter({str(row["report_date"]): row["sessions"] for row in rows[SESSIONS] if row["sessions"]})
    if acquired != sessions:
        raise RuntimeError("session acquisition does not reconcile with Gold sessions")

    clicked: Counter[tuple[str, str]] = Counter()
    for row in rows[CLICKS]:
        clicked[(str(row["report_date"]), row["click_type"])] += row["clicks"]
    if clicked != Counter({(str(day), click_type): int(n) for day, click_type, n in click_totals}):
        raise RuntimeError("download clicks do not reconcile with Gold click facts")

    fact_dates = {str(row["report_date"]) for row in rows[EVENTS] + rows[SESSIONS]}
    if fact_dates & zeros:
        raise RuntimeError("assumed zero-event date has Gold facts")
    days_in_scope = (end_date - start_date).days + 1
    if (not rows[EVENTS] or not rows[SESSIONS]) and len(zeros) != days_in_scope:
        raise RuntimeError("empty BI release scope")
    event_dates = {str(row["report_date"]) for row in rows[EVENTS]}
    if end_date.isoformat() not in event_dates | zeros:
        raise RuntimeError("requested date has no event facts")


def _stage(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, release: list, rows: dict[BiTable, list[dict]],
) -> None:
    for name in (*(table.name for table in RELEASE_TABLES), "daily_release_manifest"):
        run_sql(w, warehouse_id, f"DELETE FROM {_bi(catalog, name)} {RELEASE_FILTER}", release)
    for table in RELEASE_TABLES:
        insert_rows(w, warehouse_id, _bi(catalog, table.name), table.columns, rows[table])


def _check_staged(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, release: list, rows: dict[BiTable, list[dict]],
) -> None:
    measures = ",\n".join(
        f"(SELECT COUNT(*) FROM {_bi(catalog, table.name)} {RELEASE_FILTER}),\n"
        f"(SELECT COALESCE(SUM({table.total}), 0) FROM {_bi(catalog, table.name)} {RELEASE_FILTER})"
        for table in RELEASE_TABLES
    )
    observed = [int(value) for value in run_sql(w, warehouse_id, f"SELECT {measures}", release)[0]]
    expected = [
        value
        for table in RELEASE_TABLES
        for value in (len(rows[table]), sum(row[table.total] for row in rows[table]))
    ]
    if observed != expected:
        raise RuntimeError("staged BI release counts do not match Gold")


def _advance_pointer(
    w: WorkspaceClient,
    warehouse_id: str | None,
    catalog: str,
    release: list,
    start_date: date,
    end_date: date,
    manifest: dict[str, int],
) -> None:
    run_sql(
        w, warehouse_id,
        f"""INSERT INTO {_bi(catalog, 'daily_release_manifest')}
            (release_id, property_id, start_date, end_date,
             event_rows, session_rows, event_count, session_count, published_at)
            VALUES (:release_id, :property_id, CAST(:start_date AS DATE), CAST(:end_date AS DATE),
                    CAST(:event_rows AS BIGINT), CAST(:session_rows AS BIGINT),
                    CAST(:event_count AS BIGINT), CAST(:session_count AS BIGINT), current_timestamp())""",
        [*release, _param("start_date", start_date), _param("end_date", end_date),
         *[_param(key, value) for key, value in manifest.items()]],
    )
    run_sql(
        w, warehouse_id,
        f"""MERGE INTO {_bi(catalog, 'daily_release_pointer')} target
            USING (SELECT :property_id AS property_id, :release_id AS release_id) source
            ON target.property_id = source.property_id
            WHEN MATCHED THEN UPDATE SET release_id = source.release_id,
                                         published_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (property_id, release_id, published_at)
                                  VALUES (source.property_id, source.release_id, current_timestamp())""",
        release,
    )


def _published_summary(w: WorkspaceClient, warehouse_id: str | None, catalog: str, release: list) -> dict[str, int]:
    manifest = run_sql(
        w, warehouse_id,
        f"""SELECT event_rows, session_rows, event_count, session_count
            FROM {_bi(catalog, 'daily_release_manifest')} {RELEASE_FILTER}""",
        release,
    )
    if len(manifest) != 1:
        raise RuntimeError("current BI release has no unique manifest")
    staged = run_sql(
        w, warehouse_id,
        f"""SELECT
            (SELECT COUNT(*) FROM {_bi(catalog, ACQUISITION.name)} {RELEASE_FILTER}),
            (SELECT COUNT(*) FROM {_bi(catalog, CLICKS.name)} {RELEASE_FILTER})""",
        release,
    )
    summary = dict(zip(("event_rows", "session_rows", "event_count", "session_count"), map(int, manifest[0])))
    return {**summary, "acquisition_rows": int(staged[0][0]), "click_rows": int(staged[0][1])}


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish one validated daily BI release")
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE"))
    parser.add_argument("--warehouse-id", default=os.getenv("DATABRICKS_WAREHOUSE_ID"))
    parser.add_argument("--catalog", default="analytics_dev")
    parser.add_argument("--property-id", default=os.getenv("GA4_PROPERTY_ID"))
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    w = WorkspaceClient(profile=args.profile)
    started_here = _ensure_running(w, args.warehouse_id)
    try:
        result = publish(w, args.warehouse_id, args.catalog, args.property_id,
                         args.release_id, args.start_date, args.end_date)
        print(json.dumps({"release_id": args.release_id, **result}, sort_keys=True))
    finally:
        if started_here:
            w.warehouses.stop(id=args.warehouse_id)


if __name__ == "__main__":
    main()
