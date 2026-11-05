"""Bounded BigQuery source snapshots and canonical replay input."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from databricks.sdk import WorkspaceClient
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ga4_pipeline.gold.publish import REPO_ROOT, build_release, read_bronze_rows, retarget
from ga4_pipeline.ingestion.missing_exports import ASSUMED_ZERO_STATUS, MissingExportCheck
from ga4_pipeline.ingestion.runner import _param, run_sql, split_statements

_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
MAX_REPLAY_DAYS = 31


class SourceMissing(RuntimeError):
    pass


@dataclass(frozen=True)
class SourceDate:
    event_date: date
    rows: list[dict]
    table_modified: str
    content_hash: str
    estimated_bytes: int
    zero_event_evidence: dict | None = None


@dataclass(frozen=True)
class ReplayPlan:
    replay_id: str
    property_id: str
    start_date: date
    end_date: date
    reason: str
    source_dates: tuple[SourceDate, ...]
    prior_rows: int
    affected_event_keys: tuple[str, ...]
    affected_session_keys: tuple[str, ...]

    @property
    def source_rows(self) -> int:
        return sum(len(item.rows) for item in self.source_dates)

    @property
    def estimated_bytes(self) -> int:
        return sum(item.estimated_bytes for item in self.source_dates)


def dates_inclusive(start: date, end: date, max_days: int = MAX_REPLAY_DAYS) -> list[date]:
    count = (end - start).days + 1
    if count < 1 or count > max_days:
        raise ValueError(f"replay scope must cover 1–{max_days} days")
    return [start + timedelta(days=offset) for offset in range(count)]


def normal_window(today: date, lookback_days: int = 3) -> tuple[date, date]:
    if lookback_days < 0 or lookback_days >= MAX_REPLAY_DAYS:
        raise ValueError("lookback_days must be between 0 and 30")
    return today - timedelta(days=lookback_days), today


def daily_window(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str,
    today: date, lookback_days: int = 3,
) -> tuple[date, date]:
    if not _IDENTIFIER.fullmatch(catalog):
        raise ValueError("invalid catalog")
    start, end = normal_window(today, lookback_days)
    rows = run_sql(
        w, warehouse_id,
        f"""SELECT CAST(MAX(end_date) AS STRING) FROM `{catalog}`.ops.replay_manifest
            WHERE property_id = :property_id AND status = 'COMPLETED'
              AND reason = 'scheduled daily reconciliation'""",
        [_param("property_id", property_id)],
    )
    if rows and rows[0][0] is not None:
        start = min(start, date.fromisoformat(str(rows[0][0])) + timedelta(days=1))
    dates_inclusive(start, end)
    return start, end


def _canonical(row: dict) -> str:
    return json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def _content_hash(rows: list[dict]) -> str:
    payload = "\n".join(sorted(_canonical(row) for row in rows))
    return hashlib.sha256(payload.encode()).hexdigest()


def _without_connector_fields(row: dict) -> dict:
    return {key: value for key, value in row.items() if not key.startswith("_databricks_")}


def _source_date(row: dict) -> date:
    raw = str(row.get("event_date", ""))
    if not re.fullmatch(r"\d{8}", raw):
        raise ValueError(f"source row has invalid event_date: {raw!r}")
    return date.fromisoformat(f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}")


class BigQuerySource:
    def __init__(
        self, project: str, dataset: str, location: str = "australia-southeast2", credentials=None,
        missing_export_check: MissingExportCheck | None = None,
    ):
        if not re.fullmatch(r"[A-Za-z0-9-]+", project) or not _IDENTIFIER.fullmatch(dataset):
            raise ValueError("invalid BigQuery project or dataset")
        self.project = project
        self.dataset = dataset
        self.location = location
        self.client = bigquery.Client(project=project, location=location, credentials=credentials)
        self.missing_export_check = missing_export_check

    def snapshot(self, event_date: date) -> SourceDate:
        table_id = f"{self.project}.{self.dataset}.events_{event_date:%Y%m%d}"
        try:
            before = self.client.get_table(table_id)
        except NotFound:
            evidence = (self.missing_export_check.record_missing(event_date)
                        if self.missing_export_check else None)
            if evidence is None:
                raise SourceMissing(f"SOURCE_MISSING: {table_id}") from None
            try:
                self.client.get_table(table_id)
            except NotFound:
                return SourceDate(event_date, [], ASSUMED_ZERO_STATUS, _content_hash([]), 0, evidence)
            raise RuntimeError(f"source table appeared during zero-event check: {table_id}")
        query = f"SELECT TO_JSON_STRING(t) AS row_json FROM `{table_id}` AS t"
        dry_run = self.client.query(
            query,
            job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False),
            location=self.location,
        )
        rows = [
            json.loads(item.row_json)
            for item in self.client.query(
                query,
                job_config=bigquery.QueryJobConfig(use_query_cache=False),
                location=self.location,
            ).result()
        ]
        after = self.client.get_table(table_id)
        if before.modified != after.modified or before.etag != after.etag:
            raise RuntimeError(f"source table changed while reading {table_id}; retry replay")
        if any(_source_date(row) != event_date for row in rows):
            raise ValueError(f"source event_date differs from table date in {table_id}")
        if self.missing_export_check is not None:
            self.missing_export_check.record_present(event_date)
        return SourceDate(
            event_date=event_date,
            rows=rows,
            table_modified=after.modified.astimezone(UTC).isoformat(),
            content_hash=_content_hash(rows),
            estimated_bytes=int(dry_run.total_bytes_processed or 0),
        )


def _tables_present(w: WorkspaceClient, warehouse_id: str | None, catalog: str) -> bool:
    rows = run_sql(
        w,
        warehouse_id,
        f"""SELECT table_schema, table_name FROM `{catalog}`.information_schema.tables
            WHERE (table_schema = 'ops' AND table_name = 'replay_manifest')
               OR (table_schema = 'restricted_staging' AND table_name = 'ga4_replay_rows')""",
    )
    if not rows:
        return False
    if len(rows) != 2:
        raise RuntimeError("replay tables are only partly initialized")
    return True


def active_snapshots(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str
) -> dict[str, tuple[str, int, str]]:
    if not _tables_present(w, warehouse_id, catalog):
        return {}
    rows = run_sql(
        w,
        warehouse_id,
        f"""SELECT replay_id, CAST(start_date AS STRING), CAST(end_date AS STRING),
                   source_snapshot_json
            FROM `{catalog}`.ops.replay_manifest
            WHERE property_id = :property_id AND status = 'COMPLETED'
            ORDER BY completed_at_utc, replay_id""",
        [_param("property_id", property_id)],
    )
    selected: dict[str, tuple[str, int, str]] = {}
    for replay_id, start_text, end_text, evidence_text in rows:
        evidence = json.loads(evidence_text)
        for day in dates_inclusive(date.fromisoformat(start_text), date.fromisoformat(end_text)):
            detail = evidence[day.isoformat()]
            selected[day.isoformat()] = (
                str(replay_id),
                int(detail["rows"]),
                str(detail["content_hash"]),
            )
    return selected


def active_zero_event_dates(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str
) -> tuple[date, ...]:
    rows = run_sql(
        w, warehouse_id,
        f"""SELECT source_snapshot_json FROM `{catalog}`.ops.replay_manifest
            WHERE property_id = :property_id AND status = 'COMPLETED'
            ORDER BY completed_at_utc, replay_id""",
        [_param("property_id", property_id)],
    )
    selected = {}
    for (raw,) in rows:
        for day, evidence in json.loads(raw).items():
            proof = evidence.get("zero_event_evidence", {})
            selected[day] = (evidence["rows"] == 0
                             and proof.get("status") == ASSUMED_ZERO_STATUS
                             and proof.get("missing_checks", 0) >= 1
                             and proof.get("event_count") == 0
                             and proof.get("property_id") == property_id
                             and proof.get("event_date") == day)
    return tuple(date.fromisoformat(day) for day in sorted(selected) if selected[day])


def initialize(w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str) -> None:
    for statement in split_statements((REPO_ROOT / "sql" / "010_replay.sql").read_text()):
        run_sql(w, warehouse_id, retarget(statement, catalog))
    run_sql(
        w,
        warehouse_id,
        f"""MERGE INTO `{catalog}`.ops.replay_lock AS target
            USING (SELECT :property_id AS property_id) AS source
            ON target.property_id = source.property_id
            WHEN NOT MATCHED THEN INSERT (property_id, replay_id, acquired_at_utc)
            VALUES (source.property_id, NULL, NULL)""",
        [_param("property_id", property_id)],
    )
    rows = run_sql(
        w,
        warehouse_id,
        f"SELECT COUNT(*) FROM `{catalog}`.ops.replay_lock WHERE property_id = :property_id",
        [_param("property_id", property_id)],
    )
    if int(rows[0][0]) != 1:
        raise RuntimeError("replay lock must have exactly one row per property")


def _snapshot_evidence(plan: ReplayPlan) -> str:
    return json.dumps(
        {
            item.event_date.isoformat(): {
                "rows": len(item.rows),
                "content_hash": item.content_hash,
                "table_modified": item.table_modified,
                "estimated_bytes": item.estimated_bytes,
                **({"zero_event_evidence": item.zero_event_evidence}
                   if item.zero_event_evidence is not None else {}),
            }
            for item in plan.source_dates
        },
        sort_keys=True,
    )


def apply_plan(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, plan: ReplayPlan, *, lock_held: bool = False
) -> bool:
    """Stage an immutable scope and activate it with one final manifest insert.

    Returns False for a completed replay ID; a failed attempt can be retried with the same ID.
    """
    existing = run_sql(
        w,
        warehouse_id,
        f"""SELECT source_snapshot_json FROM `{catalog}`.ops.replay_manifest
            WHERE replay_id = :replay_id""",
        [_param("replay_id", plan.replay_id)],
    )
    evidence = _snapshot_evidence(plan)
    if existing:
        if len(existing) != 1 or str(existing[0][0]) != evidence:
            raise RuntimeError("replay ID already exists with different source evidence")
        return False
    if not lock_held:
        claim_lock(w, warehouse_id, catalog, plan.property_id, plan.replay_id)
    started_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    params = [_param("property_id", plan.property_id), _param("replay_id", plan.replay_id)]
    stage = f"`{catalog}`.restricted_staging.ga4_replay_rows"
    try:
        run_sql(
            w,
            warehouse_id,
            f"DELETE FROM {stage} WHERE replay_id = :replay_id AND property_id = :property_id",
            params,
        )
        staged_rows: list[tuple[date, int, str, str]] = []
        for source_date in plan.source_dates:
            for row in source_date.rows:
                canonical = _canonical(row)
                staged_rows.append(
                    (
                        source_date.event_date,
                        len(staged_rows) + 1,
                        hashlib.sha256(canonical.encode()).hexdigest(),
                        canonical,
                    )
                )
        chunk_size = 1000 if warehouse_id is None else 20
        for start in range(0, len(staged_rows), chunk_size):
            chunk = staged_rows[start : start + chunk_size]
            values = []
            insert_params = [*params]
            for index, (day, ordinal, row_hash, canonical) in enumerate(chunk):
                values.append(
                    f"(:replay_id, :property_id, CAST(:day_{index} AS DATE),"
                    f" CAST(:ordinal_{index} AS BIGINT), :hash_{index}, :json_{index})"
                )
                insert_params.extend(
                    [
                        _param(f"day_{index}", day.isoformat()),
                        _param(f"ordinal_{index}", ordinal),
                        _param(f"hash_{index}", row_hash),
                        _param(f"json_{index}", canonical),
                    ]
                )
            run_sql(
                w,
                warehouse_id,
                f"""INSERT INTO {stage}
                    (replay_id, property_id, event_date, row_ordinal, row_hash, row_json)
                    VALUES {", ".join(values)}""",
                insert_params,
            )
        stored = run_sql(
            w,
            warehouse_id,
            f"""SELECT CAST(event_date AS STRING), row_json FROM {stage}
                WHERE replay_id = :replay_id AND property_id = :property_id""",
            params,
        )
        for source_date in plan.source_dates:
            actual = [json.loads(raw) for day, raw in stored if day == source_date.event_date.isoformat()]
            if len(actual) != len(source_date.rows) or _content_hash(actual) != source_date.content_hash:
                raise RuntimeError(f"staged snapshot failed verification for {source_date.event_date}")
        run_sql(
            w,
            warehouse_id,
            f"""INSERT INTO `{catalog}`.ops.replay_manifest
                (replay_id, property_id, start_date, end_date, reason, status,
                 started_at_utc, completed_at_utc, source_snapshot_json,
                 estimated_bytes, source_row_count, prior_row_count,
                 affected_event_keys_json, affected_session_keys_json)
                VALUES (:replay_id, :property_id, CAST(:start_date AS DATE),
                        CAST(:end_date AS DATE), :reason, 'COMPLETED',
                        CAST(:started_at AS TIMESTAMP), current_timestamp(), :evidence,
                        CAST(:estimated_bytes AS BIGINT), CAST(:source_rows AS BIGINT),
                        CAST(:prior_rows AS BIGINT), :event_keys, :session_keys)""",
            [
                *params,
                _param("start_date", plan.start_date.isoformat()),
                _param("end_date", plan.end_date.isoformat()),
                _param("reason", plan.reason),
                _param("started_at", started_at),
                _param("evidence", evidence),
                _param("estimated_bytes", plan.estimated_bytes),
                _param("source_rows", plan.source_rows),
                _param("prior_rows", plan.prior_rows),
                _param("event_keys", json.dumps(plan.affected_event_keys)),
                _param("session_keys", json.dumps(plan.affected_session_keys)),
            ],
        )
    finally:
        if not lock_held:
            release_lock(w, warehouse_id, catalog, plan.property_id, plan.replay_id)
    return True


def claim_lock(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str, owner_id: str
) -> None:
    lock = f"`{catalog}`.ops.replay_lock"
    params = [_param("property_id", property_id), _param("replay_id", owner_id)]
    run_sql(
        w,
        warehouse_id,
        f"""UPDATE {lock} SET replay_id = :replay_id, acquired_at_utc = current_timestamp()
            WHERE property_id = :property_id AND replay_id IS NULL""",
        params,
    )
    owner = run_sql(
        w,
        warehouse_id,
        f"SELECT replay_id FROM {lock} WHERE property_id = :property_id",
        [_param("property_id", property_id)],
    )
    if len(owner) != 1 or owner[0][0] != owner_id:
        raise RuntimeError("another replay or publication holds the property lock")


def release_lock(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, property_id: str, owner_id: str
) -> None:
    run_sql(
        w,
        warehouse_id,
        f"""UPDATE `{catalog}`.ops.replay_lock
            SET replay_id = NULL, acquired_at_utc = NULL
            WHERE property_id = :property_id AND replay_id = :replay_id""",
        [_param("property_id", property_id), _param("replay_id", owner_id)],
    )


def lock_available(w: WorkspaceClient, warehouse_id: str | None, catalog: str) -> bool:
    rows = run_sql(
        w,
        warehouse_id,
        f"""SELECT COUNT(*) FROM `{catalog}`.information_schema.tables
            WHERE table_schema = 'ops' AND table_name = 'replay_lock'""",
    )
    return int(rows[0][0]) == 1


def read_effective_rows(
    w: WorkspaceClient,
    warehouse_id: str | None,
    bronze_table: str,
    catalog: str,
    property_id: str,
) -> list[dict]:
    bronze = [_without_connector_fields(row) for row in read_bronze_rows(w, warehouse_id, bronze_table)]
    selected = active_snapshots(w, warehouse_id, catalog, property_id)
    if not selected:
        return bronze
    wanted_ids = sorted({item[0] for item in selected.values()})
    placeholders = ", ".join(f":id_{index}" for index in range(len(wanted_ids)))
    staged = run_sql(
        w,
        warehouse_id,
        f"""SELECT replay_id, CAST(event_date AS STRING), row_json
            FROM `{catalog}`.restricted_staging.ga4_replay_rows
            WHERE property_id = :property_id AND replay_id IN ({placeholders})
            ORDER BY replay_id, event_date, row_ordinal""",
        [_param("property_id", property_id)]
        + [_param(f"id_{index}", value) for index, value in enumerate(wanted_ids)],
    )
    by_day: dict[str, list[dict]] = {day: [] for day in selected}
    for replay_id, day, raw in staged:
        if selected.get(day, (None,))[0] == replay_id:
            by_day[day].append(json.loads(raw))
    for day, (_, expected_count, expected_hash) in selected.items():
        if len(by_day[day]) != expected_count or _content_hash(by_day[day]) != expected_hash:
            raise RuntimeError(f"incomplete replay rows for {day}")
    return [row for row in bronze if _source_date(row).isoformat() not in selected] + [
        row for rows in by_day.values() for row in rows
    ]


def make_plan(
    replay_id: str,
    property_id: str,
    start_date: date,
    end_date: date,
    reason: str,
    prior_rows: list[dict],
    source_dates: list[SourceDate],
) -> ReplayPlan:
    expected = dates_inclusive(start_date, end_date)
    if [item.event_date for item in source_dates] != expected:
        raise ValueError("source snapshots do not cover the requested dates in order")
    if not reason.strip():
        raise ValueError("replay reason is required")
    if any(_source_date(row) != item.event_date for item in source_dates for row in item.rows):
        raise ValueError("source snapshot contains a row outside its date")
    changed_days = set(expected)
    replacement = replace_window(prior_rows, source_dates)
    old_release = build_release(prior_rows, property_id)
    new_release = build_release(replacement, property_id)
    old_events = {row["event_key"]: _canonical(row) for row in old_release.silver_events}
    new_events = {row["event_key"]: _canonical(row) for row in new_release.silver_events}
    old_sessions = {row["session_key"]: _canonical(row) for row in old_release.sessions}
    new_sessions = {row["session_key"]: _canonical(row) for row in new_release.sessions}
    return ReplayPlan(
        replay_id=replay_id,
        property_id=property_id,
        start_date=start_date,
        end_date=end_date,
        reason=reason.strip(),
        source_dates=tuple(source_dates),
        prior_rows=sum(_source_date(row) in changed_days for row in prior_rows),
        affected_event_keys=tuple(sorted(key for key in old_events.keys() | new_events.keys() if old_events.get(key) != new_events.get(key))),
        affected_session_keys=tuple(sorted(key for key in old_sessions.keys() | new_sessions.keys() if old_sessions.get(key) != new_sessions.get(key))),
    )


def replace_window(prior_rows: list[dict], source_dates: list[SourceDate]) -> list[dict]:
    changed_days = {item.event_date for item in source_dates}
    return [row for row in prior_rows if _source_date(row) not in changed_days] + [
        row for item in source_dates for row in item.rows
    ]


def new_replay_id() -> str:
    return str(uuid.uuid4())
