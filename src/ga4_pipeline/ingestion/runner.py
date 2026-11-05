"""Workspace operations for deploying and running the GA4 daily Bronze ingestion.

Bronze is connector-managed, so this module never writes to it; run records go to ``ops`` tables.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import (
    StartUpdateCause,
    UpdateInfoState,
)
from databricks.sdk.service.sql import (
    StatementParameterListItem,
)

from ga4_pipeline.sql_execution import execute

from . import schema_drift
from .schema_drift import Comparison
from .spec import to_pipeline_spec

TERMINAL_UPDATE_STATES = {
    UpdateInfoState.COMPLETED,
    UpdateInfoState.FAILED,
    UpdateInfoState.CANCELED,
}
POLL_SECONDS = 20


@dataclass(frozen=True)
class RunResult:
    run_id: str
    pipeline_id: str
    update_id: str
    status: str
    started_at: datetime
    ended_at: datetime | None
    destination_table: str
    row_count: int | None
    date_counts: dict[str, int] | None
    schema_fingerprint: str | None
    drift: Comparison | None = None


@dataclass(frozen=True)
class SchemaReport:
    observed_fingerprint: str | None
    comparisons: tuple[Comparison, ...]

    @property
    def compatible(self) -> bool:
        return all(comparison.compatible for comparison in self.comparisons)


def connect(profile: str) -> WorkspaceClient:
    return WorkspaceClient(profile=profile)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def run_sql(
    w: WorkspaceClient,
    warehouse_id: str | None,
    statement: str,
    parameters: list[StatementParameterListItem] | None = None,
    timeout_s: int = 300,
) -> list[list[object]]:
    return execute(w, warehouse_id, statement, parameters, timeout_s)[1]


def _param(name: str, value: object) -> StatementParameterListItem:
    return StatementParameterListItem(name=name, type="STRING", value="" if value is None else str(value))


def split_statements(text: str) -> list[str]:
    statements: list[str] = []
    lines: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            continue
        lines.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(lines).strip().rstrip(";").strip())
            lines = []
    tail = "\n".join(lines).strip()
    if tail:
        statements.append(tail)
    return [statement for statement in statements if statement]


def init(w: WorkspaceClient, warehouse_id: str | None, sql_files: list[Path]) -> list[str]:
    executed: list[str] = []
    for sql_file in sql_files:
        for statement in split_statements(sql_file.read_text()):
            run_sql(w, warehouse_id, statement)
            executed.append(f"{sql_file.name}: {statement.splitlines()[0][:80]}")
    return executed


def find_pipeline(w: WorkspaceClient, name: str) -> str | None:
    for pipeline in w.pipelines.list_pipelines():
        if pipeline.name == name and pipeline.pipeline_id:
            return pipeline.pipeline_id
    return None


def deploy(w: WorkspaceClient, spec) -> str:
    definition = to_pipeline_spec(spec).ingestion_definition
    pipeline_id = find_pipeline(w, spec.pipeline_name)
    if pipeline_id:
        w.pipelines.update(
            pipeline_id,
            name=spec.pipeline_name,
            catalog=spec.destination_catalog,
            schema=spec.destination_schema,
            ingestion_definition=definition,
        )
    else:
        pipeline_id = w.pipelines.create(
            name=spec.pipeline_name,
            catalog=spec.destination_catalog,
            schema=spec.destination_schema,
            ingestion_definition=definition,
        ).pipeline_id
    return pipeline_id


def resolve_destination_table(w: WorkspaceClient, spec) -> str:
    candidates = [family.destination_table for family in spec.table_families]
    candidates += [family.name for family in spec.table_families if family.name not in candidates]
    present = {
        table.name
        for table in w.tables.list(catalog_name=spec.destination_catalog, schema_name=spec.destination_schema)
    }
    for candidate in candidates:
        if candidate in present:
            return candidate
    raise RuntimeError(
        f"no destination table found in {spec.destination_catalog}.{spec.destination_schema};"
        f" looked for {candidates}"
    )


def _qualified(catalog: str, schema: str, table: str) -> str:
    return f"`{catalog}`.`{schema}`.`{table}`"


def table_stats(w: WorkspaceClient, warehouse_id: str | None, qualified_name: str) -> tuple[int, dict[str, int]]:
    total_rows = run_sql(w, warehouse_id, f"SELECT COUNT(*) FROM {qualified_name}")
    total = int(total_rows[0][0]) if total_rows else 0
    date_rows = run_sql(
        w,
        warehouse_id,
        f"SELECT event_date, COUNT(*) FROM {qualified_name} GROUP BY event_date ORDER BY event_date",
    )
    counts = {str(row[0]): int(row[1]) for row in date_rows}
    return total, counts


def schema_fingerprint(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, schema: str, table: str
) -> str | None:
    rows = run_sql(
        w,
        warehouse_id,
        f"""
        SELECT SHA2(ARRAY_JOIN(ARRAY_SORT(ARRAY_AGG(CONCAT(column_name, ':', full_data_type))), ','), 256)
        FROM `{catalog}`.`information_schema`.`columns`
        WHERE table_catalog = :catalog AND table_schema = :schema AND table_name = :table
        """,
        [
            _param("catalog", catalog),
            _param("schema", schema),
            _param("table", table),
        ],
    )
    return str(rows[0][0]) if rows and rows[0][0] else None


def observed_fields(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, schema: str, table: str
) -> dict[str, str]:
    rows = run_sql(
        w,
        warehouse_id,
        f"""
        SELECT column_name, full_data_type
        FROM `{catalog}`.`information_schema`.`columns`
        WHERE table_catalog = :catalog AND table_schema = :schema AND table_name = :table
        ORDER BY column_name
        """,
        [
            _param("catalog", catalog),
            _param("schema", schema),
            _param("table", table),
        ],
    )
    return {str(row[0]): str(row[1]) for row in rows}


def observed_param_keys(
    w: WorkspaceClient, warehouse_id: str | None, qualified_name: str
) -> set[str]:
    rows = run_sql(
        w,
        warehouse_id,
        f"SELECT DISTINCT p.col.key FROM {qualified_name} LATERAL VIEW EXPLODE(event_params) p",
    )
    return {str(row[0]) for row in rows if row[0] is not None}


def last_schema_version(
    w: WorkspaceClient, warehouse_id: str | None, catalog: str, schema: str, table: str
) -> tuple[str, dict[str, str]] | None:
    rows = run_sql(
        w,
        warehouse_id,
        f"""
        SELECT observed_schema_hash, observed_fields_json
        FROM `{catalog}`.`ops`.`schema_versions`
        WHERE destination_catalog = :catalog AND destination_schema = :schema
          AND destination_table = :table AND compatibility_class = 'schema_version'
        ORDER BY detection_time_utc DESC
        LIMIT 1
        """,
        [
            _param("catalog", catalog),
            _param("schema", schema),
            _param("table", table),
        ],
    )
    if not rows:
        return None
    return str(rows[0][0]), json.loads(str(rows[0][1]))


def _iso_date(event_date: str) -> str:
    """BigQuery-style YYYYMMDD to ISO YYYY-MM-DD for DATE casts."""
    text = str(event_date)
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    return text


def record_schema_version(
    w: WorkspaceClient,
    warehouse_id: str | None,
    spec,
    result: RunResult,
    comparison: Comparison,
    observed_fields_map: dict[str, str],
    baseline_kind: str,
    baseline_hash: str | None,
) -> None:
    ops_table = f"`{spec.destination_catalog}`.`ops`.`schema_versions`"
    date_keys = sorted(result.date_counts) if result.date_counts else []
    common = {
        "id": str(uuid.uuid4()),
        "run_id": result.run_id,
        "update_id": result.update_id,
        "catalog": spec.destination_catalog,
        "schema": spec.destination_schema,
        "table": result.destination_table,
        "family": ",".join(family.name for family in spec.table_families),
        "date_min": _iso_date(date_keys[0]) if date_keys else "",
        "date_max": _iso_date(date_keys[-1]) if date_keys else "",
        "detected": _iso(_utcnow()),
        "contract_version": str(comparison.contract_version),
        "observed_hash": schema_drift.fingerprint_fields(observed_fields_map),
        "baseline_hash": baseline_hash or "",
        "baseline_kind": baseline_kind,
        "fields_json": json.dumps(observed_fields_map),
    }

    def insert(**extra: object) -> None:
        run_sql(
            w,
            warehouse_id,
            f"""
            INSERT INTO {ops_table}
              (schema_version_id, run_id, pipeline_update_id,
               destination_catalog, destination_schema, destination_table,
               source_family, source_date_min, source_date_max, detection_time_utc,
               contract_version, observed_schema_hash, baseline_schema_hash,
               baseline_kind, observed_fields_json,
               field_path, observed_type, baseline_type,
               compatibility_class, compatibility_result, detail)
            VALUES
              (:id, :run_id, :update_id,
               :catalog, :schema, :table,
               :family, CAST(NULLIF(:date_min, '') AS DATE), CAST(NULLIF(:date_max, '') AS DATE),
               CAST(:detected AS TIMESTAMP),
               CAST(:contract_version AS INT), :observed_hash, NULLIF(:baseline_hash, ''),
               :baseline_kind, :fields_json,
               NULLIF(:field_path, ''), NULLIF(:observed_type, ''), NULLIF(:baseline_type, ''),
               :class, :result, NULLIF(:detail, ''))
            """,
            [_param(name, value) for name, value in {**common, **extra}.items()],
        )

    insert(
        field_path="",
        observed_type="",
        baseline_type="",
        **{
            "class": schema_drift.CLASS_SCHEMA_VERSION,
            "result": (
                schema_drift.RESULT_COMPATIBLE
                if comparison.compatible
                else schema_drift.RESULT_INCOMPATIBLE
            ),
            "detail": comparison.summary(),
        },
    )
    for finding in comparison.findings:
        insert(
            field_path=finding.field_path,
            observed_type=finding.observed_type or "",
            baseline_type=finding.baseline_type or "",
            **{
                "class": finding.compatibility_class,
                "result": finding.compatibility_result,
                "detail": finding.detail,
            },
        )


def evaluate_drift(
    w: WorkspaceClient,
    warehouse_id: str | None,
    spec,
    result: RunResult,
) -> Comparison | None:
    """Classify schema drift after a completed run and record a new version.

    Returns the recorded comparison, or None when the schema version is unchanged.
    """
    fields = observed_fields(
        w, warehouse_id, spec.destination_catalog, spec.destination_schema, result.destination_table
    )
    if not fields:
        return None
    observed_hash = schema_drift.fingerprint_fields(fields)
    observed_tree = schema_drift.tree_from_fields(fields)
    params = observed_param_keys(
        w,
        warehouse_id,
        _qualified(spec.destination_catalog, spec.destination_schema, result.destination_table),
    )
    previous = last_schema_version(
        w, warehouse_id, spec.destination_catalog, spec.destination_schema, result.destination_table
    )
    if previous is None:
        comparison = schema_drift.compare_to_contract(
            observed_tree, params, observed_fingerprint=observed_hash
        )
        record_schema_version(
            w, warehouse_id, spec, result, comparison, fields,
            baseline_kind=schema_drift.BASELINE_CONTRACT, baseline_hash=None,
        )
        return comparison
    previous_hash, previous_fields = previous
    if previous_hash == observed_hash:
        return None
    previous_tree = schema_drift.tree_from_fields(previous_fields)
    comparison = schema_drift.compare_to_previous(
        previous_tree, observed_tree, set(), params, previous_hash, observed_hash
    )
    record_schema_version(
        w, warehouse_id, spec, result, comparison, fields,
        baseline_kind=schema_drift.BASELINE_PREVIOUS_RUN, baseline_hash=previous_hash,
    )
    return comparison


def check_schema(w: WorkspaceClient, spec, warehouse_id: str | None) -> SchemaReport:
    """Read-only drift report for the deployed Bronze table; records nothing."""
    destination_table = resolve_destination_table(w, spec)
    fields = observed_fields(
        w, warehouse_id, spec.destination_catalog, spec.destination_schema, destination_table
    )
    if not fields:
        return SchemaReport(observed_fingerprint=None, comparisons=())
    observed_hash = schema_drift.fingerprint_fields(fields)
    observed_tree = schema_drift.tree_from_fields(fields)
    params = observed_param_keys(
        w, warehouse_id, _qualified(spec.destination_catalog, spec.destination_schema, destination_table)
    )
    comparisons = [
        schema_drift.compare_to_contract(observed_tree, params, observed_fingerprint=observed_hash)
    ]
    previous = last_schema_version(
        w, warehouse_id, spec.destination_catalog, spec.destination_schema, destination_table
    )
    if previous and previous[0] != observed_hash:
        previous_tree = schema_drift.tree_from_fields(previous[1])
        comparisons.append(
            schema_drift.compare_to_previous(
                previous_tree, observed_tree, set(), params, previous[0], observed_hash
            )
        )
    return SchemaReport(observed_fingerprint=observed_hash, comparisons=tuple(comparisons))


def start_and_wait(
    w: WorkspaceClient,
    pipeline_id: str,
    full_refresh: bool = False,
    timeout_s: int = 1800,
) -> tuple[str, UpdateInfoState]:
    update_id = w.pipelines.start_update(
        pipeline_id, full_refresh=full_refresh or None, cause=StartUpdateCause.USER_ACTION
    ).update_id
    if not update_id:
        raise RuntimeError("pipeline did not return an update id")
    deadline = time.monotonic() + timeout_s
    while True:
        update = w.pipelines.get_update(pipeline_id, update_id).update
        state = update.state
        if state in TERMINAL_UPDATE_STATES:
            return update_id, state
        if time.monotonic() > deadline:
            raise RuntimeError(f"update {update_id} timed out in state {state}")
        time.sleep(POLL_SECONDS)


def record_run(
    w: WorkspaceClient,
    warehouse_id: str | None,
    spec,
    result: RunResult,
    notes: str | None,
) -> None:
    ops_table = f"`{spec.destination_catalog}`.`ops`.`ingestion_runs`"
    run_sql(
        w,
        warehouse_id,
        f"""
        INSERT INTO {ops_table}
          (run_id, pipeline_id, pipeline_update_id, connection_name, property_id,
           source_catalog, source_schema, source_table_families,
           requested_window_start, requested_window_end, started_at_utc, ended_at_utc, status,
           destination_catalog, destination_schema, destination_table,
           destination_row_count, destination_date_counts_json, destination_schema_fingerprint,
           source_evidence_json, notes)
        VALUES
          (:run_id, :pipeline_id, :pipeline_update_id, :connection_name, :property_id,
           :source_catalog, :source_schema, :table_families,
           NULLIF(:window_start, ''), NULLIF(:window_end, ''),
           CAST(:started_at AS TIMESTAMP), CAST(NULLIF(:ended_at, '') AS TIMESTAMP), :status,
           :destination_catalog, :destination_schema, :destination_table,
           CAST(NULLIF(:row_count, '') AS BIGINT), NULLIF(:date_counts, ''),
           NULLIF(:fingerprint, ''), NULLIF(:source_evidence, ''), NULLIF(:notes, ''))
        """,
        [
            _param("run_id", result.run_id),
            _param("pipeline_id", result.pipeline_id),
            _param("pipeline_update_id", result.update_id),
            _param("connection_name", spec.connection_name),
            _param("property_id", spec.property_id),
            _param("source_catalog", spec.source_catalog),
            _param("source_schema", spec.source_schema),
            _param("table_families", ",".join(family.name for family in spec.table_families)),
            _param("window_start", None),
            _param("window_end", None),
            _param("started_at", _iso(result.started_at)),
            _param("ended_at", _iso(result.ended_at) if result.ended_at else None),
            _param("status", result.status),
            _param("destination_catalog", spec.destination_catalog),
            _param("destination_schema", spec.destination_schema),
            _param("destination_table", result.destination_table),
            _param("row_count", result.row_count),
            _param("date_counts", json.dumps(result.date_counts) if result.date_counts else None),
            _param("fingerprint", result.schema_fingerprint),
            _param("source_evidence", None),
            _param("notes", notes),
        ],
    )


def run(
    w: WorkspaceClient,
    spec,
    warehouse_id: str | None,
    full_refresh: bool = False,
    notes: str | None = None,
    timeout_s: int = 1800,
    run_id: str | None = None,
) -> RunResult:
    pipeline_id = find_pipeline(w, spec.pipeline_name)
    if not pipeline_id:
        raise RuntimeError(f"pipeline {spec.pipeline_name!r} is not deployed; run deploy first")
    started_at = _utcnow()
    update_id, state = start_and_wait(w, pipeline_id, full_refresh=full_refresh, timeout_s=timeout_s)
    ended_at = _utcnow()
    status = state.value if state else "UNKNOWN"
    row_count: int | None = None
    date_counts: dict[str, int] | None = None
    fingerprint: str | None = None
    destination_table: str | None = None
    drift: Comparison | None = None
    if state == UpdateInfoState.COMPLETED:
        destination_table = resolve_destination_table(w, spec)
        qualified = _qualified(spec.destination_catalog, spec.destination_schema, destination_table)
        row_count, date_counts = table_stats(w, warehouse_id, qualified)
        fingerprint = schema_fingerprint(
            w, warehouse_id, spec.destination_catalog, spec.destination_schema, destination_table
        )
    result = RunResult(
        run_id=run_id or str(uuid.uuid4()),
        pipeline_id=pipeline_id,
        update_id=update_id,
        status=status,
        started_at=started_at,
        ended_at=ended_at,
        destination_table=destination_table or "(unresolved)",
        row_count=row_count,
        date_counts=date_counts,
        schema_fingerprint=fingerprint,
    )
    record_run(w, warehouse_id, spec, result, notes)
    if state == UpdateInfoState.COMPLETED:
        drift = evaluate_drift(w, warehouse_id, spec, result)
    return replace(result, drift=drift)


def status(w: WorkspaceClient, pipeline_name: str) -> str:
    pipeline_id = find_pipeline(w, pipeline_name)
    if not pipeline_id:
        return f"{pipeline_name}: not deployed"
    pipeline = w.pipelines.get(pipeline_id)
    lines = [f"{pipeline_name}: {pipeline_id} state={pipeline.state.value}"]
    for update in (pipeline.latest_updates or [])[:3]:
        lines.append(f"  update {update.update_id} {update.state.value if update.state else None}")
    return "\n".join(lines)
