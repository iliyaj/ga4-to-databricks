"""Publish Silver sessions and Gold facts as a full rebuild, validating every table first.

Tables are replaced one at a time, so a failure part-way is fixed by rerunning the same command.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    StatementParameterListItem,
)

from ga4_pipeline.gold.dimensions import build_dimensions
from ga4_pipeline.gold.fact_download_clicks import build_fact_download_clicks
from ga4_pipeline.gold.fact_events import build_fact_events
from ga4_pipeline.gold.fact_sessions import build_fact_sessions
from ga4_pipeline.gold.table_writer import insert_rows
from ga4_pipeline.gold.write_contracts import (
    ATTRIBUTION_COLUMNS,
    CLICK_FACT_COLUMNS,
    DIMENSION_COLUMNS,
    DOWNLOAD_CLICK_COLUMNS,
    EVENT_FACT_COLUMNS,
    SESSION_COLUMNS,
    SESSION_FACT_COLUMNS,
    SILVER_EVENT_COLUMNS,
    SILVER_PARAM_COLUMNS,
)
from ga4_pipeline.silver.attribution import build_attribution
from ga4_pipeline.silver.download_clicks import build_download_clicks
from ga4_pipeline.silver.events import transform_events
from ga4_pipeline.silver.sessions import build_sessions
from ga4_pipeline.sql_execution import execute

REPO_ROOT = Path(__file__).resolve().parents[3]
if not (REPO_ROOT / "sql").exists():
    REPO_ROOT = Path(__file__).resolve().parents[1]
DDL_FILES = (
    "sql/005_gold_dimensions.sql",
    "sql/006_gold_fact_events.sql",
    "sql/007_silver_events.sql",
    "sql/008_silver_sessions.sql",
    "sql/009_gold_fact_sessions.sql",
    "sql/011_silver_download_clicks.sql",
    "sql/012_silver_traffic_attribution.sql",
    "sql/013_gold_fact_download_clicks.sql",
)

VALUE_FIELDS = ("string_value", "int_value", "float_value", "double_value")

@dataclass(frozen=True)
class Release:
    """Everything a publication writes, built and validated before any write."""

    property_id: str
    silver_events: list[dict]
    silver_params: list[dict]
    silver_events_diagnostics: dict
    download_clicks: list[dict]
    download_click_diagnostics: dict
    sessions: list[dict]
    event_session_keys: dict[str, str]
    session_diagnostics: dict
    attribution: list[dict]
    attribution_diagnostics: dict
    dimensions: object
    event_facts: list[dict]
    event_fact_diagnostics: dict
    session_facts: list[dict]
    session_fact_diagnostics: dict
    click_facts: list[dict] = field(default_factory=list)
    validation: dict = field(default_factory=dict)


def build_release(bronze_rows: list[dict], property_id: str) -> Release:
    """Canonical events -> sessions -> dimensions -> facts, then validate."""
    silver = transform_events(bronze_rows, property_id)
    session_result = build_sessions(silver.events, silver.event_params)
    events = [
        dict(
            event,
            session_key=session_result.event_session_keys.get(
                event["event_key"], event.get("session_key")
            ),
        )
        for event in silver.events
    ]
    download_result = build_download_clicks(events)
    attribution = build_attribution(session_result.sessions, events, silver.traffic)
    dimensions = build_dimensions(events)
    event_facts = build_fact_events(events, dimensions)
    session_facts = build_fact_sessions(session_result.sessions, dimensions)
    click_facts = build_fact_download_clicks(
        download_result.clicks, event_facts.facts, download_result.diagnostics["click_types"]
    )
    draft = Release(
        property_id=property_id,
        silver_events=events,
        silver_params=silver.event_params,
        silver_events_diagnostics=silver.diagnostics,
        download_clicks=download_result.clicks,
        download_click_diagnostics=download_result.diagnostics,
        sessions=session_result.sessions,
        event_session_keys=session_result.event_session_keys,
        session_diagnostics=session_result.diagnostics,
        attribution=attribution.rows,
        attribution_diagnostics=attribution.diagnostics,
        dimensions=dimensions,
        event_facts=event_facts.facts,
        event_fact_diagnostics=event_facts.diagnostics,
        session_facts=session_facts.facts,
        session_fact_diagnostics=session_facts.diagnostics,
        click_facts=click_facts,
    )
    return replace(draft, validation=validate_release(draft))


def validate_release(release: Release) -> dict:
    """Cross-table acceptance gate; raises before any write when inconsistent."""
    silver_events = release.silver_events
    sessions = release.sessions
    event_facts = release.event_facts
    session_facts = release.session_facts
    checks: dict[str, bool] = {}

    distinct_event_keys = {event["event_key"] for event in silver_events}
    distinct_session_keys = {session["session_key"] for session in sessions}
    checks["events"] = len(silver_events) == len(event_facts) == len(distinct_event_keys)
    click_keys = {click["event_key"] for click in release.download_clicks}
    checks["download_clicks"] = (
        len(release.download_clicks) == len(click_keys)
        and click_keys.issubset(distinct_event_keys)
        and len(release.download_clicks)
        == release.download_click_diagnostics["reasons"].get("accepted", 0)
        and all(
            click["classification_status"] in {"accepted", "possible_duplicate_tag"}
            for click in release.download_clicks
        )
        and all(
            click["property_id"] == release.property_id
            and click["event_date"] is not None
            and click["event_timestamp"] is not None
            and click["origin_page"]
            and click["destination_url"]
            and click["classification_rule_version"]
            == release.download_click_diagnostics["rule_version"]
            for click in release.download_clicks
        )
    )
    checks["download_click_facts"] = (
        len(release.click_facts) == len(release.download_clicks)
        and {fact["event_key"] for fact in release.click_facts} == click_keys
        and all(
            fact["download_click_count"] == 1
            and fact["click_type"] in set(release.download_click_diagnostics["click_types"].values())
            and (fact["session_key"] is None or fact["session_key"] in distinct_session_keys)
            for fact in release.click_facts
        )
    )
    checks["event_count_additive"] = sum(fact["event_count"] for fact in event_facts) == len(event_facts)

    checks["sessions"] = len(sessions) == len(session_facts) == len(distinct_session_keys)
    attribution_keys = [row["session_key"] for row in release.attribution]
    checks["attribution_one_row_per_session"] = (
        len(attribution_keys) == len(set(attribution_keys))
        and set(attribution_keys) == distinct_session_keys
        and all(
            row["attribution_rule_version"] == release.attribution_diagnostics["rule_version"]
            and row["session_source"] and row["session_medium"]
            for row in release.attribution
        )
    )
    checks["session_count_additive"] = sum(
        fact["session_count"] for fact in session_facts
    ) == len(session_facts)

    eligible = release.session_diagnostics["session_eligible_events"]
    checks["session_eligible_events_keyed"] = len(release.event_session_keys) == eligible
    checks["session_event_counts_reconcile"] = (
        sum(session["event_count"] for session in sessions) == eligible
    )
    checks["session_fact_events_covered"] = (
        sum(fact["event_count"] for fact in session_facts) == eligible
    )
    referenced_keys = {event["session_key"] for event in silver_events if event.get("session_key")}
    checks["event_session_keys_resolve"] = referenced_keys.issubset(distinct_session_keys)

    exclusions = sum(
        release.session_diagnostics[name]
        for name in (
            "excluded_missing_user_identity",
            "excluded_empty_user_identity",
            "excluded_missing_ga_session_id",
            "excluded_missing_timestamp",
        )
    )
    checks["event_accounting_reconciles"] = (
        release.session_diagnostics["events_in"] == eligible + exclusions
    )
    checks["privacy_keys_absent_from_facts"] = all(
        {"user_pseudo_id", "user_id", "ga_session_id"}.isdisjoint(fact) for fact in session_facts
    ) and all({"user_pseudo_id", "user_id"}.isdisjoint(fact) for fact in event_facts)
    checks["schema_versions_current"] = (
        release.silver_events_diagnostics["schema_version"] == 1
        and release.session_diagnostics["schema_version"] == 1
        and release.event_fact_diagnostics["fact_schema_version"] == 1
        and release.session_fact_diagnostics["fact_schema_version"] == 1
    )

    failed = sorted(name for name, passed in checks.items() if not passed)
    if failed:
        raise ValueError(f"release validation failed: {', '.join(failed)}")
    return checks


def read_bronze_rows(w: WorkspaceClient, warehouse_id: str | None, bronze_table: str) -> list[dict]:
    """Read the connector-managed Bronze table with typed column conversion."""
    columns, data = run_sql(w, warehouse_id, f"SELECT * FROM {bronze_table}")
    names = [name for name, _ in columns]
    types = [kind for _, kind in columns]
    rows = []
    for values in data:
        row = {}
        for name, type_name, value in zip(names, types, values):
            type_name = (type_name or "").lower()
            if value is None:
                row[name] = None
            elif type_name.startswith(("array", "struct", "map")):
                row[name] = _coerce_json(json.loads(value))
            elif type_name in ("bigint", "long", "int", "smallint", "tinyint", "short", "byte"):
                row[name] = int(value)
            elif type_name in ("double", "float", "decimal"):
                row[name] = float(value)
            elif type_name == "boolean":
                row[name] = value if isinstance(value, bool) else str(value).lower() == "true"
            else:
                row[name] = value
        rows.append(row)
    return rows


def _coerce_json(value):
    """Type JSON-decoded nested values against the export's declared types."""
    if isinstance(value, list):
        return [_coerce_json(item) for item in value]
    if not isinstance(value, dict):
        return value
    fixed = {key: _coerce_json(item) for key, item in value.items()}
    if any(field_name in fixed for field_name in VALUE_FIELDS):
        for field_name in VALUE_FIELDS:
            raw = fixed[field_name]
            if raw is None:
                continue
            if field_name == "int_value":
                fixed[field_name] = int(raw)
            elif field_name in ("float_value", "double_value"):
                fixed[field_name] = float(raw)
            else:
                fixed[field_name] = str(raw)
    return fixed


def retarget(statement: str, target_catalog: str) -> str:
    """Point the checked-in dev DDL at a publish or scratch target catalog."""
    return statement.replace("analytics_dev", target_catalog)


def publish_release(
    w: WorkspaceClient,
    warehouse_id: str | None,
    release: Release,
    target_catalog: str = "analytics_dev",
) -> dict:
    """Apply DDL, then replace each target table (delete + insert), then verify."""
    for sql_file in DDL_FILES:
        for statement in split_statements((REPO_ROOT / sql_file).read_text()):
            run_sql(w, warehouse_id, retarget(statement, target_catalog))

    inserted: dict[str, int] = {}
    for table, columns, rows in _table_writes(release):
        qualified = f"`{target_catalog}`.{table}"
        run_sql(w, warehouse_id, f"DELETE FROM {qualified}")
        inserted[table] = insert_rows(w, warehouse_id, qualified, columns, rows)
    return verify_publication(w, warehouse_id, release, target_catalog, inserted)


def _table_writes(release: Release) -> list[tuple[str, tuple, list[dict]]]:
    writes: list[tuple[str, tuple, list[dict]]] = []
    for table, members in (
        ("dim_date", release.dimensions.date),
        ("dim_page", release.dimensions.page),
        ("dim_device", release.dimensions.device),
        ("dim_geo", release.dimensions.geo),
    ):
        writes.append((f"gold.{table}", DIMENSION_COLUMNS[table], members))
    writes.append(("silver.ga4_events", SILVER_EVENT_COLUMNS, release.silver_events))
    writes.append(("silver.ga4_event_params", SILVER_PARAM_COLUMNS, release.silver_params))
    writes.append(("silver.ga4_download_clicks", DOWNLOAD_CLICK_COLUMNS, release.download_clicks))
    writes.append(("silver.ga4_sessions", SESSION_COLUMNS, release.sessions))
    writes.append(("silver.ga4_traffic_attribution", ATTRIBUTION_COLUMNS, release.attribution))
    writes.append(("gold.fact_events", EVENT_FACT_COLUMNS, release.event_facts))
    writes.append(("gold.fact_sessions", SESSION_FACT_COLUMNS, release.session_facts))
    writes.append(("gold.fact_download_clicks", CLICK_FACT_COLUMNS, release.click_facts))
    return writes


def verify_publication(
    w: WorkspaceClient,
    warehouse_id: str | None,
    release: Release,
    target_catalog: str,
    inserted: dict,
) -> dict:
    """Read-only reconciliation after replacement; raises on any mismatch."""
    expected = {
        "silver.ga4_events": len(release.silver_events),
        "silver.ga4_event_params": len(release.silver_params),
        "silver.ga4_download_clicks": len(release.download_clicks),
        "silver.ga4_sessions": len(release.sessions),
        "silver.ga4_traffic_attribution": len(release.attribution),
        "gold.fact_events": len(release.event_facts),
        "gold.fact_sessions": len(release.session_facts),
        "gold.fact_download_clicks": len(release.click_facts),
        "gold.dim_date": len(release.dimensions.date),
        "gold.dim_page": len(release.dimensions.page),
        "gold.dim_device": len(release.dimensions.device),
        "gold.dim_geo": len(release.dimensions.geo),
    }
    evidence: dict = {"inserted": inserted, "expected_rows": expected}
    for table, count in expected.items():
        actual = int(run_sql_values(w, warehouse_id, f"SELECT COUNT(*) FROM `{target_catalog}`.{table}")[0][0])
        if actual != count:
            raise RuntimeError(f"{target_catalog}.{table} has {actual} rows, expected {count}")
        evidence[table] = actual
    return evidence


def run_sql(
    w: WorkspaceClient,
    warehouse_id: str | None,
    statement: str,
    parameters: list[StatementParameterListItem] | None = None,
    timeout_s: int = 600,
) -> tuple[list[tuple[str, str]], list[list[object]]]:
    return execute(w, warehouse_id, statement, parameters, timeout_s)


def run_sql_values(
    w: WorkspaceClient,
    warehouse_id: str | None,
    statement: str,
    parameters: list[StatementParameterListItem] | None = None,
    timeout_s: int = 600,
) -> list[list[object]]:
    return run_sql(w, warehouse_id, statement, parameters, timeout_s)[1]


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
