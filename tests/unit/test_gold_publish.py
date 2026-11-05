"""Release build, validation gate and publication rendering."""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, date, datetime

import fixture_support as fs
import pytest

from ga4_pipeline.gold import publish, table_writer, write_contracts
from ga4_pipeline.silver.events import transform_events

PROPERTY_ID = "123456789"

_DDL_TYPE_MAP = {
    "STRING": "string",
    "INT": "int",
    "BIGINT": "bigint",
    "DOUBLE": "double",
    "DATE": "date",
    "TIMESTAMP": "timestamp",
    "BOOLEAN": "boolean",
}
_COLUMN_LINE = re.compile(r"^\s{8,}(\w+)\s+(STRING|INT|BIGINT|DOUBLE|DATE|TIMESTAMP|BOOLEAN)\b", re.MULTILINE)
_CREATE = re.compile(r"CREATE TABLE IF NOT EXISTS ([\w.]+)")


def release(name="daily_modern.jsonl"):
    return publish.build_release(fs.load_rows(name), PROPERTY_ID)


def test_release_builds_and_validates_from_fixture_bronze_rows():
    result = release()

    assert result.silver_events_diagnostics["canonical_events"] == 28
    assert len(result.silver_events) == 28
    assert result.session_diagnostics["sessions_built"] == 10
    assert result.session_diagnostics["session_eligible_events"] == 24
    assert len(result.event_facts) == 28
    assert len(result.session_facts) == 10
    assert result.validation == dict.fromkeys(result.validation, True)


def test_release_applies_session_keys_to_eligible_events_only():
    result = release("param_edge_cases.jsonl")

    keyed = [event for event in result.silver_events if event["session_key"] is not None]
    assert len(keyed) == len(result.event_session_keys)
    assert result.session_diagnostics["events_in"] == len(result.silver_events)
    assert result.session_diagnostics["session_eligible_events"] == 2
    assert result.session_diagnostics["excluded_missing_ga_session_id"] == 4
    assert result.session_diagnostics["excluded_missing_timestamp"] == 0
    by_key = {fact["event_key"]: fact for fact in result.event_facts}
    eligible = next(event for event in result.silver_events if event["session_key"])
    assert by_key[eligible["event_key"]]["session_key"] == eligible["session_key"]
    ineligible = next(
        event for event in result.silver_events if event["session_key"] is None
    )
    assert by_key[ineligible["event_key"]]["session_key"] is None


def test_validation_fails_before_publication_when_tables_disagree():
    result = release()

    tampered = replace(result, session_facts=result.session_facts[:-1])
    with pytest.raises(ValueError, match="sessions|session_count_additive"):
        publish.validate_release(tampered)

    orphaned = replace(
        result,
        silver_events=[
            dict(event, session_key="f" * 64) for event in result.silver_events
        ],
    )
    with pytest.raises(ValueError, match="event_session_keys_resolve"):
        publish.validate_release(orphaned)

    miscounted = replace(
        result,
        download_clicks=[
            {"event_key": "missing", "classification_status": "accepted"}
        ],
    )
    with pytest.raises(ValueError, match="download_clicks"):
        publish.validate_release(miscounted)


def test_privacy_check_fails_when_raw_identifiers_reach_facts():
    result = release()
    contaminated = dict(result.event_facts[0], user_pseudo_id="fixture_leak")

    with pytest.raises(ValueError, match="privacy_keys_absent_from_facts"):
        publish.validate_release(replace(result, event_facts=[contaminated, *result.event_facts[1:]]))


def test_insert_rendering_covers_every_column_with_nulls_and_types():
    row = {
        "event_key": "a" * 64,
        "event_key_version": 1,
        "fact_schema_version": 1,
        "property_id": PROPERTY_ID,
        "stream_id": "1234567890",
        "event_date": date(2026, 9, 21),
        "event_timestamp": datetime(2026, 9, 21, 5, 12, 33, 123456, tzinfo=UTC),
        "event_name": "page_view",
        "date_key": 20260921,
        "page_key": "b" * 64,
        "device_key": "c" * 64,
        "geo_key": "d" * 64,
        "engagement_seconds": None,
        "event_count": 1,
    }
    rendered = [
        table_writer._placeholder(row.get(name), type_name, f"{name}_{index}")
        for index, (name, type_name) in enumerate(write_contracts.EVENT_FACT_COLUMNS)
    ]
    assert rendered[0] == ":event_key_0"
    assert rendered[1] == "CAST(:event_key_version_1 AS INT)"
    assert rendered[10] == "CAST(:date_key_10 AS INT)"
    assert rendered[12] == ":device_key_12"
    assert rendered[14] == "NULL"
    assert rendered[15] == "CAST(:event_count_15 AS BIGINT)"
    assert table_writer._text(date(2026, 9, 21)) == "2026-09-21"
    assert (
        table_writer._text(datetime(2026, 9, 21, 5, 12, 33, 123456, tzinfo=UTC))
        == "2026-09-21T05:12:33.123456+00:00"
    )
    assert table_writer._placeholder(None, "string", "x") == "NULL"
    assert table_writer._placeholder(True, "boolean", "x") == "TRUE"
    assert table_writer._placeholder("stream-1", "string", "s_0") == ":s_0"


def test_checked_in_ddl_matches_publisher_column_definitions():
    ddl_by_table = {}
    for file_name in publish.DDL_FILES:
        text = (publish.REPO_ROOT / file_name).read_text()
        for statement in publish.split_statements(text):
            match = _CREATE.search(statement)
            assert match, statement[:120]
            qualified = match.group(1).replace("analytics_dev.", "")
            ddl_by_table[qualified] = [
                (name, _DDL_TYPE_MAP[type_name.upper()])
                for name, type_name in _COLUMN_LINE.findall(statement)
            ]

    expected = {
        "silver.ga4_events": write_contracts.SILVER_EVENT_COLUMNS,
        "silver.ga4_event_params": write_contracts.SILVER_PARAM_COLUMNS,
        "silver.ga4_download_clicks": write_contracts.DOWNLOAD_CLICK_COLUMNS,
        "silver.ga4_sessions": write_contracts.SESSION_COLUMNS,
        "silver.ga4_traffic_attribution": write_contracts.ATTRIBUTION_COLUMNS,
        "gold.fact_events": write_contracts.EVENT_FACT_COLUMNS,
        "gold.fact_sessions": write_contracts.SESSION_FACT_COLUMNS,
        "gold.fact_download_clicks": write_contracts.CLICK_FACT_COLUMNS,
        "gold.dim_date": write_contracts.DIMENSION_COLUMNS["dim_date"],
        "gold.dim_page": write_contracts.DIMENSION_COLUMNS["dim_page"],
        "gold.dim_device": write_contracts.DIMENSION_COLUMNS["dim_device"],
        "gold.dim_geo": write_contracts.DIMENSION_COLUMNS["dim_geo"],
    }
    assert set(ddl_by_table) == set(expected)
    for table, columns in expected.items():
        assert ddl_by_table[table] == list(columns), table


def test_retarget_points_checked_in_ddl_at_the_target_catalog():
    statement = "CREATE TABLE IF NOT EXISTS analytics_dev.silver.ga4_sessions (session_key STRING NOT NULL);"

    assert publish.retarget(statement, "ga4pi27_replay_scratch") == (
        "CREATE TABLE IF NOT EXISTS ga4pi27_replay_scratch.silver.ga4_sessions"
        " (session_key STRING NOT NULL);"
    )
    assert publish.retarget(statement, "analytics_dev") == statement


def test_table_write_order_replaces_dimensions_then_silver_then_facts():
    result = release()
    order = [table for table, _, _ in publish._table_writes(result)]

    assert order == [
        "gold.dim_date",
        "gold.dim_page",
        "gold.dim_device",
        "gold.dim_geo",
        "silver.ga4_events",
        "silver.ga4_event_params",
        "silver.ga4_download_clicks",
        "silver.ga4_sessions",
        "silver.ga4_traffic_attribution",
        "gold.fact_events",
        "gold.fact_sessions",
        "gold.fact_download_clicks",
    ]


def test_transform_and_sessions_diagnostics_are_part_of_the_release_gate():
    result = release("param_edge_cases.jsonl")
    expected = transform_events(fs.load_rows("param_edge_cases.jsonl"), PROPERTY_ID).diagnostics

    assert result.silver_events_diagnostics == expected
    assert result.validation["event_accounting_reconciles"] is True
