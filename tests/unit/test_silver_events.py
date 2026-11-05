"""Typed Silver events and parameter records."""

from __future__ import annotations

from datetime import UTC, date, datetime

import fixture_support as fs
import pytest

from ga4_pipeline.silver import url_sanitize
from ga4_pipeline.silver.events import PROMOTED_PARAMS, SCHEMA_VERSION, transform_events

PROPERTY_ID = "123456789"


def transform(name):
    return transform_events(fs.load_rows(name), PROPERTY_ID)


def test_daily_modern_grain_is_one_row_per_canonical_event():
    rows = fs.load_rows("daily_modern.jsonl")
    result = transform("daily_modern.jsonl")

    assert len(rows) == 30
    assert len(result.events) == 28
    assert result.diagnostics["rows_in"] == 30
    assert result.diagnostics["collision_status_counts"] == {
        "unique": 24,
        "deduplicated": 2,
        "ambiguous": 2,
    }
    assert result.diagnostics["duplicate_rows_collapsed"] == 2
    # Parameter expansion is a separate output; it never changes the event count.
    assert len(result.events) == 28
    assert result.diagnostics["event_param_rows"] == 122


def test_event_columns_match_the_contract():
    result = transform("daily_modern.jsonl")
    event = result.events[0]

    assert event["key_version"] == 1
    assert event["schema_version"] == SCHEMA_VERSION
    assert event["property_id"] == PROPERTY_ID
    assert isinstance(event["event_key"], str) and len(event["event_key"]) == 64
    assert isinstance(event["event_date"], date)
    assert isinstance(event["event_timestamp"], datetime) and event["event_timestamp"].tzinfo == UTC
    assert event["event_timestamp_micros"] // 1_000_000 == int(event["event_timestamp"].timestamp())
    assert event["user_key"] is None and event["session_key"] is None
    assert event["url_sanitizer_version"] == url_sanitize.SANITIZER_VERSION
    assert event["collision_status"] in {"unique", "deduplicated", "ambiguous"}
    assert event["identity_available"] == (event["user_pseudo_id"] is not None)


def test_promoted_parameters_are_typed_and_urls_sanitized():
    result = transform("daily_modern.jsonl")
    by_name = {}
    for event in result.events:
        by_name.setdefault(event["event_name"], []).append(event)

    sessions = [event for event in by_name["session_start"] if event["ga_session_id"] is not None]
    assert sessions, "session_start rows promote ga_session_id"
    assert all(isinstance(event["ga_session_id"], int) for event in sessions)

    sanitized = [
        event
        for event in result.events
        if event["page_location"] and "utm_" not in event["page_location"] and "gclid" not in event["page_location"]
    ]
    assert sanitized, "page_location columns are sanitized"

    downloads = [event for event in by_name["file_download"] if event["link_url"] is not None]
    assert all("gclid" not in (event["link_url"] or "") for event in downloads)
    assert all(event["file_extension"] in {"exe", "dmg", "zip", "AppImage"} for event in downloads if event["file_name"])


def test_param_edge_cases_match_expected_silver_counts():
    expected = fs.load_expected()["scenarios"]["param_edge_cases.jsonl"]["silver_expectations"]
    result = transform("param_edge_cases.jsonl")
    diagnostics = result.diagnostics

    assert diagnostics["canonical_events"] == expected["canonical_events"]
    assert diagnostics["event_param_rows"] == expected["event_param_rows"]
    assert diagnostics["promoted_type_mismatches"] == expected["promoted_type_mismatches"]
    assert diagnostics["events_without_params"] == expected["events_without_params"]
    assert diagnostics["malformed_event_dates"] == expected["malformed_event_dates"]
    assert diagnostics["malformed_event_timestamps"] == expected["malformed_event_timestamps"]
    assert diagnostics["urls_sanitized"] == expected["urls_sanitized"]
    assert diagnostics["event_date_mismatches"] == 0
    assert diagnostics["param_value_type_mismatches"] == 0
    assert diagnostics["malformed_param_entries"] == 0


def test_eight_parameter_event_stays_one_event_with_eight_occurrences():
    result = transform("param_edge_cases.jsonl")
    events = [event for event in result.events if event["user_pseudo_id"] == "fixture_user_021"]
    assert len(events) == 1
    event = events[0]

    children = [row for row in result.event_params if row["event_key"] == event["event_key"]]
    assert len(children) == 8
    assert [row["param_ordinal"] for row in children] == list(range(1, 9))

    # Repeated parameter names keep occurrence order; both stay in the child table.
    locations = [row for row in children if row["param_name"] == "page_location"]
    assert [row["param_ordinal"] for row in locations] == [1, 3]

    # Promoted columns: first occurrence wins, URLs sanitized, ints typed.
    assert event["page_location"] == "https://example.com/pricing?id=42"
    assert event["page_title"] == "Pricing"
    assert event["ga_session_id"] == 9001
    assert event["ga_session_number"] == 3
    assert event["engagement_time_msec"] == 2500
    # percent_scrolled and cta_placement are not promoted but remain queryable.
    assert {row["param_name"] for row in children if row["param_ordinal"] == 7} == {"percent_scrolled"}


def test_unexpected_promoted_type_is_null_with_diagnostic_not_cast():
    result = transform("param_edge_cases.jsonl")
    session = next(event for event in result.events if event["event_name"] == "session_start")

    assert session["ga_session_id"] is None
    rows = [
        row
        for row in result.event_params
        if row["event_key"] == session["event_key"] and row["param_name"] == "ga_session_id"
    ]
    assert len(rows) == 1 and rows[0]["string_value"] == "9002"
    assert result.diagnostics["promoted_type_mismatches"] == {"ga_session_id": 1}


def test_null_params_malformed_date_and_timestamp_are_deterministic():
    result = transform("param_edge_cases.jsonl")
    by_user = {event["user_pseudo_id"]: event for event in result.events}

    # Null event_params: no child rows, counted once.
    null_params = by_user["fixture_user_023"]
    children = [row for row in result.event_params if row["event_key"] == null_params["event_key"]]
    assert children == []

    # Invalid property date 20260931: null event_date, child rows carry the null.
    bad_date = by_user["fixture_user_024"]
    assert bad_date["event_date"] is None
    assert by_user["fixture_user_024"]["event_timestamp"] is not None
    bad_date_children = [row for row in result.event_params if row["event_key"] == bad_date["event_key"]]
    assert bad_date_children[0]["event_date"] is None

    # Non-numeric event_timestamp: null UTC timestamp, micros null, key still valid.
    bad_ts = by_user["fixture_user_025"]
    assert bad_ts["event_timestamp"] is None and bad_ts["event_timestamp_micros"] is None
    assert bad_ts["event_date"] == date(2026, 8, 14)


def test_child_rows_are_a_lossless_typed_copy():
    result = transform("param_edge_cases.jsonl")
    promoted_expected = 0
    for child in result.event_params:
        assert child["param_ordinal"] >= 1
        assert set(child) == {
            "event_key",
            "event_date",
            "param_ordinal",
            "param_name",
            "string_value",
            "int_value",
            "float_value",
            "double_value",
        }
        # Every canonical event's parameters are present, including promoted ones.
    for event in result.events:
        source = next(row for row in fs.load_rows("param_edge_cases.jsonl") if _is_source_of(event, row))
        promoted_expected += len(source.get("event_params") or [])
    assert len(result.event_params) == promoted_expected == 17


def _is_source_of(event, row):
    return (
        row.get("user_pseudo_id") == event["user_pseudo_id"]
        and row.get("event_name") == event["event_name"]
        and str(row.get("event_timestamp")) in (str(event["event_timestamp_micros"]), "not-a-number")
    )


def test_replay_reordering_produces_identical_events_and_params():
    rows = fs.load_rows("daily_modern.jsonl")
    forward = transform_events(rows, PROPERTY_ID)
    backward = transform_events(list(reversed(rows)), PROPERTY_ID)

    assert sorted(event["event_key"] for event in forward.events) == sorted(
        event["event_key"] for event in backward.events
    )
    assert sorted(map(_freeze, forward.event_params)) == sorted(map(_freeze, backward.event_params))


def _freeze(row):
    return tuple(sorted((key, str(value)) for key, value in row.items()))


def test_download_click_evidence_stays_queryable_in_child_rows():
    result = transform("daily_modern.jsonl")
    downloads = [event for event in result.events if event["event_name"] == "file_download"]
    assert len(downloads) == 4
    with_url = [event for event in downloads if event["link_url"] is not None]
    assert len(with_url) == 3
    for event in with_url:
        children = [row for row in result.event_params if row["event_key"] == event["event_key"]]
        names = {row["param_name"] for row in children}
        assert {"link_url", "file_name", "file_extension"} <= names
    without_url = [event for event in downloads if event["link_url"] is None]
    assert len(without_url) == 1
    for event in without_url:
        children = [row for row in result.event_params if row["event_key"] == event["event_key"]]
        assert children


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("https://example.com/?utm_source=x&utm_medium=c", "https://example.com/"),
        ("https://example.com/d?a.exe?gclid=x", "https://example.com/d?a.exe?gclid=x"),
        (
            "https://example.com/d/ExampleApp-Setup-1.2.3.exe?gclid=x&v=2",
            "https://example.com/d/ExampleApp-Setup-1.2.3.exe?v=2",
        ),
        ("https://example.com/page?fbclid=abc&keep=1&_ga=2.1", "https://example.com/page?keep=1"),
        ("https://example.com/page?srsltid=1&utm_campaign=spring", "https://example.com/page"),
        ("https://example.com/page#section", "https://example.com/page"),
        ("https://example.com/page", "https://example.com/page"),
        ("https://example.com/page?q=hello+world", "https://example.com/page?q=hello+world"),
        ("/relative/path?utm_source=x", "/relative/path?utm_source=x"),
        ("", ""),
        (None, None),
        (12, 12),
    ],
)
def test_url_sanitizer_redacts_trackers_only(raw, expected):
    assert url_sanitize.sanitize_url(raw) == expected


def test_promoted_set_covers_the_agreed_nine_parameters():
    assert PROMOTED_PARAMS == {
        "ga_session_id",
        "ga_session_number",
        "page_location",
        "page_title",
        "page_referrer",
        "engagement_time_msec",
        "link_url",
        "file_name",
        "file_extension",
    }
