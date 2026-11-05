"""Session-grain Gold facts."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime

import fixture_support as fs
import pytest

from ga4_pipeline.gold.dimensions import UNKNOWN_KEY, build_dimensions
from ga4_pipeline.gold.fact_sessions import SESSION_FACT_SCHEMA_VERSION, build_fact_sessions
from ga4_pipeline.silver.events import transform_events
from ga4_pipeline.silver.sessions import build_sessions

PROPERTY_ID = "123456789"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def fixture_sessions(name):
    result = transform_events(fs.load_rows(name), PROPERTY_ID)
    built = build_sessions(result.events, result.event_params)
    return built.sessions, built.diagnostics


def test_session_facts_reconcile_one_to_one_with_silver_sessions():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    result = build_fact_sessions(sessions)

    assert len(result.facts) == len(sessions) == 10
    assert len({fact["session_key"] for fact in result.facts}) == 10
    assert all(fact["session_count"] == 1 for fact in result.facts)
    assert sum(fact["session_count"] for fact in result.facts) == 10
    assert result.diagnostics["silver_sessions_in"] == 10
    assert result.diagnostics["fact_rows_out"] == 10
    assert result.diagnostics["distinct_session_keys"] == 10
    assert result.diagnostics["fact_schema_version"] == SESSION_FACT_SCHEMA_VERSION == 1


def test_session_measures_sum_to_event_totals_and_event_facts():
    sessions, session_diagnostics = fixture_sessions("daily_modern.jsonl")
    result = build_fact_sessions(sessions)

    assert result.diagnostics["events_covered"] == sum(
        session["event_count"] for session in sessions
    )
    assert result.diagnostics["events_covered"] == session_diagnostics["session_eligible_events"] == 24
    assert result.diagnostics["page_view_total"] == sum(
        session["page_view_count"] for session in sessions
    )
    assert result.diagnostics["engaged_sessions"] == sum(
        fact["is_engaged_session"] for fact in result.facts
    )


def test_session_fact_rows_carry_the_silver_identity_and_versions():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    result = build_fact_sessions(sessions)
    by_key = {fact["session_key"]: fact for fact in result.facts}
    source = next(session for session in sessions if session["ga_session_id"] == 1010)

    fact = by_key[source["session_key"]]
    assert fact["session_key_version"] == source["session_key_version"] == 1
    assert fact["session_rule_version"] == source["session_rule_version"] == 1
    assert fact["session_date"] == date(2026, 8, 15)
    assert fact["session_start_timestamp"] == datetime(2026, 8, 15, 13, 50, tzinfo=UTC)
    assert fact["session_end_timestamp"] == datetime(2026, 8, 15, 14, 10, tzinfo=UTC)
    assert fact["event_count"] == 3
    assert fact["page_view_count"] == 2
    assert fact["session_duration_seconds"] == 20 * 60.0
    assert fact["session_count"] == 1


def test_dimension_keys_join_without_changing_fact_counts():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    dimensions = build_dimensions(
        transform_events(fs.load_rows("daily_modern.jsonl"), PROPERTY_ID).events
    )
    result = build_fact_sessions(sessions, dimensions)

    members = {
        "date": {(member["date_key"],) for member in dimensions.date},
        "landing_page": {(member["property_id"], member["page_key"]) for member in dimensions.page},
        "exit_page": {(member["property_id"], member["page_key"]) for member in dimensions.page},
        "device": {(member["property_id"], member["device_key"]) for member in dimensions.device},
        "geo": {(member["property_id"], member["geo_key"]) for member in dimensions.geo},
    }
    for fact in result.facts:
        assert (fact["date_key"],) in members["date"]
        assert (fact["property_id"], fact["landing_page_key"]) in members["landing_page"]
        assert (fact["property_id"], fact["exit_page_key"]) in members["exit_page"]
        assert (fact["property_id"], fact["device_key"]) in members["device"]
        assert (fact["property_id"], fact["geo_key"]) in members["geo"]
    assert result.diagnostics["sessions_with_unknown_landing_page"] == 0


def test_zero_click_and_unengaged_sessions_are_retained():
    sessions, session_diagnostics = fixture_sessions("daily_modern.jsonl")
    result = build_fact_sessions(sessions)

    assert len(result.facts) == session_diagnostics["sessions_built"]
    unengaged = [fact for fact in result.facts if not fact["is_engaged_session"]]
    assert len(unengaged) == session_diagnostics["sessions_without_engagement_evidence"] > 0
    assert len(result.facts) - len(unengaged) == session_diagnostics["sessions_with_engagement_evidence"]


def test_missing_session_pages_and_attributes_map_to_unknown_members():
    session = {
        "session_key": "a" * 64,
        "session_key_version": 1,
        "session_rule_version": 1,
        "schema_version": 1,
        "property_id": PROPERTY_ID,
        "stream_id": None,
        "user_key": None,
        "ga_session_id": 1001,
        "session_date": date(2026, 8, 15),
        "session_start_timestamp": datetime(2026, 8, 15, 1, 0, tzinfo=UTC),
        "session_end_timestamp": datetime(2026, 8, 15, 1, 0, tzinfo=UTC),
        "session_duration_seconds": 0.0,
        "engagement_seconds": 0.0,
        "landing_page": None,
        "exit_page": None,
        "device_category": None,
        "device_os": None,
        "device_browser": None,
        "geo_city": None,
        "geo_region": None,
        "geo_country": None,
        "event_count": 1,
        "page_view_count": 0,
        "is_engaged_session": False,
    }
    events = [
        {
            "event_key": "b" * 64,
            "key_version": 1,
            "property_id": PROPERTY_ID,
            "stream_id": None,
            "event_date": date(2026, 8, 15),
            "event_name": "user_engagement",
            "user_key": None,
            "session_key": "a" * 64,
            "page_location": None,
            "engagement_time_msec": None,
            "device_category": None,
            "device_os": None,
            "device_browser": None,
            "geo_city": None,
            "geo_region": None,
            "geo_country": None,
        }
    ]
    dimensions = build_dimensions(events)

    result = build_fact_sessions([session], dimensions)

    assert result.facts[0]["date_key"] == 20260815
    assert result.facts[0]["landing_page_key"] == UNKNOWN_KEY == result.facts[0]["exit_page_key"]
    assert result.facts[0]["device_key"] == UNKNOWN_KEY
    assert result.facts[0]["geo_key"] == UNKNOWN_KEY
    assert result.diagnostics["sessions_with_unknown_landing_page"] == 1
    assert result.diagnostics["sessions_with_unknown_exit_page"] == 1
    assert result.diagnostics["sessions_with_unknown_device"] == 1
    assert result.diagnostics["sessions_with_unknown_geo"] == 1


def test_raw_identifiers_are_not_copied_to_session_facts():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    fact = build_fact_sessions(sessions).facts[0]

    assert fact["user_key"] is None
    assert "user_pseudo_id" not in fact
    assert "user_id" not in fact
    assert "ga_session_id" not in fact


def test_supplied_user_key_passes_through_and_empty_becomes_null():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    keyed = [dict(sessions[0], user_key="f" * 64)]
    empty = [dict(sessions[0], user_key="")]

    keyed_result = build_fact_sessions(keyed)
    empty_result = build_fact_sessions(empty)

    assert keyed_result.facts[0]["user_key"] == "f" * 64
    assert empty_result.facts[0]["user_key"] is None
    assert empty_result.diagnostics["sessions_with_empty_user_key"] == 1
    assert empty_result.diagnostics["sessions_without_user_key"] == 1


def test_facts_are_stable_when_silver_session_order_changes():
    sessions, _ = fixture_sessions("daily_modern.jsonl")

    forward = build_fact_sessions(sessions)
    backward = build_fact_sessions(list(reversed(sessions)))

    assert forward.facts == backward.facts
    assert forward.diagnostics == backward.diagnostics


def test_replay_of_changed_sessions_removes_stale_rows():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    rebuilt = [dict(session, event_count=session["event_count"] + 1) for session in sessions[:-1]]

    result = build_fact_sessions(rebuilt)

    assert len(result.facts) == 9
    stale = {session["session_key"] for session in sessions} - {
        session["session_key"] for session in rebuilt
    }
    assert len(stale) == 1
    assert stale.isdisjoint({fact["session_key"] for fact in result.facts})
    assert {fact["session_key"] for fact in result.facts} == {
        session["session_key"] for session in rebuilt
    }


def test_duplicate_session_keys_fail_instead_of_creating_duplicate_facts():
    sessions, _ = fixture_sessions("daily_modern.jsonl")

    with pytest.raises(ValueError, match="duplicate session_key"):
        build_fact_sessions([sessions[0], sessions[0]])


def test_orphaned_dimension_keys_fail_instead_of_becoming_null():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    dimensions = build_dimensions(transform_events(fs.load_rows("daily_modern.jsonl"), PROPERTY_ID).events)
    invalid_dimensions = replace(
        dimensions,
        page=[row for row in dimensions.page if not row["is_unknown"]],
    )

    with pytest.raises(ValueError, match="page unknown member is missing"):
        build_fact_sessions(sessions, invalid_dimensions)


def test_malformed_session_fields_fail_validation():
    sessions, _ = fixture_sessions("daily_modern.jsonl")
    reversed_span = dict(
        sessions[0],
        session_start_timestamp=datetime(2026, 8, 15, 14, 0, tzinfo=UTC),
        session_end_timestamp=datetime(2026, 8, 15, 13, 0, tzinfo=UTC),
    )

    with pytest.raises(ValueError, match="end precedes start"):
        build_fact_sessions([reversed_span])

    negative = dict(sessions[0], event_count=0)
    with pytest.raises(ValueError, match="counts are inconsistent"):
        build_fact_sessions([negative])

    naive_stamp = dict(
        sessions[0],
        session_start_timestamp=datetime(2026, 8, 15, 13, 50, tzinfo=UTC),
    )
    naive_stamp["session_start_timestamp"] = naive_stamp["session_start_timestamp"].replace(tzinfo=None)
    with pytest.raises(TypeError, match="UTC datetime"):
        build_fact_sessions([naive_stamp])
