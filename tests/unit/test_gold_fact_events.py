"""Event-grain Gold facts."""

from __future__ import annotations

from dataclasses import replace

import fixture_support as fs
import pytest

from ga4_pipeline.gold.dimensions import UNKNOWN_DATE_KEY, UNKNOWN_KEY, build_dimensions
from ga4_pipeline.gold.fact_events import EVENT_FACT_SCHEMA_VERSION, build_fact_events
from ga4_pipeline.silver.events import transform_events

PROPERTY_ID = "123456789"


def silver_events(name):
    return transform_events(fs.load_rows(name), PROPERTY_ID).events


def test_event_facts_reconcile_one_to_one_with_canonical_silver_events():
    events = silver_events("daily_modern.jsonl")
    result = build_fact_events(events)

    assert len(result.facts) == len(events) == 28
    assert len({fact["event_key"] for fact in result.facts}) == len(result.facts)
    assert all(fact["event_count"] == 1 for fact in result.facts)
    assert sum(fact["event_count"] for fact in result.facts) == 28
    assert result.diagnostics["silver_events_in"] == 28
    assert result.diagnostics["fact_rows_out"] == 28
    assert result.diagnostics["distinct_event_keys"] == 28
    assert result.diagnostics["fact_schema_version"] == EVENT_FACT_SCHEMA_VERSION == 1


def test_dimension_keys_are_present_and_unknown_members_keep_rows_joinable():
    events = silver_events("daily_modern.jsonl") + silver_events("param_edge_cases.jsonl")
    dimensions = build_dimensions(events)
    result = build_fact_events(events, dimensions)
    members = {
        "date_key": {row["date_key"] for row in dimensions.date},
        "page_key": {(row["property_id"], row["page_key"]) for row in dimensions.page},
        "device_key": {(row["property_id"], row["device_key"]) for row in dimensions.device},
        "geo_key": {(row["property_id"], row["geo_key"]) for row in dimensions.geo},
    }

    assert len(result.facts) == len(events)
    assert all(fact["date_key"] in members["date_key"] for fact in result.facts)
    for fact in result.facts:
        property_id = fact["property_id"]
        assert (property_id, fact["page_key"]) in members["page_key"]
        assert (property_id, fact["device_key"]) in members["device_key"]
        assert (property_id, fact["geo_key"]) in members["geo_key"]

    undated_key = next(event["event_key"] for event in events if event["event_date"] is None)
    by_event_key = {fact["event_key"]: fact for fact in result.facts}
    assert by_event_key[undated_key]["date_key"] == UNKNOWN_DATE_KEY
    assert by_event_key[undated_key]["page_key"] == UNKNOWN_KEY
    assert result.diagnostics["events_with_unknown_date"] == 1


def test_fact_rows_are_stable_when_silver_input_order_changes():
    events = silver_events("daily_modern.jsonl")

    forward = build_fact_events(events)
    backward = build_fact_events(list(reversed(events)))

    assert forward.facts == backward.facts
    assert forward.diagnostics == backward.diagnostics


def test_engagement_is_event_contribution_in_seconds_and_missing_stays_null():
    events = silver_events("daily_modern.jsonl")
    result = build_fact_events(events)
    by_event_key = {fact["event_key"]: fact for fact in result.facts}
    source_with_time = next(event for event in events if event["engagement_time_msec"] == 1500)
    source_without_time = next(event for event in events if event["engagement_time_msec"] is None)

    assert by_event_key[source_with_time["event_key"]]["engagement_seconds"] == 1.5
    assert by_event_key[source_without_time["event_key"]]["engagement_seconds"] is None
    assert "ga4_key_event_count" not in by_event_key[source_with_time["event_key"]]


def test_raw_identifiers_are_not_copied_to_gold_facts():
    event = silver_events("daily_modern.jsonl")[0]
    fact = build_fact_events([event]).facts[0]

    assert fact["user_key"] is None and fact["session_key"] is None
    assert "user_pseudo_id" not in fact
    assert "user_id" not in fact
    assert "ga_session_id" not in fact


def test_empty_identity_keys_are_null_in_gold_and_counted():
    event = dict(silver_events("daily_modern.jsonl")[0])
    event["user_key"] = ""
    event["session_key"] = ""

    result = build_fact_events([event])

    assert result.facts[0]["user_key"] is None
    assert result.facts[0]["session_key"] is None
    assert result.diagnostics["events_with_empty_user_key"] == 1
    assert result.diagnostics["events_with_empty_session_key"] == 1
    assert result.diagnostics["events_without_user_key"] == 1
    assert result.diagnostics["events_without_session_key"] == 1


def test_populated_session_keys_pass_through_and_malformed_keys_fail():
    event = silver_events("daily_modern.jsonl")[0]
    keyed = dict(event, session_key="a" * 64)

    result = build_fact_events([keyed])
    assert result.facts[0]["session_key"] == "a" * 64

    malformed = dict(event, session_key="not-a-hash")
    with pytest.raises(ValueError, match="SHA-256"):
        build_fact_events([malformed])


def test_duplicate_event_keys_fail_instead_of_creating_duplicate_facts():
    event = silver_events("daily_modern.jsonl")[0]

    with pytest.raises(ValueError, match="duplicate event_key"):
        build_fact_events([event, event])


def test_duplicate_dimension_natural_keys_fail_validation():
    events = silver_events("daily_modern.jsonl")
    dimensions = build_dimensions(events)
    member = next(row for row in dimensions.page if not row["is_unknown"])
    duplicate = dict(member, page_key="f" * 64)
    invalid_dimensions = replace(dimensions, page=[*dimensions.page, duplicate])

    with pytest.raises(ValueError, match="duplicate page dimension natural key"):
        build_fact_events(events, invalid_dimensions)


def test_orphaned_dimension_keys_fail_instead_of_becoming_null():
    events = silver_events("param_edge_cases.jsonl")
    dimensions = build_dimensions(events)
    invalid_dimensions = replace(
        dimensions,
        date=[row for row in dimensions.date if not row["is_unknown"]],
    )

    with pytest.raises(ValueError, match="date unknown member is missing"):
        build_fact_events(events, invalid_dimensions)


def test_unknown_members_are_required_for_each_scoped_dimension():
    events = silver_events("daily_modern.jsonl")
    dimensions = build_dimensions(events)
    invalid_dimensions = replace(
        dimensions,
        page=[row for row in dimensions.page if not row["is_unknown"]],
    )

    with pytest.raises(ValueError, match="page unknown member is missing"):
        build_fact_events(events, invalid_dimensions)


def test_negative_engagement_time_is_rejected():
    event = dict(silver_events("daily_modern.jsonl")[0])
    event["engagement_time_msec"] = -1

    with pytest.raises(ValueError, match="non-negative integer"):
        build_fact_events([event])
