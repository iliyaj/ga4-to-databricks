"""Conformed Gold dimensions and unknown-member handling."""

from __future__ import annotations

from datetime import date

import fixture_support as fs

from ga4_pipeline.gold.dimensions import (
    KEY_VERSION,
    SCHEMA_VERSION,
    UNKNOWN_DATE_KEY,
    UNKNOWN_KEY,
    build_dimensions,
    event_dimension_keys,
)
from ga4_pipeline.silver.events import transform_events

PROPERTY_ID = "123456789"


def silver_events(name):
    return transform_events(fs.load_rows(name), PROPERTY_ID).events


def build(name):
    return build_dimensions(silver_events(name))


def event(**overrides):
    member = {
        "property_id": PROPERTY_ID,
        "event_name": "page_view",
        "event_date": date(2026, 8, 14),
        "page_location": None,
        "page_title": None,
        "device_category": None,
        "device_os": None,
        "device_browser": None,
        "geo_city": None,
        "geo_region": None,
        "geo_country": None,
    }
    member.update(overrides)
    return member


def test_daily_modern_member_counts_match_the_fixture_contract():
    result = build("daily_modern.jsonl")
    diagnostics = result.diagnostics

    assert diagnostics["events_in"] == 28
    assert diagnostics["date_members"] == 366
    assert diagnostics["page_members"] == 9
    assert diagnostics["device_members"] == 2
    assert diagnostics["geo_members"] == 2
    assert diagnostics["page_unknown_events"] == 4
    assert diagnostics["device_unknown_events"] == 0
    assert diagnostics["geo_unknown_events"] == 0
    assert diagnostics["date_unknown_events"] == 0
    assert diagnostics["page_title_conflicts"] == 0


def test_reprocessing_preserves_members_in_any_row_order():
    events = silver_events("daily_modern.jsonl")
    forward = build_dimensions(events)
    backward = build_dimensions(list(reversed(events)))

    assert backward.date == forward.date
    assert backward.page == forward.page
    assert backward.device == forward.device
    assert backward.geo == forward.geo


def test_every_event_maps_to_exactly_one_existing_member_per_dimension():
    events = silver_events("daily_modern.jsonl") + silver_events("param_edge_cases.jsonl")
    result = build_dimensions(events)
    members = {
        "date_key": {row["date_key"] for row in result.date},
        "page_key": {row["page_key"] for row in result.page},
        "device_key": {row["device_key"] for row in result.device},
        "geo_key": {row["geo_key"] for row in result.geo},
    }

    for event_row in events:
        keys = event_dimension_keys(event_row)
        for dimension, member_keys in members.items():
            assert keys[dimension] in member_keys


def test_dim_date_attributes_and_unknown_member():
    result = build("daily_modern.jsonl")
    by_key = {row["date_key"]: row for row in result.date if not row["is_unknown"]}

    assert min(by_key) == 20260101
    assert max(by_key) == 20261231
    row = by_key[20260815]
    assert row["full_date"] == date(2026, 8, 15)
    assert row["year"] == 2026 and row["quarter"] == 3 and row["month"] == 8
    assert row["month_name"] == "August" and row["iso_week"] == 33
    assert row["day_of_month"] == 15 and row["day_of_week"] == 6
    assert row["day_name"] == "Saturday" and row["is_weekend"] is True
    unknown = [row for row in result.date if row["is_unknown"]]
    assert len(unknown) == 1 and unknown[0]["date_key"] == UNKNOWN_DATE_KEY
    assert unknown[0]["full_date"] is None


def test_page_normalization_preserves_material_distinctions():
    result = build_dimensions(silver_events("daily_modern.jsonl") + silver_events("param_edge_cases.jsonl"))
    by_tuple = {
        (row["page_hostname"], row["page_path"], row["page_query"]): row
        for row in result.page
        if not row["is_unknown"]
    }

    assert ("example.com", "/", "") in by_tuple
    assert ("example.com", "/docs", "") in by_tuple
    pricing = by_tuple[("example.com", "/pricing", "id=42")]
    assert pricing["page_query"] == "id=42" and pricing["page_title"] == "Pricing"
    assert by_tuple[("example.com", "/pricing", "")]["page_title"] == "Pricing"
    assert by_tuple[("example.com", "/downloads", "")]["page_title"] is None
    assert "utm_" not in pricing["page_query"]
    # Repeated page_location occurrences keep only the canonical first value,
    # so the second occurrence never mints a member from the events columns.
    assert ("example.com", "/docs", "print=1") not in by_tuple


def test_trailing_slashes_merge_but_root_stays():
    result = build_dimensions(
        [
            event(page_location="https://example.com/downloads/"),
            event(page_location="https://example.com/downloads"),
            event(page_location="https://example.com/"),
        ]
    )
    paths = {row["page_path"] for row in result.page if not row["is_unknown"]}

    assert paths == {"/downloads", "/"}


def test_host_is_normalized_but_path_stays_verbatim():
    result = build_dimensions(
        [
            event(page_location="https://WWW.example.com/About"),
            event(page_location="https://example.com/About"),
            event(page_location="https://example.com/about"),
        ]
    )
    hosts = {(row["page_hostname"], row["page_path"]) for row in result.page if not row["is_unknown"]}

    assert hosts == {("example.com", "/About"), ("example.com", "/about")}


def test_page_title_type1_tiebreak_is_deterministic():
    location = "https://example.com/features"
    events = [
        event(page_location=location, page_title="Zeta"),
        event(page_location=location, page_title="Alpha"),
    ]

    forward = build_dimensions(events)
    backward = build_dimensions(list(reversed(events)))
    for result in (forward, backward):
        row = next(row for row in result.page if not row["is_unknown"])
        assert row["page_title"] == "Alpha"
    assert forward.diagnostics["page_title_conflicts"] == 1


def test_page_title_ignores_null_observations():
    location = "https://example.com/features"
    result = build_dimensions(
        [
            event(page_location=location, page_title=None),
            event(page_location=location, page_title="Beta"),
        ]
    )
    row = next(row for row in result.page if not row["is_unknown"])

    assert row["page_title"] == "Beta"
    assert result.diagnostics["page_title_conflicts"] == 0


def test_unknown_members_absorb_missing_business_keys():
    result = build("param_edge_cases.jsonl")
    events = silver_events("param_edge_cases.jsonl")

    unknown_page = [row for row in result.page if row["is_unknown"]]
    assert len(unknown_page) == 1 and unknown_page[0]["page_key"] == UNKNOWN_KEY
    assert unknown_page[0]["page_hostname"] is None and unknown_page[0]["page_title"] is None
    assert result.diagnostics["page_unknown_events"] == 4
    assert result.diagnostics["date_unknown_events"] == 1
    assert [row for row in result.device if row["is_unknown"]]
    assert [row for row in result.geo if row["is_unknown"]]

    undated = next(event_row for event_row in events if event_row["event_date"] is None)
    keys = event_dimension_keys(undated)
    assert keys["date_key"] == UNKNOWN_DATE_KEY
    assert keys["page_key"] == UNKNOWN_KEY
    assert len(keys["device_key"]) == 64 and keys["device_key"] != UNKNOWN_KEY
    assert len(keys["geo_key"]) == 64 and keys["geo_key"] != UNKNOWN_KEY


def test_partial_null_tuples_are_real_members_but_fully_null_map_to_unknown():
    result = build_dimensions([event(device_category="desktop")])
    real = [row for row in result.device if not row["is_unknown"]]

    assert len(real) == 1
    assert real[0]["device_category"] == "desktop"
    assert real[0]["device_os"] is None and real[0]["device_browser"] is None

    empty = build_dimensions([event()])
    assert empty.diagnostics["device_unknown_events"] == 1
    assert empty.diagnostics["geo_unknown_events"] == 1
    assert all(row["is_unknown"] for row in empty.device)


def test_non_absolute_locations_map_to_unknown():
    result = build_dimensions(
        [
            event(page_location="/relative/path"),
            event(page_location="not a url"),
            event(page_location=123),
        ]
    )

    assert result.diagnostics["page_unknown_events"] == 3
    assert not [row for row in result.page if not row["is_unknown"]]


def test_key_metadata_is_pinned():
    result = build("daily_modern.jsonl")

    assert result.diagnostics["key_version"] == KEY_VERSION == 1
    assert result.diagnostics["schema_version"] == SCHEMA_VERSION == 1
    page = next(row for row in result.page if not row["is_unknown"])
    assert page["key_version"] == 1
    assert len(page["page_key"]) == 64
