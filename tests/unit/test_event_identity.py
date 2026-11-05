from __future__ import annotations

import hashlib
import json

import fixture_support as fs
import pytest

from ga4_pipeline.silver import event_identity as ei

PROPERTY_ID = "123456789"
SESSION_START_USER_001 = '[1,"123456789","1234567890","fixture_user_001",null,1786748400000000,"session_start",1]'


def keyed(rows):
    return ei.derive_event_keys(rows, PROPERTY_ID)


def status_counts(events):
    counts = {}
    for event in events:
        counts[event.collision_status] = counts.get(event.collision_status, 0) + 1
    return counts


def test_daily_modern_derives_expected_canonical_events():
    events = keyed(fs.load_rows("daily_modern.jsonl"))
    assert len(events) == 28
    assert status_counts(events) == {"unique": 24, "deduplicated": 2, "ambiguous": 2}
    assert {event.key_version for event in events} == {1}
    assert sum(event.duplicate_rows_collapsed for event in events) == 2
    assert all(len(event.event_key) == 64 for event in events)


def test_byte_identical_pair_collapses_to_one_event():
    rows = fs.load_rows("daily_modern.jsonl")
    pair = [
        row
        for row in rows
        if row["user_pseudo_id"] == "fixture_user_002" and row["event_name"] == "page_view"
    ]
    events = keyed(pair)
    assert len(events) == 1
    assert events[0].collision_status == ei.STATUS_DEDUPLICATED
    assert events[0].duplicate_rows_collapsed == 1


def test_param_order_variant_is_a_transport_duplicate():
    rows = fs.load_rows("daily_modern.jsonl")
    pair = [
        row
        for row in rows
        if row["user_pseudo_id"] == "fixture_user_003" and row["event_name"] == "file_download"
    ][:2]
    assert pair[0] != pair[1]
    events = keyed(pair)
    assert len(events) == 1
    assert events[0].duplicate_rows_collapsed == 1
    assert events[0].collision_status == ei.STATUS_DEDUPLICATED


def test_same_timestamp_distinct_events_stay_distinct_with_ordinals():
    rows = fs.load_rows("daily_modern.jsonl")
    pair = [
        row
        for row in rows
        if row["user_pseudo_id"] == "fixture_user_005" and row["event_name"] == "page_view"
    ]
    events = keyed(pair)
    assert len(events) == 2
    assert {event.event_ordinal for event in events} == {1, 2}
    assert len({event.event_key for event in events}) == 2
    assert all(event.collision_status == ei.STATUS_AMBIGUOUS for event in events)


def test_reordered_replay_yields_identical_key_multisets():
    rows = fs.load_rows("daily_modern.jsonl")
    forward = keyed(rows)
    backward = keyed(rows[::-1])
    assert sorted((e.event_key, e.event_ordinal) for e in forward) == sorted(
        (e.event_key, e.event_ordinal) for e in backward
    )
    assert status_counts(forward) == status_counts(backward)
    assert status_counts(forward) == {"unique": 24, "deduplicated": 2, "ambiguous": 2}


def test_intraday_daily_handover_does_not_double_count():
    intraday = fs.load_rows("intraday_handover_intraday.jsonl")
    daily = fs.load_rows("intraday_handover_daily.jsonl")
    intraday_keys = {event.event_key for event in keyed(intraday)}
    daily_keys = {event.event_key for event in keyed(daily)}
    union_keys = {event.event_key for event in keyed(intraday + daily)}
    assert len(intraday_keys) == 3
    assert len(daily_keys) == 4
    assert len(intraday_keys & daily_keys) == 3
    assert union_keys == intraday_keys | daily_keys


def test_enrichment_change_does_not_create_a_second_event():
    row = fs.load_rows("daily_modern.jsonl")[0]
    enriched = json.loads(json.dumps(row))
    enriched["traffic_source"]["medium"] = "referral"
    enriched["device"]["category"] = "mobile"
    enriched["geo"]["city"] = "Melbourne"
    events = keyed([row, enriched])
    assert len(events) == 1
    assert events[0].duplicate_rows_collapsed == 1


def test_null_identity_and_empty_string_are_distinct():
    row = fs.load_rows("daily_modern.jsonl")[0]
    null_user = json.loads(json.dumps(row))
    null_user["user_pseudo_id"] = None
    empty_user = json.loads(json.dumps(row))
    empty_user["user_pseudo_id"] = ""
    events = keyed([null_user, empty_user])
    assert len(events) == 2
    assert len({event.event_key for event in events}) == 2
    assert {event.identity_available for event in events} == {False, True}


def test_historical_schema_rows_key_without_modern_fields():
    events = keyed(fs.load_rows("schema_historical.jsonl"))
    assert len(events) == 7
    assert status_counts(events) == {"unique": 7}
    assert all(event.collision_status == ei.STATUS_UNIQUE for event in events)


def test_event_key_matches_documented_algorithm():
    rows = fs.load_rows("daily_modern.jsonl")
    first_session = next(row for row in rows if row["user_pseudo_id"] == "fixture_user_001")
    event = keyed([first_session])[0]
    expected = hashlib.sha256(SESSION_START_USER_001.encode("utf-8")).hexdigest()
    assert event.event_key == expected
    assert event.collision_status == ei.STATUS_UNIQUE
    assert event.event_ordinal == 1


def test_ambiguous_ordinal_ordering_is_input_order_independent():
    base = fs.load_rows("daily_modern.jsonl")[0]
    first = json.loads(json.dumps(base))
    second = json.loads(json.dumps(base))
    first["event_params"][0]["value"]["string_value"] = "https://example.com/a"
    second["event_params"][0]["value"]["string_value"] = "https://example.com/b"
    forward = {(e.event_key, e.event_ordinal): e.row["event_params"][0]["value"]["string_value"] for e in keyed([first, second])}
    backward = {(e.event_key, e.event_ordinal): e.row["event_params"][0]["value"]["string_value"] for e in keyed([second, first])}
    assert forward == backward
    assert len(forward) == 2


def test_enrichment_variant_winner_is_deterministic():
    row = fs.load_rows("daily_modern.jsonl")[0]
    other = json.loads(json.dumps(row))
    other["traffic_source"]["medium"] = "referral"
    forward = keyed([row, other])[0]
    backward = keyed([other, row])[0]
    assert forward.event_key == backward.event_key
    assert ei.full_canonical(forward.row) == ei.full_canonical(backward.row)


def test_collision_diagnostics_are_identifier_free():
    events = keyed(fs.load_rows("daily_modern.jsonl"))
    diagnostics = ei.collision_diagnostics(events)
    assert diagnostics["key_version"] == 1
    assert diagnostics["rows_in"] == 30
    assert diagnostics["canonical_events"] == 28
    assert diagnostics["duplicate_rows_collapsed"] == 2
    assert diagnostics["collision_status_counts"] == {"unique": 24, "deduplicated": 2, "ambiguous": 2}
    assert len(diagnostics["ambiguous_groups"]) == 1
    group = diagnostics["ambiguous_groups"][0]
    assert group["distinct_cores"] == 2
    assert len(group["event_keys"]) == 2
    assert group["sequencing"] == []
    assert "fixture_user" not in json.dumps(diagnostics)


def test_ambiguous_group_diagnostics_carry_sequencing_evidence():
    base = fs.load_rows("daily_modern.jsonl")[0]
    first = json.loads(json.dumps(base))
    second = json.loads(json.dumps(base))
    first["event_params"][0]["value"]["string_value"] = "https://example.com/a"
    second["event_params"][0]["value"]["string_value"] = "https://example.com/b"
    first["batch_event_index"] = 1
    second["batch_event_index"] = 2
    group = ei.collision_diagnostics(keyed([first, second]))["ambiguous_groups"][0]
    assert group["sequencing"] == [(1, None, None), (2, None, None)]


def test_key_version_is_pinned():
    assert ei.KEY_VERSION == 1


def test_dst_and_boundary_fixtures_key_cleanly():
    for name in ("dst_boundary.jsonl", "intraday_handover_intraday.jsonl", "intraday_handover_daily.jsonl"):
        events = keyed(fs.load_rows(name))
        assert len(events) == len(fs.load_rows(name))
        assert all(event.collision_status == ei.STATUS_UNIQUE for event in events)


@pytest.mark.parametrize(
    "left,right",
    [
        ({"user_pseudo_id": None}, {"user_pseudo_id": "null"}),
        ({"user_id": None}, {"user_id": ""}),
    ],
)
def test_null_and_empty_stay_distinct(left, right):
    row = fs.load_rows("daily_modern.jsonl")[0]
    a = json.loads(json.dumps(row))
    b = json.loads(json.dumps(row))
    a.update(left)
    b.update(right)
    events = keyed([a, b])
    assert len({event.event_key for event in events}) == 2