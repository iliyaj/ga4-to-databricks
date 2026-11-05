"""Silver session entity."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta

import fixture_support as fs
import pytest

from ga4_pipeline.silver.events import transform_events
from ga4_pipeline.silver.sessions import (
    SESSION_KEY_VERSION,
    SESSION_RULE_VERSION,
    build_sessions,
)

PROPERTY_ID = "123456789"
STREAM_ID = "1234567890"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def silver(name):
    result = transform_events(fs.load_rows(name), PROPERTY_ID)
    return result.events, result.event_params


def micros(moment: datetime) -> int:
    return (moment - _EPOCH) // timedelta(microseconds=1)


def make_event(
    *,
    event_key="a" * 64,
    timestamp=datetime(2026, 8, 15, 1, 0, tzinfo=UTC),
    ordinal=1,
    event_name="page_view",
    user="fixture_user_x",
    ga_session_id=1001,
    stream_id=STREAM_ID,
    property_id=PROPERTY_ID,
    user_key=None,
    session_key=None,
    page_location=None,
    engagement_time_msec=None,
    device=None,
    geo=None,
):
    stamp = micros(timestamp) if timestamp is not None else None
    return {
        "event_key": event_key,
        "key_version": 1,
        "schema_version": 1,
        "property_id": property_id,
        "stream_id": stream_id,
        "event_date": timestamp.astimezone(fs.TZ).date() if timestamp is not None else None,
        "event_timestamp": timestamp,
        "event_timestamp_micros": stamp,
        "event_name": event_name,
        "user_pseudo_id": user,
        "user_id": None,
        "user_key": user_key,
        "session_key": session_key,
        "ga_session_id": ga_session_id,
        "ga_session_number": 7,
        "page_location": page_location,
        "page_title": None,
        "page_referrer": None,
        "link_url": None,
        "file_name": None,
        "file_extension": None,
        "engagement_time_msec": engagement_time_msec,
        "device_category": None if device is None else device[0],
        "device_os": None if device is None else device[1],
        "device_browser": None if device is None else device[2],
        "geo_city": None if geo is None else geo[0],
        "geo_region": None if geo is None else geo[1],
        "geo_country": None if geo is None else geo[2],
        "platform": "WEB",
        "collision_status": "unique",
        "event_ordinal": ordinal,
        "duplicate_rows_collapsed": 0,
        "identity_available": user is not None,
        "url_sanitizer_version": 1,
    }


def make_param(event_key, name, *, string_value=None, int_value=None):
    return {
        "event_key": event_key,
        "event_date": date(2026, 8, 15),
        "param_ordinal": 1,
        "param_name": name,
        "string_value": string_value,
        "int_value": int_value,
        "float_value": None,
        "double_value": None,
    }


def expected_session_key(namespace):
    payload = [SESSION_KEY_VERSION, "session", *namespace]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()


def by_ga_session_id(sessions, value):
    return {session["ga_session_id"]: session for session in sessions}[value]


def test_fixture_sessions_reconcile_to_eligible_namespaces():
    events, params = silver("daily_modern.jsonl")
    result = build_sessions(events, params)

    assert result.diagnostics["events_in"] == 28
    assert result.diagnostics["sessions_built"] == 10
    assert result.diagnostics["session_eligible_events"] == 24
    assert result.diagnostics["excluded_missing_ga_session_id"] == 2
    assert result.diagnostics["excluded_missing_user_identity"] == 2
    assert result.diagnostics["excluded_empty_user_identity"] == 0
    assert result.diagnostics["excluded_missing_timestamp"] == 0
    assert result.diagnostics["session_event_counts_reconcile"] is True
    assert len(result.event_session_keys) == 24
    assert len({session["session_key"] for session in result.sessions}) == 10


def test_sessions_cannot_merge_across_identities_streams_or_properties():
    base = {"timestamp": datetime(2026, 8, 15, 1, 0, tzinfo=UTC), "ga_session_id": 1001}
    other_user = make_event(**base, event_key="b" * 64, user="fixture_user_y")
    first = make_event(**base, user="fixture_user_x")
    other_stream = make_event(**base, event_key="c" * 64, user="fixture_user_x", stream_id="999")
    other_property = make_event(**base, event_key="d" * 64, user="fixture_user_x", property_id="999")
    null_stream = make_event(**base, event_key="e" * 64, user="fixture_user_x", stream_id=None)

    result = build_sessions([first, other_user, other_stream, other_property, null_stream], [])

    assert result.diagnostics["sessions_built"] == 5
    keys = {session["session_key"] for session in result.sessions}
    assert len(keys) == 5


def test_session_key_is_a_versioned_scoped_hash_of_the_namespace():
    namespace = (PROPERTY_ID, STREAM_ID, "fixture_user_x", 1001)
    event = make_event(ga_session_id=1001)

    result = build_sessions([event], [])

    assert result.sessions[0]["session_key"] == expected_session_key(namespace)
    assert result.sessions[0]["session_key_version"] == SESSION_KEY_VERSION == 1
    assert result.sessions[0]["session_rule_version"] == SESSION_RULE_VERSION == 1


def test_missing_or_empty_identity_never_forms_a_shared_session():
    events = [
        make_event(event_key="b" * 64, user=None),
        make_event(event_key="c" * 64, user=""),
        make_event(event_key="d" * 64, ga_session_id=None),
        make_event(event_key="e" * 64, timestamp=None),
    ]

    result = build_sessions(events, [])

    assert result.diagnostics["sessions_built"] == 0
    assert result.diagnostics["excluded_missing_user_identity"] == 1
    assert result.diagnostics["excluded_empty_user_identity"] == 1
    assert result.diagnostics["excluded_missing_ga_session_id"] == 1
    assert result.diagnostics["excluded_missing_timestamp"] == 1
    assert result.event_session_keys == {}


def test_string_typed_ga_session_id_fails_instead_of_casting():
    event = make_event(ga_session_id="1001")

    with pytest.raises(ValueError, match="integer or null"):
        build_sessions([event], [])


def test_cross_midnight_session_is_one_row_attributed_to_the_sydney_start_date():
    events, params = silver("daily_modern.jsonl")
    result = build_sessions(events, params)
    late = by_ga_session_id(result.sessions, 1010)

    assert late["event_count"] == 3
    assert late["session_date"] == date(2026, 8, 15)
    assert late["session_start_timestamp"] == datetime(2026, 8, 15, 13, 50, tzinfo=UTC)
    assert late["session_end_timestamp"] == datetime(2026, 8, 15, 14, 10, tzinfo=UTC)
    assert late["session_duration_seconds"] == 20 * 60.0
    assert sum(session["event_count"] for session in result.sessions) == 24


def test_dst_sessions_use_utc_elapsed_time_and_sydney_start_dates():
    events, params = silver("dst_boundary.jsonl")
    result = build_sessions(events, params)

    spring = by_ga_session_id(result.sessions, 8001)
    autumn = by_ga_session_id(result.sessions, 8002)

    assert spring["session_date"] == date(2026, 10, 4)
    assert spring["session_duration_seconds"] == 20 * 60.0
    assert autumn["session_date"] == date(2026, 4, 5)
    assert autumn["session_duration_seconds"] == 120 * 60.0


def test_engaged_rule_uses_exported_flag_in_both_value_shapes():
    engaged_string = make_event(event_key="b" * 64, timestamp=datetime(2026, 8, 15, 1, 1, tzinfo=UTC))
    engaged_int = make_event(event_key="c" * 64, timestamp=datetime(2026, 8, 15, 1, 2, tzinfo=UTC))
    not_engaged = make_event(event_key="d" * 64, ga_session_id=1002)
    mixed = make_event(event_key="e" * 64, ga_session_id=1003)
    params = [
        make_param("b" * 64, "session_engaged", string_value="1"),
        make_param("c" * 64, "session_engaged", int_value=1),
        make_param("d" * 64, "session_engaged", string_value="0"),
        make_param("e" * 64, "session_engaged", string_value="0"),
        make_param("e" * 64, "session_engaged", string_value="1"),
    ]

    result = build_sessions([engaged_string, engaged_int, not_engaged, mixed], params)

    engaged = {session["ga_session_id"]: session["is_engaged_session"] for session in result.sessions}
    assert engaged == {1001: True, 1002: False, 1003: True}
    assert result.diagnostics["sessions_with_engagement_evidence"] == 2
    assert result.diagnostics["engagement_evidence_events"] == 4
    assert result.diagnostics["engagement_evidence_shapes"] == {"string": 3, "int": 1}


def test_session_without_any_engaged_evidence_is_not_engaged():
    event = make_event()
    params = [make_param("a" * 64, "session_engaged", string_value="0")]

    result = build_sessions([event], params)

    assert result.sessions[0]["is_engaged_session"] is False
    assert result.diagnostics["engagement_evidence_shapes"] == {"string": 1}


def test_non_engaged_parameters_are_ignored_as_evidence():
    event = make_event()
    params = [
        make_param("a" * 64, "engagement_time_msec", int_value=1500),
        make_param("a" * 64, "ga_session_number", int_value=3),
    ]

    result = build_sessions([event], params)

    assert result.sessions[0]["is_engaged_session"] is False
    assert result.diagnostics["engagement_evidence_events"] == 0


def test_engagement_seconds_sum_contributions_while_duration_is_elapsed():
    events = [
        make_event(engagement_time_msec=1500, timestamp=datetime(2026, 8, 15, 1, 0, tzinfo=UTC)),
        make_event(
            event_key="b" * 64,
            engagement_time_msec=None,
            timestamp=datetime(2026, 8, 15, 1, 2, tzinfo=UTC),
        ),
        make_event(
            event_key="c" * 64,
            engagement_time_msec=800,
            timestamp=datetime(2026, 8, 15, 1, 5, tzinfo=UTC),
        ),
    ]

    result = build_sessions(events, [])
    session = result.sessions[0]

    assert session["engagement_seconds"] == 2.3
    assert session["session_duration_seconds"] == 5 * 60.0


def test_session_without_engagement_time_records_measured_zero():
    result = build_sessions([make_event()], [])

    assert result.sessions[0]["engagement_seconds"] == 0.0


def test_landing_exit_and_first_available_device_geo_follow_event_order():
    early = make_event(
        event_key="b" * 64,
        timestamp=datetime(2026, 8, 15, 1, 0, tzinfo=UTC),
        event_name="session_start",
        page_location=None,
        device=("mobile", "iOS", "Safari"),
        geo=("Melbourne", "Victoria", "Australia"),
    )
    middle = make_event(
        event_key="c" * 64,
        timestamp=datetime(2026, 8, 15, 1, 1, tzinfo=UTC),
        page_location="https://example.com/pricing",
        device=("desktop", "Windows", "Chrome"),
        geo=("Sydney", "New South Wales", "Australia"),
    )
    late = make_event(
        event_key="d" * 64,
        timestamp=datetime(2026, 8, 15, 1, 2, tzinfo=UTC),
        page_location="https://example.com/thanks",
    )

    result = build_sessions([early, middle, late], [])
    session = result.sessions[0]

    assert session["landing_page"] == "https://example.com/pricing"
    assert session["exit_page"] == "https://example.com/thanks"
    assert (session["device_category"], session["device_os"], session["device_browser"]) == (
        "mobile",
        "iOS",
        "Safari",
    )
    assert (session["geo_city"], session["geo_region"], session["geo_country"]) == (
        "Melbourne",
        "Victoria",
        "Australia",
    )


def test_session_without_pages_or_device_stays_null_for_unknown_members():
    result = build_sessions([make_event(page_location=None, device=None, geo=None)], [])

    session = result.sessions[0]
    assert session["landing_page"] is None
    assert session["exit_page"] is None
    assert session["device_category"] is None
    assert session["geo_country"] is None


def test_same_timestamp_events_order_deterministically_and_replays_stably():
    events, params = silver("daily_modern.jsonl")

    forward = build_sessions(events, params)
    backward = build_sessions(list(reversed(events)), list(reversed(params)))

    assert forward.sessions == backward.sessions
    assert forward.event_session_keys == backward.event_session_keys
    assert forward.diagnostics == backward.diagnostics


def test_late_event_updates_the_affected_session_across_dates_without_stale_rows():
    events, params = silver("daily_modern.jsonl")
    before = build_sessions(events, params)
    original = by_ga_session_id(before.sessions, 1010)

    late = make_event(
        event_key="f" * 64,
        timestamp=datetime(2026, 8, 15, 16, 0, tzinfo=UTC),
        user="fixture_user_010",
        ga_session_id=1010,
        page_location="https://example.com/blog",
    )
    after = build_sessions([*events, late], params)
    updated = by_ga_session_id(after.sessions, 1010)

    assert updated["session_key"] == original["session_key"]
    assert updated["event_count"] == original["event_count"] + 1
    assert updated["page_view_count"] == original["page_view_count"] + 1
    assert updated["session_date"] == original["session_date"]
    assert updated["exit_page"] == "https://example.com/blog"
    assert updated["session_end_timestamp"] == datetime(2026, 8, 15, 16, 0, tzinfo=UTC)
    assert after.diagnostics["sessions_built"] == before.diagnostics["sessions_built"]
    assert {s["session_key"] for s in after.sessions} == {s["session_key"] for s in before.sessions}


def test_earlier_correction_recomputes_start_and_session_date():
    events, params = silver("daily_modern.jsonl")
    corrected_start = make_event(
        event_key="f" * 64,
        timestamp=datetime(2026, 8, 14, 12, 0, tzinfo=UTC),
        user="fixture_user_010",
        ga_session_id=1010,
    )

    result = build_sessions([*events, corrected_start], params)
    session = by_ga_session_id(result.sessions, 1010)

    assert session["event_count"] == 4
    assert session["session_date"] == date(2026, 8, 14)
    assert session["session_start_timestamp"] == datetime(2026, 8, 14, 12, 0, tzinfo=UTC)


def test_identity_change_moves_the_event_between_sessions():
    events, params = silver("daily_modern.jsonl")
    moved = {**make_event(event_key="f" * 64, user="fixture_user_001", ga_session_id=1001)}
    moved["ga_session_id"] = 9999

    result = build_sessions([*events, moved], params)
    old = by_ga_session_id(result.sessions, 1001)
    new = by_ga_session_id(result.sessions, 9999)

    assert old["event_count"] == 2
    assert new["event_count"] == 1
    assert new["session_key"] == expected_session_key(
        (PROPERTY_ID, STREAM_ID, "fixture_user_001", 9999)
    )
    assert result.diagnostics["sessions_built"] == 11


def test_removing_an_event_recomputes_the_session_without_stale_rows():
    events, params = silver("daily_modern.jsonl")
    with_event = build_sessions(
        [*events, make_event(event_key="f" * 64, user="fixture_user_010", ga_session_id=1010)],
        params,
    )
    without_event = build_sessions(events, params)

    assert by_ga_session_id(with_event.sessions, 1010)["event_count"] == 4
    assert by_ga_session_id(without_event.sessions, 1010)["event_count"] == 3
    assert len(without_event.sessions) == 10
    assert without_event.event_session_keys == build_sessions(events, params).event_session_keys


def test_session_forms_from_events_without_a_session_start_row():
    event = make_event(event_name="user_engagement")

    result = build_sessions([event], [])

    assert result.diagnostics["sessions_built"] == 1
    assert result.sessions[0]["event_count"] == 1


def test_negative_engagement_time_is_rejected():
    event = make_event(engagement_time_msec=-1)

    with pytest.raises(ValueError, match="non-negative integer"):
        build_sessions([event], [])


def test_malformed_timestamp_shape_fails_for_eligible_events():
    event = make_event()
    event["event_timestamp_micros"] = "not-an-int"

    with pytest.raises(ValueError, match="event_timestamp_micros"):
        build_sessions([event], [])
