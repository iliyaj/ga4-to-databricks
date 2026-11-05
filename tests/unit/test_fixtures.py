from __future__ import annotations

import json

import fixture_support as fs
import pytest

EXPECTED = fs.load_expected()
SCENARIOS = {name: value for name, value in EXPECTED["scenarios"].items() if name.endswith(".jsonl")}
ALL_ROWS = {name: fs.load_rows(name) for name in SCENARIOS}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_scenario_counts_match_expected(name):
    expected = SCENARIOS[name]
    rows = ALL_ROWS[name]
    distinct = fs.distinct_events(rows)
    clicks = fs.logical_download_clicks(rows)
    identified = [click for click in clicks if fs.session_key(click) is not None]

    assert len(rows) == expected["raw_rows"]
    assert len(distinct) == expected["distinct_events"]
    assert fs.events_by_name(distinct) == expected["events_by_name"]
    assert len(fs.eligible_sessions(rows)) == expected["eligible_sessions"]
    assert len(fs.sessions_with_download_click(rows)) == expected["sessions_with_download_click"]
    assert len(clicks) == expected["logical_download_clicks"]
    assert len(identified) == expected["identified_download_clicks"]
    assert len(clicks) - len(identified) == expected["unidentified_download_clicks"]
    assert fs.download_click_rate(rows) == pytest.approx(expected["session_download_click_rate"])
    assert len(rows) - len(distinct) == expected["duplicate_delivery_rows"]
    assert len(fs.duplicate_instrumentation_groups(rows)) == expected["duplicate_instrumentation_groups"]
    assert fs.genuine_repeat_clicks(rows) == expected["genuine_repeat_clicks"]
    assert len(fs.same_timestamp_groups(rows)) == expected["same_timestamp_event_groups"]
    assert fs.events_with_duplicate_param_keys(rows) == expected["events_with_duplicate_param_keys"]
    assert len(fs.midnight_spanning_sessions(rows)) == expected["midnight_spanning_sessions"]
    assert len(fs.events_without_session(rows)) == expected["events_without_session"]
    assert len(fs.missing_identity_events(rows)) == expected["missing_identity_events"]
    if "late_arrival_events" in expected:
        assert len(fs.late_arrival_events(rows, "20260815")) == expected["late_arrival_events"]
    if "classification" in expected:
        assert fs.classification_counts(rows) == expected["classification"]
    if "file_extensions" in expected:
        assert fs.click_extensions(rows) == expected["file_extensions"]


def test_modern_and_historical_schema_shapes():
    modern = fs.load_rows("daily_modern.jsonl")
    assert all("collected_traffic_source" in row for row in modern)
    assert all("privacy_info" in row for row in modern)

    historical = fs.load_rows("schema_historical.jsonl")
    missing = EXPECTED["scenarios"]["schema_historical.jsonl"]["missing_shape_fields"]
    assert all(field not in row for row in historical for field in missing)


def test_midnight_and_reprocessing_boundary_sessions():
    modern = fs.load_rows("daily_modern.jsonl")
    spanning = fs.midnight_spanning_sessions(modern)
    assert spanning == {("fixture_user_010", 1010)}
    assert {row["event_date"] for row in modern if fs.session_key(row) == ("fixture_user_010", 1010)} == {
        "20260815",
        "20260816",
    }

    historical = fs.load_rows("schema_historical.jsonl")
    spanning = fs.midnight_spanning_sessions(historical)
    assert spanning == {("fixture_hist_user_001", 7001)}
    assert {row["event_date"] for row in historical if fs.session_key(row) == ("fixture_hist_user_001", 7001)} == {
        "20260731",
        "20260801",
    }


def test_dst_boundary_sessions_keep_utc_and_local_clock_semantics():
    rows = fs.load_rows("dst_boundary.jsonl")
    expected = EXPECTED["scenarios"]["dst_boundary.jsonl"]
    for session_id in (8001, 8002):
        key = str(session_id)
        assert fs.session_utc_minutes(rows, session_id) == pytest.approx(expected["session_utc_elapsed_minutes"][key])
        assert fs.session_local_clock_minutes(rows, session_id) == pytest.approx(
            expected["session_local_clock_minutes"][key]
        )


def test_intraday_daily_overlap_is_byte_identical_and_not_double_counted():
    expected = EXPECTED["scenarios"]["intraday_handover"]
    intraday = fs.load_rows(expected["files"][0])
    daily = fs.load_rows(expected["files"][1])
    intraday_events = {fs.canonical(row) for row in intraday}
    daily_events = {fs.canonical(row) for row in daily}
    assert len(intraday_events & daily_events) == expected["overlap_rows"]
    assert len(intraday_events | daily_events) == expected["unique_events_union"]


def test_daily_handover_rows_carry_optional_attribution_and_user_fields():
    rows = fs.load_rows("intraday_handover_daily.jsonl")
    latest = max(rows, key=lambda row: row["event_timestamp"])
    last_click = latest["session_traffic_source_last_click"]["cross_channel_campaign"]
    assert last_click["campaign_name"] == "fixture_campaign"
    assert latest["user_properties"][0]["value"]["string_value"] == "fixture_free"


def test_ten_session_download_rate_fixture():
    rows = fs.load_rows("daily_modern.jsonl")
    assert len(fs.eligible_sessions(rows)) == 10
    clicks = fs.logical_download_clicks(rows)
    return_clicks = [click for click in clicks if fs.classification(click) == "classified"]
    assert len(return_clicks) == 2
    assert len(fs.sessions_with_download_click(rows)) == 2
    assert fs.download_click_rate(rows) == pytest.approx(0.2)
    unidentified = [click for click in clicks if fs.session_key(click) is None]
    assert len(unidentified) == 1


def test_rows_are_synthetic_and_free_of_secrets():
    forbidden_keys = {"secret", "password", "api_key", "credential", "email"}

    def walk(value):
        if isinstance(value, dict):
            for key, item in value.items():
                assert key.lower() not in forbidden_keys, key
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    for name, rows in ALL_ROWS.items():
        for row in rows:
            user = row.get("user_pseudo_id")
            assert user is None or user.startswith("fixture_"), (name, user)
            assert row.get("user_id") is None, name
            walk(row)


def test_expected_outputs_are_versioned():
    assert EXPECTED["fixture_version"] == 3
    assert EXPECTED["assumptions"]["count_rule_version"] == 1
    for name, scenario in SCENARIOS.items():
        assert scenario["raw_rows"] == len(ALL_ROWS[name])
    json.dumps(EXPECTED)