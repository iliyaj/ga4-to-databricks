from datetime import date

import fixture_support as fs
import pytest

from ga4_pipeline.gold import publish
from ga4_pipeline.silver.attribution import build_attribution

PROPERTY_ID = "123456789"
START = 1_790_000_000_000_000
EMPTY_COLLECTED = {"manual_source": None, "manual_medium": None, "manual_campaign_name": None,
                   "gclid": None, "dclid": None, "srsltid": None}


def _session(key="s1"):
    return {"session_key": key, "property_id": PROPERTY_ID, "session_date": date(2026, 10, 2)}


def _event(key, offset=0, session="s1", referrer=None):
    return {"event_key": key, "session_key": session, "event_timestamp_micros": START + offset,
            "event_ordinal": 0, "page_referrer": referrer}


def _traffic(collected=EMPTY_COLLECTED, last_click=None, first_user=None, present=True):
    item = {"traffic_source": first_user, "session_traffic_source_last_click": last_click,
            "collected_present": present}
    if present:
        item["collected_traffic_source"] = collected
    return item


def _one(events, traffic, sessions=None):
    result = build_attribution(sessions or [_session()], events, traffic)
    assert len(result.rows) == 1
    return result.rows[0]


@pytest.mark.parametrize(("last_click", "method", "expected"), [
    ({"cross_channel_campaign": {"source": "google", "medium": "organic",
                                 "campaign_name": "(organic)",
                                 "default_channel_group": "Organic Search"},
      "manual_campaign": {"source": "news", "medium": "email"}},
     "export_cross_channel", ("google", "organic", "(organic)", "Organic Search")),
    ({"cross_channel_campaign": None,
      "manual_campaign": {"source": "news", "medium": "email", "campaign_name": "launch"}},
     "export_manual_campaign", ("news", "email", "launch", None)),
])
def test_exported_session_attribution_wins_in_documented_order(last_click, method, expected):
    row = _one([_event("e1")], {"e1": _traffic(
        collected={**EMPTY_COLLECTED, "manual_source": "other", "manual_medium": "cpc"},
        last_click=last_click)})
    assert row["attribution_method"] == method
    assert (row["session_source"], row["session_medium"], row["session_campaign"],
            row["session_default_channel_group"]) == expected
    assert row["has_export_attribution"] is True
    assert (row["collected_source"], row["collected_medium"]) == ("other", "cpc")


@pytest.mark.parametrize(("collected", "referrer", "method", "expected"), [
    ({**EMPTY_COLLECTED, "manual_source": "newsletter", "manual_medium": "email",
      "manual_campaign_name": "oct"}, None, "collected_utm", ("newsletter", "email", "oct")),
    ({**EMPTY_COLLECTED, "manual_source": "partner"}, None, "collected_utm",
     ("partner", "(not set)", None)),
    ({**EMPTY_COLLECTED, "gclid": "Cj0-secret-click-id"}, None, "collected_gclid",
     ("google", "cpc", None)),
    ({**EMPTY_COLLECTED, "gclid": "Cj0-secret-click-id", "manual_source": "newsletter",
      "manual_medium": "email"}, None, "collected_gclid", ("google", "cpc", None)),
    (EMPTY_COLLECTED, "https://www.google.com.au/", "referrer_search", ("google", "organic", None)),
    (EMPTY_COLLECTED, "https://news.ycombinator.com/item?id=1", "referrer",
     ("news.ycombinator.com", "referral", None)),
    (EMPTY_COLLECTED, "https://example.com/pricing", "direct", ("(direct)", "(none)", None)),
    (EMPTY_COLLECTED, None, "direct", ("(direct)", "(none)", None)),
])
def test_reconstruction_paths_when_the_export_has_no_session_attribution(
    collected, referrer, method, expected,
):
    row = _one([_event("e1", referrer=referrer)], {"e1": _traffic(collected=collected)})
    assert row["attribution_method"] == method
    assert (row["session_source"], row["session_medium"], row["session_campaign"]) == expected
    assert row["has_export_attribution"] is False


def test_older_schema_without_collected_fields_is_unknown_not_direct():
    row = _one([_event("e1")], {"e1": _traffic(present=False)})
    assert row["attribution_method"] == "unknown"
    assert (row["session_source"], row["session_medium"]) == ("(unknown)", "(unknown)")


def test_older_schema_still_uses_an_external_referrer():
    row = _one([_event("e1", referrer="https://github.com/")], {"e1": _traffic(present=False)})
    assert (row["attribution_method"], row["session_source"]) == ("referrer", "github.com")


def test_returning_user_keeps_first_user_acquisition_separate_from_new_campaign():
    first_user = {"source": "google", "medium": "organic", "name": "(organic)"}
    row = _one([_event("e1")], {"e1": _traffic(
        collected={**EMPTY_COLLECTED, "manual_source": "newsletter", "manual_medium": "email",
                   "manual_campaign_name": "november"},
        first_user=first_user)})
    assert (row["first_user_source"], row["first_user_medium"], row["first_user_campaign"]) == (
        "google", "organic", "(organic)")
    assert (row["session_source"], row["session_medium"], row["session_campaign"]) == (
        "newsletter", "email", "november")
    assert row["has_first_user_attribution"] is True


def test_only_entry_events_supply_collected_and_referrer_evidence():
    events = [_event("e1"), _event("e2", offset=60_000_000, referrer="https://github.com/")]
    traffic = {"e1": _traffic(), "e2": _traffic(
        collected={**EMPTY_COLLECTED, "manual_source": "mid", "manual_medium": "session"})}
    row = _one(events, traffic)
    assert row["attribution_method"] == "direct"
    assert row["referrer_host"] is None and row["collected_source"] is None


def test_click_ids_are_flags_only():
    row = _one([_event("e1")], {"e1": _traffic(
        collected={**EMPTY_COLLECTED, "gclid": "Cj0-secret", "srsltid": "AfmB-secret"})})
    assert (row["has_gclid"], row["has_dclid"], row["has_srsltid"]) == (True, False, True)
    assert not any(isinstance(value, str) and "secret" in value for value in row.values())


def test_conflicting_exported_values_keep_the_first_and_are_counted():
    events = [_event("e1"), _event("e2", offset=1)]
    traffic = {
        "e1": _traffic(last_click={"cross_channel_campaign": {"source": "a", "medium": "referral"}}),
        "e2": _traffic(last_click={"cross_channel_campaign": {"source": "b", "medium": "referral"}}),
    }
    result = build_attribution([_session()], events, traffic)
    assert result.rows[0]["session_source"] == "a"
    assert result.diagnostics["sessions_with_conflicting_export_values"] == 1


def test_every_session_gets_exactly_one_row_even_without_events():
    sessions = [_session("s1"), _session("s2")]
    result = build_attribution(sessions, [_event("e1")], {"e1": _traffic()})
    assert [row["session_key"] for row in result.rows] == ["s1", "s2"]
    assert result.rows[1]["attribution_method"] == "unknown"


# The type-change fixture is rejected by the schema-drift gate before any release is built.
@pytest.mark.parametrize("name", [path.name for path in sorted(fs.GA4_ROOT.glob("*.jsonl"))
                                  if path.name != "schema_drift_type_change.jsonl"])
def test_release_attribution_joins_sessions_one_to_one(name):
    release = publish.build_release(fs.load_rows(name), PROPERTY_ID)
    keys = [row["session_key"] for row in release.attribution]
    assert len(keys) == len(set(keys)) == len(release.sessions)
    assert set(keys) == {session["session_key"] for session in release.sessions}
    assert release.validation["attribution_one_row_per_session"] is True


def test_live_export_shape_selects_cross_channel_and_historical_shape_is_not_direct():
    handover = publish.build_release(fs.load_rows("intraday_handover_daily.jsonl"), PROPERTY_ID)
    assert {row["attribution_method"] for row in handover.attribution} == {"export_cross_channel"}
    assert {(row["session_source"], row["session_medium"]) for row in handover.attribution} == {
        ("google", "organic")}
    historical = publish.build_release(fs.load_rows("schema_historical.jsonl"), PROPERTY_ID)
    assert "direct" not in {row["attribution_method"] for row in historical.attribution}


def test_late_rows_rebuild_the_affected_session_once():
    rows = fs.load_rows("intraday_handover_intraday.jsonl")
    before = publish.build_release(rows, PROPERTY_ID)
    after = publish.build_release(fs.load_rows("intraday_handover_daily.jsonl"), PROPERTY_ID)
    assert [row["session_key"] for row in after.attribution] == [
        row["session_key"] for row in before.attribution]
    assert before.attribution[0]["attribution_method"] != "export_cross_channel"
    assert after.attribution[0]["attribution_method"] == "export_cross_channel"
