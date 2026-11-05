from datetime import UTC, date, datetime, timedelta

import yaml

from ga4_pipeline.silver.download_clicks import build_download_clicks


def _event(key, name="download_cta_click", url="https://example.com/downloads/"):
    return {
        "event_key": key,
        "property_id": "123456789",
        "event_date": date(2026, 9, 26),
        "event_timestamp": datetime(2026, 9, 26, tzinfo=UTC),
        "event_name": name,
        "page_location": "https://example.com/?utm_source=test&secret=hidden",
        "link_url": url,
        "device_os": "Windows",
        "user_key": None,
        "session_key": None,
    }


def test_classifies_only_observed_cta_destination_and_preserves_repeat_clicks():
    repeated = [
        _event("first", url="https://example.com/downloads/?utm_source=test&token=hidden"),
        _event("second"),
    ]
    for event in repeated:
        event["session_key"] = "same-session"
    rows = [
        *repeated,
        _event("view", name="downloads_page_view"),
        _event("outbound", name="click", url="https://github.com/example-org/example-issues"),
        _event("wrong", url="https://example.com/pricing/"),
    ]
    first = build_download_clicks(rows)
    replay = build_download_clicks(list(reversed(rows)))

    assert {click["event_key"] for click in first.clicks} == {"first", "second"}
    assert {click["event_key"] for click in replay.clicks} == {"first", "second"}
    assert first.diagnostics["reasons"] == {
        "accepted": 2,
        "possible_duplicate_tag_events": 0,
        "unclassified_event": 2,
        "unmatched_destination": 1,
    }
    for click in first.clicks:
        assert click["destination_url"] == "https://example.com/downloads/"
        assert click["origin_page"] == "https://example.com/"
        assert click["session_key"] == "same-session"
        assert click["user_key"] is None
        assert click["target_os"] is None
        assert click["asset_key"] is None


def test_rejects_non_website_origin_and_duplicate_canonical_key():
    anonymous_click = build_download_clicks([_event("anonymous")]).clicks[0]
    assert anonymous_click["session_key"] is None
    assert anonymous_click["user_key"] is None

    outside = _event("outside")
    outside["page_location"] = "https://example.org/"
    assert build_download_clicks([outside]).clicks == []

    missing_time = _event("missing-time")
    missing_time["event_timestamp"] = None
    assert build_download_clicks([missing_time]).diagnostics["reasons"] == {
        "missing_event_time": 1,
        "possible_duplicate_tag_events": 0,
    }

    import pytest

    with pytest.raises(ValueError, match="duplicate canonical event keys"):
        build_download_clicks([_event("same"), _event("same")])


def test_ambiguous_cross_tag_pair_is_flagged_without_merging(tmp_path):
    from ga4_pipeline.silver.download_clicks import RULE_PATH

    config = yaml.safe_load(RULE_PATH.read_text())
    config["events"]["installer_download"] = config["events"]["download_cta_click"]
    rule_path = tmp_path / "download_events.yaml"
    rule_path.write_text(yaml.safe_dump(config))
    first = _event("custom")
    second = _event("automatic", name="installer_download")
    second["event_timestamp"] += timedelta(seconds=1)
    first["session_key"] = second["session_key"] = "same-session"

    result = build_download_clicks([first, second], rule_path)

    assert len(result.clicks) == 2
    assert {click["event_key"] for click in result.clicks} == {"custom", "automatic"}
    assert {click["classification_status"] for click in result.clicks} == {"possible_duplicate_tag"}
    assert result.diagnostics["reasons"]["possible_duplicate_tag_events"] == 2


def _installer(key, file_name):
    event = _event(key, name="installer_download", url=f"https://updates.example.com/{file_name}")
    event["page_location"] = "https://example.com/downloads/"
    return event


def test_installer_clicks_take_asset_fields_from_the_destination_file_name():
    rows = [
        _installer("deb", "ExampleApp_0.2.13_amd64.deb"),
        _installer("dmg", "ExampleApp_0.2.16_macos-aarch64.dmg"),
        _installer("msi", "ExampleApp_0.2.18_x64_en-US.msi?token=hidden"),
        _installer("other", "release-notes.txt"),
        _event("cta-to-updates", url="https://updates.example.com/ExampleApp_0.2.13_amd64.deb"),
        _event("installer-elsewhere", name="installer_download", url="https://example.org/ExampleApp_0.2.13_amd64.deb"),
    ]
    result = build_download_clicks(rows)
    by_key = {click["event_key"]: click for click in result.clicks}

    assert set(by_key) == {"deb", "dmg", "msi", "other"}
    assert result.diagnostics["click_types"] == {"download_cta_click": "cta", "installer_download": "installer"}
    assert result.diagnostics["reasons"]["unknown_asset"] == 1
    assert result.diagnostics["reasons"]["unmatched_destination"] == 1
    assert result.diagnostics["reasons"]["invalid_destination"] == 1
    assert {k: by_key["deb"][k] for k in ("target_os", "architecture", "version", "file_extension")} == {
        "target_os": "Linux", "architecture": "amd64", "version": "0.2.13", "file_extension": "deb"}
    assert (by_key["dmg"]["target_os"], by_key["dmg"]["architecture"]) == ("macOS", "Apple silicon")
    assert by_key["msi"]["destination_url"] == "https://updates.example.com/ExampleApp_0.2.18_x64_en-US.msi"
    assert (by_key["msi"]["asset_key"], by_key["msi"]["metadata_source"]) == (
        "ExampleApp_0.2.18_x64_en-US.msi", "destination_url")
    assert all(by_key["other"][k] is None for k in ("asset_key", "target_os", "version", "metadata_source"))
    assert all(click["classification_rule_version"] == 2 for click in result.clicks)
