"""Gold download-click facts built and gated with the release."""

from __future__ import annotations

import copy
from dataclasses import replace

import fixture_support as fs
import pytest

from ga4_pipeline.gold import publish
from ga4_pipeline.gold.fact_download_clicks import build_fact_download_clicks

PROPERTY_ID = "123456789"


def _installer_rows():
    rows = copy.deepcopy(fs.load_rows("daily_modern.jsonl"))
    for row in rows:
        if row["event_name"] == "file_download":
            row["event_name"] = "installer_download"
            row["event_params"] = [p for p in row["event_params"] if p["key"] not in {"link_url", "page_location"}]
            for key, value in (("link_url", "https://updates.example.com/ExampleApp_0.2.18_x64_en-US.msi"),
                               ("page_location", "https://example.com/downloads/")):
                row["event_params"].append({"key": key, "value": {
                    "string_value": value, "int_value": None, "float_value": None, "double_value": None}})
    return rows


def test_release_publishes_one_click_fact_per_silver_click():
    result = publish.build_release(_installer_rows(), PROPERTY_ID)

    assert len(result.download_clicks) == 4
    assert sum(fact["session_key"] is None for fact in result.click_facts) == 1
    assert [fact["event_key"] for fact in result.click_facts] == [
        click["event_key"] for click in result.download_clicks
    ]
    events = {fact["event_key"]: fact for fact in result.event_facts}
    for fact in result.click_facts:
        assert fact["click_type"] == "installer"
        assert fact["download_click_count"] == 1
        assert (fact["target_os"], fact["architecture"], fact["app_version"]) == ("Windows", "x64", "0.2.18")
        assert fact["origin_page_key"] == events[fact["event_key"]]["page_key"]
    assert result.validation["download_click_facts"] is True


def test_validation_fails_when_click_facts_drift_from_silver_clicks():
    result = publish.build_release(_installer_rows(), PROPERTY_ID)

    with pytest.raises(ValueError, match="download_click_facts"):
        publish.validate_release(replace(result, click_facts=result.click_facts[:-1]))
    doubled = [dict(result.click_facts[0], download_click_count=2), *result.click_facts[1:]]
    with pytest.raises(ValueError, match="download_click_facts"):
        publish.validate_release(replace(result, click_facts=doubled))


def test_click_without_session_keeps_null_session_and_missing_event_fact_fails():
    click = {"event_key": "k", "property_id": PROPERTY_ID, "event_date": None, "event_timestamp": None,
             "session_key": None, "destination_url": "https://example.com/downloads/",
             "classification_rule_version": 2, "classification_status": "accepted"}
    event = {"event_key": "k", "event_name": "download_cta_click", "date_key": 20261001, "page_key": "p"}

    [fact] = build_fact_download_clicks([click], [event], {"download_cta_click": "cta"})
    assert (fact["session_key"], fact["click_type"], fact["asset_key"]) == (None, "cta", None)
    with pytest.raises(ValueError, match="no matching event fact"):
        build_fact_download_clicks([click], [], {"download_cta_click": "cta"})
