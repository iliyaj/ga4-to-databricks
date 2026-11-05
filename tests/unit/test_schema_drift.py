"""Unit checks for schema drift classification against the Bronze contract."""

from __future__ import annotations

import json

import fixture_support as fs
import pytest

from ga4_pipeline.ingestion import bronze_contract
from ga4_pipeline.ingestion import schema_drift as sd

RECORDED_FINGERPRINT = "912c0a4f5166aff4579fd4467366904ab5482a1d620334ad83894a11a3cafe46"
EXPECTED = fs.load_expected()


def _findings(comparison, compatibility_class, result=None):
    return [
        finding
        for finding in comparison.findings
        if finding.compatibility_class == compatibility_class
        and (result is None or finding.compatibility_result == result)
    ]


def _find(comparison, path):
    return next(finding for finding in comparison.findings if finding.field_path == path)


def test_contract_matches_recorded_live_fingerprint():
    assert bronze_contract.CONTRACT_VERSION == 1
    assert bronze_contract.SOURCE_FAMILY == "events"
    assert sd.fingerprint_fields(bronze_contract.BRONZE_GA4_EVENTS) == RECORDED_FINGERPRINT


def test_contract_covers_required_fields_and_nested_payloads():
    fields = bronze_contract.BRONZE_GA4_EVENTS
    assert bronze_contract.REQUIRED_FIELDS <= set(fields)
    for column in ("event_params", "user_properties", "device", "geo", "privacy_info"):
        assert column in fields
    assert fields["event_date"] == "string"
    assert fields["event_timestamp"] == "bigint"
    tree = sd.tree_from_fields(fields)
    assert tree["event_params[].value.int_value"] == "bigint"
    assert tree["device.web_info.browser"] == "string"
    assert tree["user_properties[].value.set_timestamp_micros"] == "bigint"


def test_flatten_parses_nested_struct_and_array_types():
    tree = sd.tree_from_fields(
        {"a": "struct<x:bigint,b:struct<y:string>>", "b": "array<struct<k:string,v:bigint>>"}
    )
    assert tree == {
        "a": "struct<x:bigint,b:struct<y:string>>",
        "a.x": "bigint",
        "a.b": "struct<y:string>",
        "a.b.y": "string",
        "b": "array<struct<k:string,v:bigint>>",
        "b[]": "struct<k:string,v:bigint>",
        "b[].k": "string",
        "b[].v": "bigint",
    }


def test_fingerprint_matches_runner_formula():
    # Same formula as runner.schema_fingerprint: SHA-256 of sorted name:type pairs.
    fields = {"z": "string", "a": "bigint"}
    import hashlib

    expected = hashlib.sha256(b"a:bigint,z:string").hexdigest()
    assert sd.fingerprint_fields(fields) == expected


def test_identical_schema_produces_no_findings():
    tree = sd.tree_from_fields(bronze_contract.BRONZE_GA4_EVENTS)
    comparison = sd.compare_to_contract(tree, set(bronze_contract.KNOWN_PARAM_KEYS))
    assert comparison.compatible
    assert comparison.findings == ()


def test_modern_fixture_rows_missing_optional_fields_are_compatible():
    rows = fs.load_rows("daily_modern.jsonl")
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), sd.param_keys_from_rows(rows))
    missing = _findings(comparison, sd.CLASS_MISSING)
    assert missing
    assert all(finding.compatibility_result == sd.RESULT_COMPATIBLE for finding in missing)
    assert {finding.field_path for finding in missing} >= {
        "session_traffic_source_last_click",
        "batch_event_index",
        "batch_page_id",
        "event_bundle_sequence_id",
    }
    assert _findings(comparison, sd.CLASS_MISSING, sd.RESULT_INCOMPATIBLE) == []
    assert _findings(comparison, sd.CLASS_TYPE_CHANGE) == []
    # Fields present but null in every row stay unknown and produce no finding.
    present_null = {"collected_traffic_source", "privacy_info", "user_id"}
    assert present_null & {finding.field_path for finding in comparison.findings} == set()


def test_historical_fixture_missing_newer_batch_and_attribution_fields():
    rows = fs.load_rows("schema_historical.jsonl")
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), sd.param_keys_from_rows(rows))
    missing = {finding.field_path for finding in _findings(comparison, sd.CLASS_MISSING)}
    expected_missing = set(
        EXPECTED["scenarios"]["schema_historical.jsonl"]["missing_shape_fields"]
    )
    assert expected_missing <= missing
    assert {"batch_event_index", "batch_page_id", "batch_ordering_id", "event_bundle_sequence_id"} <= missing
    # Older attribution shapes are null plus a diagnostics flag, never invented.
    for path in expected_missing:
        assert _find(comparison, path).detail.startswith("field absent from an older export shape")


def test_additive_fixture_new_fields_are_retained_without_wide_table_migration():
    rows = fs.load_rows("schema_drift_additive.jsonl")
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), sd.param_keys_from_rows(rows))
    added = {finding.field_path for finding in _findings(comparison, sd.CLASS_ADDITIVE)}
    assert added == {"session_default_channel_group", "device.web_info.screen_resolution"}
    for finding in _findings(comparison, sd.CLASS_ADDITIVE):
        assert finding.compatibility_result == sd.RESULT_COMPATIBLE
        assert "no wide-table migration" in finding.detail
    # No additive finding forces an event-table column for a parameter key.
    param_findings = _findings(comparison, sd.CLASS_PARAMETER_SET)
    assert {finding.observed_type for finding in param_findings} == {"scroll_depth"}
    assert all(
        finding.compatibility_result == sd.RESULT_NON_STRUCTURAL for finding in param_findings
    )
    assert comparison.compatible


def test_additive_fixture_carries_batch_sequencing_fields():
    scenario = EXPECTED["scenarios"]["schema_drift_additive.jsonl"]
    rows = fs.load_rows("schema_drift_additive.jsonl")
    for name in scenario["batch_sequencing_fields"]:
        assert name in rows[0]
        assert isinstance(rows[0][name], int)
    # Older fixture shapes miss exactly these fields, with compatible results.
    historical = fs.load_rows("schema_historical.jsonl")
    comparison = sd.compare_to_contract(sd.tree_from_rows(historical), set())
    for name in scenario["batch_sequencing_fields"]:
        assert _find(comparison, name).compatibility_result == sd.RESULT_COMPATIBLE


def test_type_change_fixture_produces_actionable_incompatible_findings():
    rows = fs.load_rows("schema_drift_type_change.jsonl")
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), sd.param_keys_from_rows(rows))
    assert not comparison.compatible
    for path in EXPECTED["scenarios"]["schema_drift_type_change.jsonl"]["type_change_fields"]:
        finding = _find(comparison, path)
        assert finding.compatibility_class == sd.CLASS_TYPE_CHANGE
        assert finding.compatibility_result == sd.RESULT_INCOMPATIBLE
        assert finding.baseline_type
        assert finding.observed_type
        assert "blocked" in finding.detail
    assert _find(comparison, "event_timestamp").baseline_type == "bigint"
    # One row carries a numeric timestamp, the other a string: the observed
    # side is internally inconsistent, recorded as mixed.
    assert _find(comparison, "event_timestamp").observed_type == sd.MIXED_TYPE
    assert _find(comparison, "geo").baseline_type.startswith("struct<")
    assert _find(comparison, "geo").observed_type == "string"
    incompatible = [finding.field_path for finding in comparison.findings
                    if finding.compatibility_result == sd.RESULT_INCOMPATIBLE]
    assert incompatible == ["event_timestamp", "geo"]


def test_required_field_removal_is_incompatible_against_contract():
    tree = sd.tree_from_fields(
        {name: type_text for name, type_text in bronze_contract.BRONZE_GA4_EVENTS.items()
         if name != "user_pseudo_id"}
    )
    comparison = sd.compare_to_contract(tree, set())
    finding = _find(comparison, "user_pseudo_id")
    assert finding.compatibility_class == sd.CLASS_MISSING
    assert finding.compatibility_result == sd.RESULT_INCOMPATIBLE


def test_previous_run_rename_is_paired_with_same_parent_addition():
    previous = {"event_date": "string", "old_col": "string", "keep": "bigint"}
    current = {"event_date": "string", "new_col": "string", "keep": "bigint"}
    comparison = sd.compare_to_previous(
        sd.tree_from_fields(previous), sd.tree_from_fields(current), set(), set(), None, None
    )
    removed = _find(comparison, "old_col")
    assert removed.compatibility_class == sd.CLASS_RENAMED
    assert removed.compatibility_result == sd.RESULT_INCOMPATIBLE
    assert "new_col" in removed.detail
    assert not comparison.compatible


def test_previous_run_removal_without_addition_is_reported():
    previous = {"event_date": "string", "gone": "string"}
    current = {"event_date": "string"}
    comparison = sd.compare_to_previous(
        sd.tree_from_fields(previous), sd.tree_from_fields(current), set(), set(), None, None
    )
    removed = _find(comparison, "gone")
    assert removed.compatibility_class == sd.CLASS_REMOVED
    assert removed.compatibility_result == sd.RESULT_INCOMPATIBLE


def test_previous_run_type_change_is_incompatible():
    comparison = sd.compare_to_previous(
        {"event_timestamp": "bigint"}, {"event_timestamp": "string"}, set(), set(), None, None
    )
    finding = _find(comparison, "event_timestamp")
    assert finding.compatibility_class == sd.CLASS_TYPE_CHANGE
    assert not comparison.compatible


def test_struct_gaining_child_reports_one_additive_finding():
    grown = json.loads(json.dumps(bronze_contract.BRONZE_GA4_EVENTS))
    grown["traffic_source"] = grown["traffic_source"].replace(
        "struct<name:string,", "struct<name:string,tracking_id:string,"
    )
    comparison = sd.compare_to_contract(sd.tree_from_fields(grown), set())
    added = [finding.field_path for finding in _findings(comparison, sd.CLASS_ADDITIVE)]
    assert added == ["traffic_source.tracking_id"]
    assert _findings(comparison, sd.CLASS_TYPE_CHANGE) == []
    assert comparison.compatible


def test_struct_collapsing_to_scalar_reports_one_type_change():
    collapsed = {
        name: type_text for name, type_text in bronze_contract.BRONZE_GA4_EVENTS.items()
        if name != "geo"
    }
    collapsed["geo"] = "string"
    comparison = sd.compare_to_contract(sd.tree_from_fields(collapsed), set())
    finding = _find(comparison, "geo")
    assert finding.compatibility_class == sd.CLASS_TYPE_CHANGE
    assert finding.compatibility_result == sd.RESULT_INCOMPATIBLE
    # The collapsed struct's children are not separately reported.
    assert not any(
        finding.field_path.startswith("geo.") for finding in comparison.findings
    )


def test_vanished_parameter_keys_are_non_structural_and_only_against_previous_run():
    comparison = sd.compare_to_previous(
        sd.tree_from_fields({"event_date": "string"}),
        sd.tree_from_fields({"event_date": "string"}),
        {"ga_session_id", "page_referrer"},
        {"ga_session_id"},
        None,
        None,
    )
    gone = _find(comparison, "event_params.page_referrer")
    assert gone.compatibility_class == sd.CLASS_PARAMETER_SET
    assert gone.compatibility_result == sd.RESULT_NON_STRUCTURAL

    contract_comparison = sd.compare_to_contract(
        sd.tree_from_fields({"event_date": "string"}), set()
    )
    assert _findings(contract_comparison, sd.CLASS_PARAMETER_SET) == []


def test_mixed_row_types_for_one_field_are_incompatible():
    rows = [
        {"event_date": "20260818", "event_timestamp": 1},
        {"event_date": "20260818", "event_timestamp": "oops"},
    ]
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), set())
    finding = _find(comparison, "event_timestamp")
    assert finding.compatibility_class == sd.CLASS_TYPE_CHANGE
    assert finding.observed_type == sd.MIXED_TYPE


def test_null_only_fields_do_not_conflict():
    rows = [{"user_id": None, "event_date": "20260818"}]
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), set())
    assert _findings(comparison, sd.CLASS_TYPE_CHANGE) == []
    # The field exists (null) but its type is unproven from data: no finding.
    assert not any(finding.field_path == "user_id" for finding in comparison.findings)


def test_every_fixture_scenario_is_versioned_and_counted():
    assert EXPECTED["fixture_version"] == 3
    for name, scenario in EXPECTED["scenarios"].items():
        if not name.endswith(".jsonl"):
            continue
        rows = fs.load_rows(name)
        assert scenario["raw_rows"] == len(rows)
        assert scenario["distinct_events"] == len(fs.distinct_events(rows))


def test_summary_reports_incompatible_paths():
    rows = fs.load_rows("schema_drift_type_change.jsonl")
    comparison = sd.compare_to_contract(sd.tree_from_rows(rows), set())
    assert "INCOMPATIBLE" in comparison.summary()
    assert "event_timestamp" in comparison.summary()


def test_iso_date_conversion_for_provenance():
    from ga4_pipeline.ingestion.runner import _iso_date

    assert _iso_date("20260921") == "2026-09-21"
    assert _iso_date("2026-09-21") == "2026-09-21"


@pytest.mark.parametrize(
    "type_text",
    ["string", "bigint", "double", "boolean"],
)
def test_flatten_keeps_leaf_types_atomic(type_text):
    tree: dict[str, str] = {}
    sd.flatten_type("col", type_text, tree)
    assert tree == {"col": type_text}
