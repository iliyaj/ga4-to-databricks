"""Unit checks for the versioned GA4 daily ingestion spec."""

from __future__ import annotations

from pathlib import Path

import pytest

from ga4_pipeline.ingestion.spec import IngestionSpecError, load_spec, to_pipeline_spec

REPO_ROOT = Path(__file__).resolve().parents[2]
SPEC_PATH = REPO_ROOT / "resources" / "ingestion" / "ga4_daily.yaml"


@pytest.fixture(scope="module")
def spec():
    return load_spec(SPEC_PATH)


def test_spec_values_match_validated_platform_state(spec) -> None:
    assert spec.pipeline_name == "ga4pi16_ga4_daily_bronze"
    assert spec.connection_name == "ga4_bigquery"
    assert spec.source_type == "GA4_RAW_DATA"
    assert spec.source_catalog == "your-gcp-project"
    assert spec.source_schema == "analytics_123456789"
    assert spec.destination_catalog == "analytics_dev"
    assert spec.destination_schema == "bronze"
    assert spec.schedule in (None, "none")
    assert [family.name for family in spec.table_families] == ["events"]


def test_source_catalog_is_present(spec) -> None:
    table = to_pipeline_spec(spec).ingestion_definition.objects[0].table
    assert table.source_catalog == "your-gcp-project"
    assert table.source_table == "events"


def test_pipeline_spec_shape_matches_validated_ingestion_definition(spec) -> None:
    pipeline_spec = to_pipeline_spec(spec)
    definition = pipeline_spec.ingestion_definition
    assert pipeline_spec.name == spec.pipeline_name
    assert pipeline_spec.catalog == "analytics_dev"
    assert pipeline_spec.schema == "bronze"
    assert definition.connection_name == "ga4_bigquery"
    assert definition.source_type.value == "GA4_RAW_DATA"
    table = definition.objects[0].table
    assert table.destination_catalog == "analytics_dev"
    assert table.destination_schema == "bronze"
    assert table.destination_table == "ga4_events"


def test_spec_contains_no_credential_like_keys() -> None:
    load_spec(SPEC_PATH)


def test_missing_source_catalog_is_rejected(tmp_path: Path) -> None:
    body = SPEC_PATH.read_text().replace("  catalog: your-gcp-project\n", "")
    path = tmp_path / "spec.yaml"
    path.write_text(body)
    with pytest.raises(IngestionSpecError):
        load_spec(path)


def test_credential_like_key_is_rejected(tmp_path: Path) -> None:
    body = SPEC_PATH.read_text().replace(
        "schedule: none", "api_key: should-not-exist\nschedule: none"
    )
    path = tmp_path / "spec.yaml"
    path.write_text(body)
    with pytest.raises(IngestionSpecError):
        load_spec(path)
