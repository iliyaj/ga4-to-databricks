from datetime import date
from unittest.mock import Mock

from google.api_core.exceptions import NotFound

from ga4_pipeline.ingestion.daily_readiness import assess, source_counts


def test_missing_source_never_passes_as_empty_day() -> None:
    assert assess(None, 0, 0, 0) == "SOURCE_MISSING"


def test_readiness_requires_all_layers_to_match_source() -> None:
    assert assess(12, 12, 12, 12) == "COUNTS_MATCH"
    assert assess(12, 11, 11, 11) == "BRONZE_MISMATCH"
    assert assess(12, 12, 12, 11) == "PUBLICATION_MISMATCH"


def test_missing_export_does_not_issue_a_count_query() -> None:
    client = Mock()
    client.get_table.side_effect = NotFound("not found")

    assert source_counts(client, "project.dataset.events_20260926", date(2026, 9, 26)) is None
    client.query.assert_not_called()
