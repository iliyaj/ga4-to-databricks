import json
from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from google.api_core.exceptions import Forbidden, NotFound

from ga4_pipeline.ingestion import replay
from ga4_pipeline.ingestion.missing_exports import ASSUMED_ZERO_STATUS, MissingExportCheck

DAY = date(2026, 10, 1)


@pytest.fixture
def checks(monkeypatch):
    records = {}

    def sql(w, warehouse, statement, parameters):
        values = {item.name: item.value for item in parameters}
        scope = (values["property_id"], values["source_dataset"])
        if statement.startswith("MERGE"):
            key = (*scope, values["event_date"], values["check_id"])
            records.setdefault(key, "MISSING")
            return []
        if statement.startswith("UPDATE"):
            for key in records:
                if key[:3] == (*scope, values["event_date"]):
                    records[key] = "RESOLVED"
            return []
        return [(key[2], key[3]) for key, status in records.items()
                if key[:2] == scope and status == "MISSING"]

    monkeypatch.setattr("ga4_pipeline.ingestion.missing_exports.run_sql", sql)

    def create(attempt, dataset="project.analytics_123456789"):
        return MissingExportCheck(Mock(), None, "test", "123456789", dataset, "run-1", attempt)

    return create, records


def test_first_missing_attempt_creates_assumed_zero_without_repeated_writes(checks):
    create, records = checks
    check = create("attempt-1")
    evidence = check.record_missing(DAY)
    assert evidence == {
        "status": ASSUMED_ZERO_STATUS, "property_id": "123456789",
        "source_dataset": "project.analytics_123456789", "event_date": "2026-10-01",
        "event_count": 0, "missing_checks": 1, "attempt_ids": ["attempt-1"],
    }
    assert check.missing_count(DAY) == 1
    assert len(records) == 1
    assert check.record_missing(DAY) == evidence
    assert create("next-day-run").record_missing(DAY) == evidence
    assert len(records) == 1


def test_existing_missing_attempts_are_accepted_without_changing_their_history(checks):
    create, records = checks
    for index in range(1, 4):
        records[("123456789", "project.analytics_123456789", DAY.isoformat(),
                 f"old-attempt-{index}")] = "MISSING"
    evidence = create("recovery").record_missing(DAY)
    assert evidence["missing_checks"] == 3
    assert evidence["attempt_ids"] == [f"old-attempt-{index}" for index in range(1, 4)]
    assert len(records) == 3


def test_present_source_resets_missing_history_and_later_gaps_start_at_one(checks):
    create, records = checks
    create("first-missing").record_missing(DAY)
    check = create("source-arrived")
    check.record_present(DAY)
    assert all(status == "RESOLVED" for status in records.values())
    new = create("later-gap")
    assert new.record_missing(DAY)["attempt_ids"] == ["later-gap"]
    assert new.missing_count(DAY) == 1


def test_days_and_source_datasets_have_independent_counts(checks):
    create, _ = checks
    create("first-missing").record_missing(DAY)
    check = create("new-attempt")
    assert check.record_missing(date(2026, 10, 2))["missing_checks"] == 1
    assert create("new-attempt", dataset="other.analytics_123456789").record_missing(
        DAY)["missing_checks"] == 1


def test_counters_do_not_turn_database_errors_into_zeros(monkeypatch):
    sql = Mock(side_effect=RuntimeError("database unavailable"))
    monkeypatch.setattr("ga4_pipeline.ingestion.missing_exports.run_sql", sql)
    with pytest.raises(RuntimeError, match="database unavailable"):
        MissingExportCheck(Mock(), None, "test", "123456789", "project.dataset", "run", "attempt")


def test_missing_table_is_strict_without_policy_and_zero_on_first_policy_check(
    monkeypatch, checks
):
    create, _ = checks
    client = Mock()
    client.get_table.side_effect = NotFound("absent")
    monkeypatch.setattr(replay.bigquery, "Client", Mock(return_value=client))
    source = replay.BigQuerySource("project", "analytics_123456789")
    with pytest.raises(replay.SourceMissing, match="SOURCE_MISSING"):
        source.snapshot(DAY)
    source.missing_export_check = create("attempt-1")
    snapshot = source.snapshot(DAY)
    assert snapshot.rows == []
    assert snapshot.table_modified == ASSUMED_ZERO_STATUS
    assert snapshot.zero_event_evidence["missing_checks"] == 1
    client.query.assert_not_called()
    plan = replay.make_plan("run", "123456789", DAY, DAY, "fallback", [], [snapshot])
    assert ASSUMED_ZERO_STATUS in replay._snapshot_evidence(plan)


def test_other_bigquery_errors_do_not_count_as_missing_attempts(monkeypatch, checks):
    create, records = checks
    client = Mock()
    client.get_table.side_effect = Forbidden("access denied")
    monkeypatch.setattr(replay.bigquery, "Client", Mock(return_value=client))
    source = replay.BigQuerySource("project", "analytics_123456789",
                                   missing_export_check=create("attempt"))
    with pytest.raises(Forbidden):
        source.snapshot(DAY)
    assert records == {}


def test_source_appearing_during_zero_fallback_requires_real_snapshot(monkeypatch):
    client = Mock()
    client.get_table.side_effect = [NotFound("absent"), Mock()]
    monkeypatch.setattr(replay.bigquery, "Client", Mock(return_value=client))
    check = Mock()
    check.record_missing.return_value = {"status": ASSUMED_ZERO_STATUS, "event_count": 0}
    source = replay.BigQuerySource("project", "analytics_123456789", missing_export_check=check)
    with pytest.raises(RuntimeError, match="appeared"):
        source.snapshot(DAY)


def test_real_export_replaces_assumption_and_resolves_previous_checks(monkeypatch, checks):
    create, records = checks
    create("first-missing").record_missing(DAY)
    check = create("late-export")
    client = Mock()
    client.get_table.return_value = SimpleNamespace(
        modified=datetime(2026, 10, 3, tzinfo=UTC), etag="current")
    raw = {"event_date": "20261001", "event_name": "page_view"}
    query = Mock()
    query.result.return_value = [SimpleNamespace(row_json=json.dumps(raw))]
    client.query.side_effect = [SimpleNamespace(total_bytes_processed=100), query]
    monkeypatch.setattr(replay.bigquery, "Client", Mock(return_value=client))
    source = replay.BigQuerySource("project", "analytics_123456789", missing_export_check=check)
    snapshot = source.snapshot(DAY)
    assert snapshot.rows == [raw]
    assert snapshot.zero_event_evidence is None
    assert snapshot.table_modified != ASSUMED_ZERO_STATUS
    assert all(status == "RESOLVED" for status in records.values())


@pytest.mark.parametrize("missing_checks", [1, 2, 3, 4])
def test_assumption_survives_later_windows_and_real_source_supersedes_it(
    monkeypatch, missing_checks,
):
    proof = {"status": ASSUMED_ZERO_STATUS, "event_count": 0, "missing_checks": missing_checks,
             "property_id": "123456789", "event_date": "2026-10-01"}
    rows = [[json.dumps({"2026-10-01": {"rows": 0, "zero_event_evidence": proof}})],
            [json.dumps({"2026-10-02": {"rows": 97}})]]
    monkeypatch.setattr(replay, "run_sql", Mock(return_value=rows))
    assert replay.active_zero_event_dates(Mock(), None, "test", "123456789") == (DAY,)
    rows.append([json.dumps({"2026-10-01": {"rows": 1}})])
    assert replay.active_zero_event_dates(Mock(), None, "test", "123456789") == ()
