from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ga4_pipeline.ingestion import replay
from ga4_pipeline.orchestration import daily


@pytest.fixture
def stages(monkeypatch):
    source = Mock()
    target = date(2026, 10, 2)
    zero = date(2026, 10, 1)

    def snapshot(day):
        evidence = {"status": "ASSUMED_ZERO_MISSING_EXPORT", "event_count": 0} if day == zero else None
        return replay.SourceDate(day, [], "modified", replay._content_hash([]), 0, evidence)

    source.snapshot.side_effect = snapshot
    monkeypatch.setattr(daily, "WorkspaceClient", Mock())
    monkeypatch.setattr(daily, "_credentials", Mock(return_value=None))
    check = Mock()
    check.missing_count.return_value = 3
    monkeypatch.setattr(daily, "MissingExportCheck", Mock(return_value=check))
    monkeypatch.setattr(daily.replay, "BigQuerySource", Mock(return_value=source))
    monkeypatch.setattr(daily, "source_counts", Mock(return_value=(97, 1, "modified")))
    monkeypatch.setattr(daily, "layer_count", Mock(
        side_effect=lambda w, warehouse, table, day, **kwargs: 97 if day == target else 0))
    mocks = {}
    for name in ("initialize", "claim_lock", "release_lock", "apply_plan"):
        mocks[name] = Mock()
        monkeypatch.setattr(daily.replay, name, mocks[name])
    monkeypatch.setattr(daily.replay, "daily_window", Mock(
        side_effect=lambda w, warehouse, catalog, property_id, day, lookback:
        replay.normal_window(day, lookback)))
    monkeypatch.setattr(daily.replay, "read_effective_rows", Mock(return_value=[]))
    monkeypatch.setattr(daily.replay, "active_zero_event_dates",
                        Mock(return_value=(date(2026, 10, 1),)))
    plan = SimpleNamespace(source_rows=97, affected_event_keys=[])
    monkeypatch.setattr(daily.replay, "make_plan", Mock(return_value=plan))
    monkeypatch.setattr(daily.runner, "run", Mock(return_value=SimpleNamespace(
        status="COMPLETED", drift=None, update_id="update-1")))
    monkeypatch.setattr(daily.publish, "build_release", Mock())
    monkeypatch.setattr(daily.publish, "publish_release", Mock(return_value={
        "gold.fact_events": 97, "gold.fact_sessions": 1, "silver.ga4_download_clicks": 1,
        "gold.fact_download_clicks": 1,
        "silver.ga4_traffic_attribution": 1,
    }))
    monkeypatch.setattr(daily.bi_release, "publish", Mock(return_value={"event_count": 97}))
    arguments = {"report_date": target, "run_id": "run-1", "profile": "test",
                 "warehouse_id": None, "catalog": "analytics_dev", "source_project": "project",
                 "source_dataset": "analytics_123456789", "pipeline_name": "test",
                 "connection_name": "test_connection"}
    return source, mocks, arguments


def test_assumed_zero_lookback_date_completes_without_retry_and_passes_evidence(stages):
    _, mocks, arguments = stages
    result = daily.run_day(**arguments)
    assert result["status"] == "PUBLISHED"
    assert result["counts"] == {"source": 97, "bronze": 97, "silver": 97, "gold": 97}
    assert result["assumed_zero_dates"] == ["2026-10-01"]
    snapshots = daily.replay.make_plan.call_args.args[-1]
    assert snapshots[2].zero_event_evidence["event_count"] == 0
    assert daily.bi_release.publish.call_args.kwargs["zero_event_dates"] == (date(2026, 10, 1),)
    mocks["apply_plan"].assert_called_once()
    mocks["release_lock"].assert_called_once()


def test_unknown_missing_lookback_date_stops_before_connector_or_publication(stages):
    source, mocks, arguments = stages
    source.snapshot.side_effect = replay.SourceMissing("SOURCE_MISSING: October 1")
    with pytest.raises(RuntimeError, match="SOURCE_MISSING"):
        daily.run_day(**arguments)
    mocks["release_lock"].assert_called_once()
    assert source.snapshot.call_count == 4
    daily.runner.run.assert_not_called()
    daily.publish.publish_release.assert_not_called()
    daily.bi_release.publish.assert_not_called()


def test_zero_report_never_erases_existing_raw_events(stages):
    _, mocks, arguments = stages
    daily.replay.read_effective_rows.return_value = [{"event_date": "20261001"}]
    with pytest.raises(RuntimeError, match="ZERO_EVENT_CONFLICT"):
        daily.run_day(**arguments)
    mocks["apply_plan"].assert_not_called()
    daily.publish.publish_release.assert_not_called()
    daily.bi_release.publish.assert_not_called()
    mocks["release_lock"].assert_called_once()


def test_assumed_zero_target_is_rechecked_and_reconciles_zero_counts(stages):
    source, _, arguments = stages
    arguments["report_date"] = date(2026, 10, 1)
    daily.source_counts.return_value = None
    result = daily.run_day(**arguments)
    assert result["counts"] == {"source": 0, "bronze": 0, "silver": 0, "gold": 0}
    assert source.snapshot.call_args_list[-1].args == (date(2026, 10, 1),)
    assert daily.bi_release.publish.call_args.kwargs["zero_event_dates"] == (date(2026, 10, 1),)


def test_appearing_target_table_cannot_publish_with_outdated_zero_evidence(stages):
    _, _, arguments = stages
    arguments["report_date"] = date(2026, 10, 1)
    daily.source_counts.side_effect = [None, (1, 0, "new-modified")]
    with pytest.raises(RuntimeError, match="SOURCE_CHANGED_DURING_RUN"):
        daily.run_day(**arguments)
    daily.bi_release.publish.assert_not_called()


def test_zero_report_cannot_hide_bronze_rows_under_an_earlier_empty_replay(stages):
    _, mocks, arguments = stages
    daily.layer_count.side_effect = lambda *args, **kwargs: 1
    with pytest.raises(RuntimeError, match="ZERO_EVENT_CONFLICT: Bronze"):
        daily.run_day(**arguments)
    mocks["apply_plan"].assert_not_called()
    daily.bi_release.publish.assert_not_called()


def test_catchup_snapshots_include_dates_older_than_the_normal_lookback(stages):
    source, _, arguments = stages
    arguments["report_date"] = date(2026, 10, 7)
    daily.replay.daily_window.side_effect = None
    daily.replay.daily_window.return_value = (date(2026, 10, 1), date(2026, 10, 7))
    daily.layer_count.side_effect = lambda w, warehouse, table, day, **kwargs: (
        97 if day == date(2026, 10, 7) else 0)
    result = daily.run_day(**arguments)
    assert result["replay_start_date"] == "2026-10-01"
    assert result["replay_end_date"] == "2026-10-07"
    assert result["source_date_rows"]["2026-10-01"] == 0
    snapshots = daily.replay.make_plan.call_args.args[-1]
    assert [snapshot.event_date for snapshot in snapshots] == replay.dates_inclusive(
        date(2026, 10, 1), date(2026, 10, 7))
    assert source.snapshot.call_count == 7
