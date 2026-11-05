"""Source snapshot replacement and replay planning."""

from __future__ import annotations

from copy import deepcopy
from datetime import date
from unittest.mock import Mock

import fixture_support as fs
import pytest

from ga4_pipeline.gold.publish import build_release
from ga4_pipeline.ingestion import replay

PROPERTY_ID = "123456789"


def _snapshot(day: date, rows: list[dict]) -> replay.SourceDate:
    return replay.SourceDate(day, rows, "2026-09-26T00:00:00+00:00", replay._content_hash(rows), 1024)


def _rows() -> list[dict]:
    return fs.load_rows("daily_modern.jsonl")


def test_replay_replaces_complete_date_and_preserves_other_dates():
    prior = _rows()
    day = date(2026, 8, 15)
    on_day = [row for row in prior if row["event_date"] == "20260815"]
    off_day = [row for row in prior if row["event_date"] != "20260815"]
    late = deepcopy(on_day[0])
    late["event_timestamp"] += 1_000_000
    corrected = deepcopy(on_day[1])
    corrected["geo"]["city"] = "Corrected City"
    source = [corrected, *on_day[2:], late]

    replacement = replay.replace_window(prior, [_snapshot(day, source)])
    assert len(replacement) == len(off_day) + len(source)
    assert [row for row in replacement if row["event_date"] != "20260815"] == off_day
    assert on_day[1] not in replacement
    assert on_day[0] not in replacement
    assert late in replacement
    assert corrected in replacement

    plan = replay.make_plan("replay-1", PROPERTY_ID, day, day, "late and corrected", prior, [_snapshot(day, source)])
    assert plan.prior_rows == len(on_day)
    assert plan.source_rows == len(source)
    assert plan.affected_event_keys
    assert plan.affected_session_keys
    assert build_release(replacement, PROPERTY_ID).validation
    assert replay.replace_window(replacement, [_snapshot(day, source)]) == replacement


def test_source_deletion_suppresses_stale_bronze_and_repeated_replay_stays_stable():
    prior = _rows()
    day = date(2026, 8, 15)
    on_day = [row for row in prior if row["event_date"] == "20260815"]
    snapshot = _snapshot(day, on_day[1:])
    first = replay.replace_window(prior, [snapshot])
    second = replay.replace_window(first, [snapshot])

    assert first == second
    assert on_day[0] not in first
    plan = replay.make_plan("replay-2", PROPERTY_ID, day, day, "source deletion", prior, [snapshot])
    assert plan.affected_event_keys
    assert plan.source_rows == plan.prior_rows - 1


def test_replay_rejects_missing_scope_bad_dates_and_empty_reason():
    prior = _rows()
    day = date(2026, 8, 15)
    with pytest.raises(ValueError, match="1–31 days"):
        replay.dates_inclusive(day, date(2026, 9, 30))
    with pytest.raises(ValueError, match="do not cover"):
        replay.make_plan("x", PROPERTY_ID, day, day, "test", prior, [])
    with pytest.raises(ValueError, match="reason"):
        replay.make_plan("x", PROPERTY_ID, day, day, "  ", prior, [_snapshot(day, [])])
    with pytest.raises(ValueError, match="outside"):
        replay.make_plan("x", PROPERTY_ID, day, day, "test", prior, [_snapshot(day, [prior[0]])])


def test_normal_window_is_bounded_and_includes_three_previous_days():
    assert replay.normal_window(date(2026, 9, 25)) == (date(2026, 9, 22), date(2026, 9, 25))
    with pytest.raises(ValueError, match="lookback_days"):
        replay.normal_window(date(2026, 9, 25), 31)


@pytest.mark.parametrize("last_completed,expected_start", [
    (None, date(2026, 10, 11)),
    ("2026-10-13", date(2026, 10, 11)),
    ("2026-10-08", date(2026, 10, 9)),
])
def test_daily_window_retains_unprocessed_dates_after_failed_runs(
    monkeypatch, last_completed, expected_start,
):
    sql = Mock(return_value=[(last_completed,)])
    monkeypatch.setattr(replay, "run_sql", sql)
    assert replay.daily_window(Mock(), None, "test", PROPERTY_ID, date(2026, 10, 14)) == (
        expected_start, date(2026, 10, 14))
    statement, parameters = sql.call_args.args[2:]
    assert "status = 'COMPLETED'" in statement
    assert "reason = 'scheduled daily reconciliation'" in statement
    assert parameters[0].value == PROPERTY_ID


def test_daily_window_rejects_catchup_beyond_the_replay_limit(monkeypatch):
    monkeypatch.setattr(replay, "run_sql", Mock(return_value=[("2026-09-01",)]))
    with pytest.raises(ValueError, match="1–31 days"):
        replay.daily_window(Mock(), None, "test", PROPERTY_ID, date(2026, 10, 14))
