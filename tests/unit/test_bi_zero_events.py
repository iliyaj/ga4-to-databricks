from datetime import date
from unittest.mock import Mock

import pytest

from ga4_pipeline.gold import bi_release, bi_tables


@pytest.fixture
def database(monkeypatch):
    state = {"events": [["2026-09-30", "page_view", 3]],
             "sessions": [["2026-09-30", 1, 1, 1]],
             "acquisition": [["2026-09-30", "google", "organic", "(organic)", "Organic Search",
                              "example.com", "/", 1, 1, 1, 1, 0]],
             "clicks": [["2026-09-30", "installer", "example.com", "/", "/downloads/",
                         "ExampleApp_0.2.18_x64_en-US.msi",
                         "Windows MSI", "x64", "0.2.18", 1]],
             "click_totals": [["2026-09-30", "installer", 1]],
             "staged": [[1, 3, 2, 1, 1, 1, 1, 1]]}

    def sql(w, warehouse_id, statement, parameters=None):
        if "FROM `test`.`silver`.`ga4_traffic_attribution`" in statement:
            return state["acquisition"]
        if "SUM(c.download_click_count)" in statement:
            return state["clicks"]
        if "FROM `test`.`gold`.`fact_download_clicks`\n" in statement:
            return state["click_totals"]
        if "FROM `test`.`gold`.`fact_events`" in statement:
            return state["events"]
        if "FROM `test`.`gold`.`fact_sessions`" in statement:
            return state["sessions"]
        if "COALESCE(SUM(event_count)" in statement:
            return state["staged"]
        return []

    monkeypatch.setattr(bi_release, "initialize", Mock())
    monkeypatch.setattr(bi_release, "current_release", Mock(side_effect=[None, "release-1"]))
    monkeypatch.setattr(bi_release, "run_sql", Mock(side_effect=sql))
    monkeypatch.setattr(bi_release, "insert_rows", Mock())
    return state


def test_zero_event_end_date_publishes_zero_sessions_without_invented_events(database):
    result = bi_release.publish(Mock(), None, "test", "123", "release-1",
                                date(2026, 9, 30), date(2026, 10, 1),
                                zero_event_dates=(date(2026, 10, 1),))
    assert result == {"event_rows": 1, "session_rows": 2, "event_count": 3, "session_count": 1,
                      "acquisition_rows": 1, "click_rows": 1}
    events = bi_release.insert_rows.call_args_list[0].args[-1]
    sessions = bi_release.insert_rows.call_args_list[1].args[-1]
    assert all(str(row["report_date"]) != "2026-10-01" for row in events)
    assert sessions[-1] == {"release_id": "release-1", "property_id": "123",
                            "report_date": "2026-10-01", "sessions": 0,
                            "engaged_sessions": 0, "page_views": 0}


def test_missing_end_date_without_zero_evidence_preserves_previous_pointer(database):
    with pytest.raises(RuntimeError, match="requested date has no event facts"):
        bi_release.publish(Mock(), None, "test", "123", "release-1",
                           date(2026, 9, 30), date(2026, 10, 1))
    bi_release.insert_rows.assert_not_called()
    assert bi_release.current_release.call_count == 1


def test_zero_evidence_conflicting_with_gold_preserves_previous_pointer(database):
    with pytest.raises(RuntimeError, match="has Gold facts"):
        bi_release.publish(Mock(), None, "test", "123", "release-1",
                           date(2026, 9, 30), date(2026, 10, 1),
                           zero_event_dates=(date(2026, 9, 30),))
    bi_release.insert_rows.assert_not_called()
    assert bi_release.current_release.call_count == 1


def test_entire_assumed_zero_scope_can_publish(database):
    database.update(events=[], sessions=[], acquisition=[], clicks=[], click_totals=[],
                    staged=[[0, 0, 1, 0, 0, 0, 0, 0]])
    result = bi_release.publish(Mock(), None, "test", "123", "release-1",
                                date(2026, 10, 1), date(2026, 10, 1),
                                zero_event_dates=(date(2026, 10, 1),))
    assert result["event_count"] == 0
    assert result["session_rows"] == 1


def test_acquisition_rows_are_staged_with_the_release(database):
    database["staged"] = [[1, 3, 1, 1, 1, 1, 1, 1]]
    bi_release.publish(Mock(), None, "test", "123", "release-1",
                       date(2026, 9, 30), date(2026, 9, 30))
    table, columns, rows = bi_release.insert_rows.call_args_list[2].args[2:]
    assert table == "`test`.`bi`.`daily_session_acquisition`"
    assert columns == bi_tables.ACQUISITION_COLUMNS
    assert rows == [{"release_id": "release-1", "property_id": "123", "report_date": "2026-09-30",
                     "session_source": "google", "session_medium": "organic",
                     "session_campaign": "(organic)",
                     "session_default_channel_group": "Organic Search",
                     "landing_page_host": "example.com", "landing_page_path": "/",
                     "sessions": 1, "engaged_sessions": 1,
                     "page_views": 1, "installer_click_sessions": 1, "cta_click_sessions": 0}]


@pytest.mark.parametrize("acquisition", [
    [],
    [["2026-09-30", "google", "organic", None, None, "example.com", "/", 2, 1, 1, 0, 0]],
    [["2026-09-29", "google", "organic", None, None, "example.com", "/", 1, 1, 1, 0, 0]],
])
def test_acquisition_that_differs_from_gold_sessions_preserves_previous_pointer(
    database, acquisition,
):
    database["acquisition"] = acquisition
    with pytest.raises(RuntimeError, match="does not reconcile"):
        bi_release.publish(Mock(), None, "test", "123", "release-1",
                           date(2026, 9, 30), date(2026, 9, 30))
    bi_release.insert_rows.assert_not_called()


def test_staged_acquisition_count_mismatch_preserves_previous_pointer(database):
    database["staged"] = [[1, 3, 1, 1, 1, 0, 1, 1]]
    with pytest.raises(RuntimeError, match="do not match Gold"):
        bi_release.publish(Mock(), None, "test", "123", "release-1",
                           date(2026, 9, 30), date(2026, 9, 30))
    assert bi_release.current_release.call_count == 1


def test_click_rows_are_staged_with_the_release(database):
    database["staged"] = [[1, 3, 1, 1, 1, 1, 1, 1]]
    result = bi_release.publish(Mock(), None, "test", "123", "release-1",
                                date(2026, 9, 30), date(2026, 9, 30))
    table, columns, rows = bi_release.insert_rows.call_args_list[3].args[2:]
    assert table == "`test`.`bi`.`daily_download_clicks`"
    assert columns == bi_tables.CLICK_COLUMNS
    assert rows[0]["landing_page_host"] == "example.com"
    assert rows[0]["platform"] == "Windows MSI"
    assert rows[0]["clicks"] == 1
    assert result["click_rows"] == 1


@pytest.mark.parametrize("totals", [
    [],
    [["2026-09-30", "installer", 2]],
    [["2026-09-30", "cta", 1]],
])
def test_clicks_that_differ_from_gold_click_facts_preserve_previous_pointer(database, totals):
    database["click_totals"] = totals
    with pytest.raises(RuntimeError, match="download clicks do not reconcile"):
        bi_release.publish(Mock(), None, "test", "123", "release-1",
                           date(2026, 9, 30), date(2026, 9, 30))
    bi_release.insert_rows.assert_not_called()


def test_staged_click_count_mismatch_preserves_previous_pointer(database):
    database["staged"] = [[1, 3, 1, 1, 1, 1, 1, 0]]
    with pytest.raises(RuntimeError, match="do not match Gold"):
        bi_release.publish(Mock(), None, "test", "123", "release-1",
                           date(2026, 9, 30), date(2026, 9, 30))
    assert bi_release.current_release.call_count == 1


def test_initialize_creates_tables_before_pointer_views(monkeypatch):
    monkeypatch.setattr(bi_release, "run_sql", Mock())
    bi_release.initialize(Mock(), None, "test")
    statements = [call.args[2] for call in bi_release.run_sql.call_args_list]
    tables = [s for s in statements if s.startswith("CREATE TABLE")]
    views = [s for s in statements if s.startswith("CREATE OR REPLACE VIEW")]
    assert len(tables) == 6 and len(views) == 4
    assert statements == tables + views
    acquisition = next(s for s in tables if "daily_session_acquisition" in s)
    assert "landing_page_host STRING" in acquisition
    clicks_view = next(s for s in views if "v_daily_download_clicks" in s)
    selected = clicks_view.split("SELECT", 1)[1].split("FROM", 1)[0]
    assert selected.split(", ")[0].strip() == "t.report_date"
    assert "release_id" not in selected and "t.clicks" in selected
