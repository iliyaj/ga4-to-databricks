import pytest

from superset.build_ga4_dashboards import (
    DASHBOARDS,
    chart_params,
    query_context,
    replace_note,
    where,
)

TEMPORAL = {"clause": "WHERE", "subject": "report_date", "operator": "TEMPORAL_RANGE",
            "comparator": "No filter", "expressionType": "SIMPLE"}


def test_chart_params_keep_manual_formatting_and_swap_data():
    old = {"datasource": "6__table", "groupby": ["asset_file"], "show_cell_bars": True,
           "adhoc_filters": [TEMPORAL, {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "old"}]}
    params = chart_params(old, 42, {"adhoc_filters": [where("click_type = 'installer'")]})
    assert params["datasource"] == "42__table"
    assert params["groupby"] == ["asset_file"]
    assert params["show_cell_bars"] is True
    assert params["adhoc_filters"] == [TEMPORAL, where("click_type = 'installer'")]


def test_query_context_turns_sql_filters_into_where_and_having():
    params = chart_params({"x_axis": "source_medium"}, 7, {
        "metrics": [{"label": "Rate"}],
        "adhoc_filters": [where("medium = 'referral'"), where("SUM(sessions) >= 10", "HAVING")],
    })
    query = query_context(7, params)["queries"][0]
    assert query["columns"] == ["source_medium"]
    assert query["extras"] == {"where": "(medium = 'referral')", "having": "(SUM(sessions) >= 10)"}


def test_sankey_query_uses_source_and_target():
    params = chart_params({"source": "source", "target": "target"}, 7, {"metric": {"label": "Clicks"}})
    assert query_context(7, params)["queries"][0]["columns"] == ["source", "target"]


def test_note_is_replaced_and_missing_note_only_changes_title():
    position = {"HEADER_ID": {"meta": {"text": "old"}}, "MD": {"type": "MARKDOWN", "meta": {"code": "old"}}}
    assert replace_note(position, "New", "note")["MD"]["meta"]["code"] == "note"
    assert replace_note({"HEADER_ID": {}}, "New", "note")["HEADER_ID"]["meta"]["text"] == "New"
    with pytest.raises(RuntimeError, match="at most one note"):
        replace_note({"A": {"type": "MARKDOWN"}, "B": {"type": "MARKDOWN"}}, "New", "note")


def test_every_rebuilt_chart_has_a_description_and_start_date_in_title():
    for spec in DASHBOARDS.values():
        assert spec["title"].endswith("from 1 Oct 2026")
        assert len(spec["charts"]) in (4, 6)
        assert all(description for _, _, description in spec["charts"].values())
