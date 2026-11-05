from datetime import UTC, date, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from ga4_pipeline.gold import table_writer


@pytest.mark.parametrize(("value", "kind", "expected"), [
    (None, "bigint", None),
    ("O'Brien \\ :parameter", "string", "O'Brien \\ :parameter"),
    (True, "boolean", True),
    (2**63 - 1, "bigint", 2**63 - 1),
    (-(2**31), "int", -(2**31)),
    (3, "double", 3.0),
    ("2026-10-08", "date", date(2026, 10, 8)),
    ("2026-10-08T12:34:56.123456+11:00", "timestamp",
     datetime(2026, 10, 8, 1, 34, 56, 123456, tzinfo=UTC)),
    (datetime(2026, 10, 8, 1, 2, 3, tzinfo=UTC).replace(tzinfo=None), "timestamp",
     datetime(2026, 10, 8, 1, 2, 3, tzinfo=UTC)),
    (datetime(2026, 10, 8, 0, tzinfo=timezone(timedelta(hours=11))), "date",
     date(2026, 10, 7)),
])
def test_write_values_preserve_types_and_utc(value, kind, expected):
    actual = table_writer._spark_value(value, kind)
    assert actual == expected
    assert type(actual) is type(expected)


@pytest.mark.parametrize(("value", "kind"), [
    (2**63, "bigint"), (2**31, "int"), (True, "int"),
    (1.5, "bigint"), ("123", "bigint"), ("false", "boolean"),
    (True, "double"), (123, "string"), ("2026-02-30", "date"),
    ("broken", "timestamp"),
])
def test_invalid_write_values_fail_without_coercion(value, kind):
    with pytest.raises(ValueError):
        table_writer._spark_value(value, kind)


def test_empty_input_never_opens_spark_or_calls_sql(monkeypatch):
    typed = Mock()
    sql = Mock()
    monkeypatch.setattr(table_writer, "_insert_spark_rows", typed)
    monkeypatch.setattr(table_writer, "execute", sql)
    assert table_writer.insert_rows(Mock(), None, "missing.table", (("id", "bigint"),), []) == 0
    typed.assert_not_called()
    sql.assert_not_called()


def test_warehouse_inserts_keep_parameter_budget_and_value_binding(monkeypatch):
    sql = Mock()
    monkeypatch.setattr(table_writer, "execute", sql)
    monkeypatch.setattr(table_writer, "_PARAM_BUDGET", 2)
    rows = [{"label": "O'Brien \\ :n", "n": 2**63 - 1}, {"label": None, "n": 1}]
    assert table_writer.insert_rows(Mock(), "warehouse", "existing.table",
                                (("label", "string"), ("n", "bigint")), rows) == 2
    assert sql.call_count == 2
    first = sql.call_args_list[0].args
    assert "O'Brien" not in first[2]
    assert [item.value for item in first[3]] == ["O'Brien \\ :n", str(2**63 - 1)]
    assert "NULL" in sql.call_args_list[1].args[2]
