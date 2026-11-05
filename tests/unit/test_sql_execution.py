import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from databricks.sdk.service.sql import StatementParameterListItem

from ga4_pipeline import sql_execution
from ga4_pipeline.gold import publish
from ga4_pipeline.ingestion import runner


def spark_session(monkeypatch, rows, fields):
    result = Mock()
    result.schema.fields = fields
    result.collect.return_value = rows
    result.select.return_value = result
    spark = Mock()
    spark.sql.return_value = result
    functions = Mock()
    module = SimpleNamespace(
        SparkSession=SimpleNamespace(builder=SimpleNamespace(getOrCreate=lambda: spark)),
        functions=functions,
    )
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace(sql=module))
    monkeypatch.setitem(sys.modules, "pyspark.sql", module)
    return spark, functions


def field(name, kind, detail=None):
    return SimpleNamespace(
        name=name,
        dataType=SimpleNamespace(typeName=lambda: kind, simpleString=lambda: detail or kind),
    )


def test_job_compute_binds_values_without_warehouse_calls(monkeypatch):
    value = "O'Brien :other_parameter"
    spark, _ = spark_session(monkeypatch, [[value, 16]], [field("label", "string"), field("n", "bigint")])
    workspace = Mock()
    statement = "SELECT :label AS label, 16 AS n"

    columns, rows = sql_execution.execute(
        workspace, None, statement, [StatementParameterListItem(name="label", value=value, type="STRING")],
    )

    assert columns == [("label", "string"), ("n", "bigint")]
    assert rows == [[value, 16]]
    spark.sql.assert_called_once_with(statement, args={"label": value})
    assert workspace.mock_calls == []
    spark.conf.set.assert_any_call("spark.sql.session.timeZone", "UTC")
    spark.conf.set.assert_any_call("spark.databricks.execution.timeout", "600")


def test_job_compute_preserves_nested_null_ga4_value_fields(monkeypatch):
    nested = '[{"key":"ga_session_id","value":{"string_value":null,"int_value":123,"float_value":null,"double_value":null}}]'
    _, functions = spark_session(
        monkeypatch, [[nested]], [field("event_params", "array", "array<struct<key:string,value:struct>>")],
    )

    rows = publish.read_bronze_rows(Mock(), None, "analytics_dev.bronze.ga4_events")

    assert rows[0]["event_params"][0]["value"] == {
        "string_value": None, "int_value": 123, "float_value": None, "double_value": None,
    }
    assert functions.to_json.call_args.kwargs == {"options": {"ignoreNullFields": "false"}}


def test_spark_failure_never_falls_back_to_statement_execution(monkeypatch):
    spark, _ = spark_session(monkeypatch, [], [])
    spark.sql.side_effect = RuntimeError("job session unavailable")
    workspace = Mock()

    with pytest.raises(RuntimeError, match="job session unavailable"):
        runner.run_sql(workspace, None, "SELECT 1")

    assert workspace.mock_calls == []


@pytest.mark.parametrize("parameters", [
    [StatementParameterListItem(name="n", value="1"), StatementParameterListItem(name="n", value="2")],
    [StatementParameterListItem(name="n", value="1", type="INT")],
])
def test_invalid_parameters_fail_before_any_query(monkeypatch, parameters):
    spark, _ = spark_session(monkeypatch, [], [])
    with pytest.raises(ValueError):
        sql_execution.execute(Mock(), None, "SELECT :n", parameters)
    spark.sql.assert_not_called()


def test_explicit_warehouse_execution_retains_paged_results():
    workspace = Mock()
    workspace.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="statement-1",
        status=SimpleNamespace(state=sql_execution.StatementState.SUCCEEDED),
        manifest=SimpleNamespace(truncated=False, schema=SimpleNamespace(columns=[
            SimpleNamespace(name="n", type_name=SimpleNamespace(value="LONG")),
        ])),
        result=SimpleNamespace(data_array=[["16"]], next_chunk_index=1),
    )
    workspace.statement_execution.get_statement_result_chunk_n.return_value = SimpleNamespace(
        data_array=[["17"]], next_chunk_index=None,
    )

    assert sql_execution.execute(workspace, "warehouse-1", "SELECT n") == (
        [("n", "LONG")], [["16"], ["17"]],
    )
    workspace.statement_execution.get_statement_result_chunk_n.assert_called_once_with("statement-1", 1)


def test_empty_warehouse_id_does_not_select_a_compute_backend():
    workspace = Mock()
    with pytest.raises(ValueError, match="warehouse ID"):
        sql_execution.execute(workspace, "", "SELECT 1")
    assert workspace.mock_calls == []
