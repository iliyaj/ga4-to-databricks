"""Execute the same parameterized SQL on job compute or a SQL warehouse."""

from __future__ import annotations

import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    ExecuteStatementRequestOnWaitTimeout,
    Format,
    StatementParameterListItem,
    StatementState,
)


def execute(
    w: WorkspaceClient,
    warehouse_id: str | None,
    statement: str,
    parameters: list[StatementParameterListItem] | None = None,
    timeout_s: int = 600,
) -> tuple[list[tuple[str, str]], list[list[object]]]:
    if warehouse_id is None:
        return _execute_spark(statement, parameters, timeout_s)
    if not warehouse_id.strip():
        raise ValueError("warehouse ID must be supplied or explicitly None for job compute")
    response = w.statement_execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id,
        parameters=parameters,
        wait_timeout="10s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        format=Format.JSON_ARRAY,
    )
    deadline = time.monotonic() + timeout_s
    while response.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            raise RuntimeError("statement timed out")
        time.sleep(3)
        response = w.statement_execution.get_statement(response.statement_id)
    state = response.status.state
    if state != StatementState.SUCCEEDED:
        message = response.status.error.message if response.status.error else state
        raise RuntimeError(f"statement failed: {message}")
    if response.manifest and response.manifest.truncated:
        raise RuntimeError("statement result was truncated")
    columns = (
        [(column.name, column.type_name.value) for column in response.manifest.schema.columns]
        if response.manifest and response.manifest.schema
        else []
    )
    rows = [list(row) for row in (response.result.data_array or [])] if response.result else []
    next_chunk = response.result.next_chunk_index if response.result else None
    while next_chunk is not None:
        chunk = w.statement_execution.get_statement_result_chunk_n(response.statement_id, next_chunk)
        rows.extend(list(row) for row in (chunk.data_array or []))
        next_chunk = chunk.next_chunk_index
    return columns, rows


def _execute_spark(
    statement: str,
    parameters: list[StatementParameterListItem] | None,
    timeout_s: int,
) -> tuple[list[tuple[str, str]], list[list[object]]]:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    bound = {}
    for parameter in parameters or []:
        if not parameter.name or parameter.name in bound:
            raise ValueError("SQL parameters must have unique names")
        if parameter.type not in (None, "STRING"):
            raise ValueError(f"unsupported job SQL parameter type: {parameter.type}")
        bound[parameter.name] = parameter.value
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.databricks.execution.timeout", str(timeout_s))
    result = spark.sql(statement, args=bound)
    fields = result.schema.fields
    columns = [(field.name, field.dataType.simpleString()) for field in fields]
    if any(field.dataType.typeName() in ("array", "struct", "map") for field in fields):
        projections = []
        for field in fields:
            column = F.col("`" + field.name.replace("`", "``") + "`")
            if field.dataType.typeName() in ("array", "struct", "map"):
                # Preserve nullable GA4 value fields for the existing Bronze decoder.
                column = F.to_json(column, options={"ignoreNullFields": "false"})
            projections.append(column.alias(field.name))
        result = result.select(*projections)
    return columns, [list(row) for row in result.collect()]
