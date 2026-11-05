"""Write typed rows on Databricks job compute or a SQL warehouse."""

from __future__ import annotations

import json
import time
from datetime import UTC, date, datetime

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem

from ga4_pipeline.sql_execution import execute

_PARAM_BUDGET = 1200


def insert_rows(
    w: WorkspaceClient,
    warehouse_id: str | None,
    qualified_table: str,
    columns: tuple,
    rows: list[dict],
) -> int:
    """Insert typed rows through job compute or a SQL warehouse."""
    if not rows:
        return 0
    if warehouse_id is None:
        return _insert_spark_rows(qualified_table, columns, rows)
    names = ", ".join(name for name, _ in columns)
    chunk_size = max(1, _PARAM_BUDGET // len(columns))
    inserted = 0
    for start in range(0, len(rows), chunk_size):
        chunk = rows[start : start + chunk_size]
        values_sql = ", ".join(
            "("
            + ", ".join(
                _placeholder(row.get(name), type_name, f"{name}_{index}")
                for name, type_name in columns
            )
            + ")"
            for index, row in enumerate(chunk)
        )
        parameters = [
            StatementParameterListItem(
                name=f"{name}_{index}", type="STRING", value=_text(row.get(name))
            )
            for index, row in enumerate(chunk)
            for name, type_name in columns
            if row.get(name) is not None and type_name != "boolean"
        ]
        execute(
            w,
            warehouse_id,
            f"INSERT INTO {qualified_table} ({names}) VALUES {values_sql}",
            parameters,
        )
        inserted += len(chunk)
    return inserted


def _insert_spark_rows(qualified_table: str, columns: tuple, rows: list[dict]) -> int:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import (
        BooleanType,
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    started = time.monotonic()
    status = "failed"
    try:
        types = {"string": StringType, "int": IntegerType, "bigint": LongType,
                 "double": DoubleType, "date": DateType, "timestamp": TimestampType,
                 "boolean": BooleanType}
        schema = StructType([StructField(name, types[kind](), True) for name, kind in columns])
        data = [tuple(_spark_value(row.get(name), kind) for name, kind in columns) for row in rows]
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.databricks.execution.timeout", "600")
        target = spark.table(qualified_table).schema
        actual = [(field.name, field.dataType.simpleString()) for field in target.fields]
        if sorted(actual) != sorted(columns):
            raise ValueError(f"table schema differs from write contract: {qualified_table}")
        for field in target.fields:
            if not field.nullable and any(row.get(field.name) is None for row in rows):
                raise ValueError(f"required column is null: {qualified_table}.{field.name}")
        frame = spark.createDataFrame(data, schema)
        # insertInto resolves by position, so follow the existing table's column order.
        frame.select(*target.fieldNames()).write.insertInto(qualified_table, overwrite=False)
        status = "succeeded"
        return len(rows)
    finally:
        print(json.dumps({"stage": "table_write", "method": "typed_dataframe",
                          "table": qualified_table, "rows": len(rows), "columns": len(columns),
                          "elapsed_seconds": round(time.monotonic() - started, 6),
                          "status": status}, sort_keys=True))


def _spark_value(value, kind: str):
    if value is None:
        return None
    if kind == "string" and isinstance(value, str):
        return value
    if kind == "boolean" and type(value) is bool:
        return value
    if kind in ("int", "bigint") and type(value) is int:
        bits = 32 if kind == "int" else 64
        if -(2 ** (bits - 1)) <= value < 2 ** (bits - 1):
            return value
        raise ValueError(f"value outside {kind} range")
    if kind == "double" and type(value) in (int, float):
        return float(value)
    if kind == "date":
        if isinstance(value, datetime):
            return value.astimezone(UTC).date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            return date.fromisoformat(value)
    if kind == "timestamp":
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        elif isinstance(value, date) and not isinstance(value, datetime):
            value = datetime(value.year, value.month, value.day, tzinfo=UTC)
        if isinstance(value, datetime):
            return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    raise ValueError(f"invalid value type for {kind}: {type(value).__name__}")


def _placeholder(value, type_name: str, name: str) -> str:
    if value is None:
        return "NULL"
    if type_name == "boolean":
        return "TRUE" if value else "FALSE"
    if type_name == "string":
        return f":{name}"
    return f"CAST(:{name} AS {type_name.upper()})"


def _text(value) -> str:
    if isinstance(value, datetime):
        return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        return repr(value)
    return str(value)
