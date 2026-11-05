"""Ingestion definition loading and validation."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from databricks.sdk.service.pipelines import (
    IngestionConfig,
    IngestionPipelineDefinition,
    IngestionSourceType,
    PipelineSpec,
    TableSpec,
)


class IngestionSpecError(ValueError):
    """The ingestion spec is missing or has an invalid field."""


@dataclass(frozen=True)
class TableFamily:
    name: str
    destination_table: str


@dataclass(frozen=True)
class IngestionSpec:
    version: int
    pipeline_name: str
    schedule: str | None
    source_type: str
    connection_name: str
    source_catalog: str
    source_schema: str
    table_families: tuple[TableFamily, ...]
    destination_catalog: str
    destination_schema: str

    @property
    def property_id(self) -> str:
        digits = "".join(character for character in self.source_schema if character.isdigit())
        if not digits:
            raise IngestionSpecError(f"cannot derive property id from {self.source_schema!r}")
        return digits


_REQUIRED = {
    "version",
    "pipeline_name",
    "source",
    "destination",
}
_SECRET_KEY_PATTERN = ("token", "secret", "password", "credential_value", "api_key")


def load_spec(path: Path) -> IngestionSpec:
    raw = yaml.safe_load(path.read_text())
    if not isinstance(raw, dict):
        raise IngestionSpecError(f"{path}: spec must be a mapping")
    missing = _REQUIRED - raw.keys()
    if missing:
        raise IngestionSpecError(f"{path}: missing fields {sorted(missing)}")
    if raw["version"] != 1:
        raise IngestionSpecError(f"{path}: unsupported spec version {raw['version']!r}")

    source = raw.get("source") or {}
    if isinstance(source, dict):
        source["catalog"] = os.getenv("GA4_BIGQUERY_PROJECT", source.get("catalog"))
        source["schema"] = os.getenv("GA4_BIGQUERY_DATASET", source.get("schema"))
        source["connection_name"] = os.getenv(
            "DATABRICKS_GA4_CONNECTION", source.get("connection_name")
        )
    destination = raw.get("destination") or {}
    for group, fields in (
        ("source", ("type", "connection_name", "catalog", "schema", "table_families")),
        ("destination", ("catalog", "schema")),
    ):
        section = raw.get(group) or {}
        absent = [field for field in fields if not section.get(field)]
        if absent:
            raise IngestionSpecError(f"{path}: {group}.{absent[0]} is required")

    family_rows = source.get("table_families") or []
    families: list[TableFamily] = []
    for row in family_rows:
        if not isinstance(row, dict) or not row.get("name"):
            raise IngestionSpecError(f"{path}: source.table_families entries need a name")
        families.append(
            TableFamily(name=row["name"], destination_table=row.get("destination_table") or row["name"])
        )
    if not families:
        raise IngestionSpecError(f"{path}: source.table_families must not be empty")

    _assert_no_secret_keys(path, raw)
    return IngestionSpec(
        version=raw["version"],
        pipeline_name=raw["pipeline_name"],
        schedule=raw.get("schedule"),
        source_type=source["type"],
        connection_name=source["connection_name"],
        source_catalog=source["catalog"],
        source_schema=source["schema"],
        table_families=tuple(families),
        destination_catalog=destination["catalog"],
        destination_schema=destination["schema"],
    )


def _assert_no_secret_keys(path: Path, raw: dict) -> None:
    def walk(node: object, trail: str) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                label = str(key).lower()
                if any(pattern in label for pattern in _SECRET_KEY_PATTERN):
                    raise IngestionSpecError(f"{path}: credential-like key {trail}{key} is not allowed")
                walk(value, f"{trail}{key}.")
        elif isinstance(node, list):
            for index, value in enumerate(node):
                walk(value, f"{trail}{index}.")

    walk(raw, "")


def to_pipeline_spec(spec: IngestionSpec) -> PipelineSpec:
    try:
        source_type = IngestionSourceType(spec.source_type)
    except ValueError as exc:
        raise IngestionSpecError(f"unknown source type {spec.source_type!r}") from exc
    objects = [
        IngestionConfig(
            table=TableSpec(
                source_catalog=spec.source_catalog,
                source_schema=spec.source_schema,
                source_table=family.name,
                destination_catalog=spec.destination_catalog,
                destination_schema=spec.destination_schema,
                destination_table=family.destination_table,
            )
        )
        for family in spec.table_families
    ]
    return PipelineSpec(
        name=spec.pipeline_name,
        catalog=spec.destination_catalog,
        schema=spec.destination_schema,
        ingestion_definition=IngestionPipelineDefinition(
            connection_name=spec.connection_name,
            source_type=source_type,
            objects=objects,
        ),
    )
