"""Shared dimension-member validation for Gold fact builds.

Duplicate keys or a missing unknown member would multiply or orphan facts, so builds fail fast.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime

from ga4_pipeline.gold.dimensions import DimensionResult

DIMENSION_FIELDS = {
    "date": ("date_key", ("full_date",)),
    "page": ("page_key", ("page_hostname", "page_path", "page_query")),
    "device": ("device_key", ("device_category", "device_os", "device_browser")),
    "geo": ("geo_key", ("geo_city", "geo_region", "geo_country")),
}


def validate_dimensions(
    dimensions: DimensionResult, property_ids: set[str]
) -> dict[str, set]:
    """Validate member uniqueness and unknown-member presence; index scoped keys."""
    if not isinstance(dimensions, DimensionResult):
        raise TypeError("dimensions must be a DimensionResult")

    indexes = {}
    for dimension, (key_column, attributes) in DIMENSION_FIELDS.items():
        members = getattr(dimensions, dimension)
        scoped_keys = set()
        natural_keys = set()
        for member in members:
            if not isinstance(member, Mapping):
                raise TypeError(f"{dimension} dimension members must be mappings")
            is_unknown = member.get("is_unknown")
            if not isinstance(is_unknown, bool):
                raise TypeError(f"{dimension} dimension member must declare is_unknown")

            key = member.get(key_column)
            if key is None:
                raise ValueError(f"{dimension} dimension member has no key")
            if dimension == "date" and type(key) is not int:
                raise TypeError("date dimension keys must be integers")
            if dimension != "date" and not isinstance(key, str):
                raise TypeError(f"{dimension} dimension keys must be strings")
            if dimension == "date":
                scoped_key = key
                natural_key = (is_unknown, *(member.get(name) for name in attributes))
                unknown_key = -1
            else:
                property_id = member.get("property_id")
                if not isinstance(property_id, str) or not property_id:
                    raise ValueError(f"{dimension} dimension member must have a property_id")
                scoped_key = (property_id, key)
                natural_key = (
                    property_id,
                    is_unknown,
                    *(member.get(name) for name in attributes),
                )
                unknown_key = "unknown"

            for name in attributes:
                value = member.get(name)
                if name == "full_date":
                    if value is not None and (
                        not isinstance(value, date) or isinstance(value, datetime)
                    ):
                        raise TypeError("date dimension full_date must be a date or null")
                elif value is not None and not isinstance(value, str):
                    raise TypeError(f"{dimension} dimension attributes must be strings or null")
            if scoped_key in scoped_keys:
                raise ValueError(f"duplicate {dimension} dimension key")
            if natural_key in natural_keys:
                raise ValueError(f"duplicate {dimension} dimension natural key")
            scoped_keys.add(scoped_key)
            natural_keys.add(natural_key)

            if is_unknown:
                if key != unknown_key or any(member.get(name) is not None for name in attributes):
                    raise ValueError(f"{dimension} unknown member is malformed")
            elif key == unknown_key or not any(member.get(name) is not None for name in attributes):
                raise ValueError(f"{dimension} real member is malformed")

            if dimension == "date" and not is_unknown:
                full_date = member.get("full_date")
                if full_date is None:
                    raise ValueError("date dimension real member must have full_date")
                expected_key = full_date.year * 10000 + full_date.month * 100 + full_date.day
                if key != expected_key:
                    raise ValueError("date dimension key does not match full_date")
        indexes[dimension] = scoped_keys

        if property_ids:
            if dimension == "date":
                has_unknown = any(member["is_unknown"] for member in members)
                if not has_unknown:
                    raise ValueError("date unknown member is missing")
            else:
                unknown_properties = {
                    member["property_id"] for member in members if member["is_unknown"]
                }
                if not property_ids.issubset(unknown_properties):
                    raise ValueError(f"{dimension} unknown member is missing")
    return indexes


def dimension_indexes(dimensions: DimensionResult) -> dict[str, set]:
    """Scoped key membership for fact join checks: ``date`` keyed by key, others by ``(property_id, key)``."""
    indexes: dict[str, set] = {}
    for dimension, (key_column, _) in DIMENSION_FIELDS.items():
        if dimension == "date":
            indexes[dimension] = {(member["date_key"],) for member in dimensions.date}
        else:
            indexes[dimension] = {
                (member["property_id"], member[key_column])
                for member in getattr(dimensions, dimension)
            }
    return indexes
