"""Typed parameter rows for ``silver.ga4_event_params``, a lossless copy of ``event_params``.

Values that do not match the declared Bronze type are nulled and counted, never cast.
"""

from __future__ import annotations

from collections.abc import Mapping

VALUE_FIELDS = ("string_value", "int_value", "float_value", "double_value")


def expand_event_params(
    row: Mapping,
    event_key: str,
    event_date: object,
    diagnostics: dict,
) -> list[dict]:
    entries = row.get("event_params")
    if entries is None:
        diagnostics["events_without_params"] += 1
        return []
    rows: list[dict] = []
    for ordinal, entry in enumerate(entries, start=1):
        if not isinstance(entry, Mapping):
            diagnostics["malformed_param_entries"] += 1
            continue
        value = entry.get("value") or {}
        rows.append(
            {
                "event_key": event_key,
                "event_date": event_date,
                "param_ordinal": ordinal,
                "param_name": entry.get("key"),
                "string_value": _string_value(value, diagnostics),
                "int_value": _int_value(value, diagnostics),
                "float_value": _real_value(value, "float_value", diagnostics),
                "double_value": _real_value(value, "double_value", diagnostics),
            }
        )
    return rows


def _string_value(value: Mapping, diagnostics: dict) -> str | None:
    raw = value.get("string_value")
    if raw is None:
        return None
    if isinstance(raw, str):
        return raw
    diagnostics["param_value_type_mismatches"] += 1
    return None


def _int_value(value: Mapping, diagnostics: dict) -> int | None:
    raw = value.get("int_value")
    if raw is None:
        return None
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    diagnostics["param_value_type_mismatches"] += 1
    return None


def _real_value(value: Mapping, field: str, diagnostics: dict) -> float | None:
    raw = value.get(field)
    if raw is None:
        return None
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return float(raw)
    diagnostics["param_value_type_mismatches"] += 1
    return None
