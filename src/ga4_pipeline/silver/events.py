"""Canonical Silver events, one row per ``event_key``, plus their typed parameter rows.

Promoted parameter columns use the first occurrence; a value of the wrong type stays null.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from ga4_pipeline.silver import event_params, url_sanitize
from ga4_pipeline.silver.event_identity import collision_diagnostics, derive_event_keys

SCHEMA_VERSION = 1
PROPERTY_TIMEZONE = ZoneInfo("Australia/Sydney")
PROMOTED_PARAM_VERSION = 1

PROMOTED_INT_PARAMS = frozenset({"ga_session_id", "ga_session_number", "engagement_time_msec"})
PROMOTED_STRING_PARAMS = frozenset(
    {"page_location", "page_title", "page_referrer", "link_url", "file_name", "file_extension"}
)
PROMOTED_PARAMS = PROMOTED_INT_PARAMS | PROMOTED_STRING_PARAMS
SANITIZED_PROMOTED_PARAMS = frozenset({"page_location", "page_referrer", "link_url"})
TRAFFIC_FIELDS = ("traffic_source", "collected_traffic_source", "session_traffic_source_last_click")

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class SilverResult:
    events: list[dict]
    event_params: list[dict]
    diagnostics: dict = field(default_factory=dict)
    traffic: dict[str, dict] = field(default_factory=dict)


def transform_events(rows: Iterable[Mapping], property_id: str) -> SilverResult:
    """Derive canonical events and parameter child rows from Bronze rows."""
    keyed = derive_event_keys(rows, property_id)
    diagnostics: dict = {
        "property_id": property_id,
        "schema_version": SCHEMA_VERSION,
        "promoted_param_version": PROMOTED_PARAM_VERSION,
        "url_sanitizer_version": url_sanitize.SANITIZER_VERSION,
        "promoted_type_mismatches": Counter(),
        "events_without_params": 0,
        "malformed_param_entries": 0,
        "param_value_type_mismatches": 0,
        "missing_event_dates": 0,
        "malformed_event_dates": 0,
        "missing_event_timestamps": 0,
        "malformed_event_timestamps": 0,
        "event_date_mismatches": 0,
        "urls_sanitized": 0,
    }
    events: list[dict] = []
    child_rows: list[dict] = []
    traffic: dict[str, dict] = {}
    for item in keyed:
        event = _silver_event(item, property_id, diagnostics)
        events.append(event)
        traffic[event["event_key"]] = {name: item.row.get(name) for name in TRAFFIC_FIELDS}
        traffic[event["event_key"]]["collected_present"] = "collected_traffic_source" in item.row
        child_rows.extend(
            event_params.expand_event_params(item.row, event["event_key"], event["event_date"], diagnostics)
        )
    diagnostics["rows_in"] = len(events) + sum(item.duplicate_rows_collapsed for item in keyed)
    diagnostics["canonical_events"] = len(events)
    diagnostics["event_param_rows"] = len(child_rows)
    diagnostics["promoted_type_mismatches"] = dict(sorted(diagnostics["promoted_type_mismatches"].items()))
    diagnostics.update(collision_diagnostics(keyed))
    return SilverResult(
        events=events, event_params=child_rows, diagnostics=diagnostics, traffic=traffic
    )


def _silver_event(item, property_id: str, diagnostics: dict) -> dict:
    row = item.row
    promoted = _promoted_values(row, diagnostics)
    micros = _event_timestamp_micros(row, diagnostics)
    local_date = _event_date(row, diagnostics)
    if micros is not None and local_date is not None and _sydney_date(micros) != local_date:
        diagnostics["event_date_mismatches"] += 1
    device = row.get("device") or {}
    web_info = device.get("web_info") or {}
    geo = row.get("geo") or {}
    return {
        "event_key": item.event_key,
        "key_version": item.key_version,
        "schema_version": SCHEMA_VERSION,
        "property_id": property_id,
        "stream_id": row.get("stream_id"),
        "event_date": local_date,
        "event_timestamp": _utc_datetime(micros, diagnostics),
        "event_timestamp_micros": micros,
        "event_name": row.get("event_name"),
        "user_pseudo_id": row.get("user_pseudo_id"),
        "user_id": row.get("user_id"),
        "user_key": None,
        "session_key": None,
        "ga_session_id": promoted.get("ga_session_id"),
        "ga_session_number": promoted.get("ga_session_number"),
        "page_location": promoted.get("page_location"),
        "page_title": promoted.get("page_title"),
        "page_referrer": promoted.get("page_referrer"),
        "link_url": promoted.get("link_url"),
        "file_name": promoted.get("file_name"),
        "file_extension": promoted.get("file_extension"),
        "engagement_time_msec": promoted.get("engagement_time_msec"),
        "device_category": device.get("category"),
        "device_os": device.get("operating_system"),
        "device_browser": device.get("browser") or web_info.get("browser"),
        "geo_city": geo.get("city"),
        "geo_region": geo.get("region"),
        "geo_country": geo.get("country"),
        "platform": row.get("platform"),
        "collision_status": item.collision_status,
        "event_ordinal": item.event_ordinal,
        "duplicate_rows_collapsed": item.duplicate_rows_collapsed,
        "identity_available": item.identity_available,
        "url_sanitizer_version": url_sanitize.SANITIZER_VERSION,
    }


def _promoted_values(row: Mapping, diagnostics: dict) -> dict:
    values: dict = {}
    seen: set = set()
    for entry in row.get("event_params") or []:
        if not isinstance(entry, Mapping):
            continue
        name = entry.get("key")
        if name not in PROMOTED_PARAMS or name in seen:
            continue
        seen.add(name)
        value = entry.get("value") or {}
        field_name = "int_value" if name in PROMOTED_INT_PARAMS else "string_value"
        raw = value.get(field_name)
        if raw is None and any(value.get(other) is not None for other in event_params.VALUE_FIELDS):
            diagnostics["promoted_type_mismatches"][name] += 1
            continue
        if name in SANITIZED_PROMOTED_PARAMS and raw is not None:
            sanitized = url_sanitize.sanitize_url(raw)
            if sanitized != raw:
                diagnostics["urls_sanitized"] += 1
            raw = sanitized
        values[name] = raw
    return values


def _event_date(row: Mapping, diagnostics: dict) -> date | None:
    raw = row.get("event_date")
    if raw is None:
        diagnostics["missing_event_dates"] += 1
        return None
    try:
        return date(int(raw[0:4]), int(raw[4:6]), int(raw[6:8]))
    except (TypeError, ValueError):
        diagnostics["malformed_event_dates"] += 1
        return None


def _event_timestamp_micros(row: Mapping, diagnostics: dict) -> int | None:
    raw = row.get("event_timestamp")
    if raw is None:
        diagnostics["missing_event_timestamps"] += 1
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        diagnostics["malformed_event_timestamps"] += 1
        return None
    return raw


def _utc_datetime(micros: int | None, diagnostics: dict) -> datetime | None:
    if micros is None:
        return None
    try:
        return _EPOCH + timedelta(microseconds=micros)
    except (OverflowError, ValueError):
        diagnostics["malformed_event_timestamps"] += 1
        return None


def _sydney_date(micros: int) -> date:
    return (_EPOCH + timedelta(microseconds=micros)).astimezone(PROPERTY_TIMEZONE).date()
