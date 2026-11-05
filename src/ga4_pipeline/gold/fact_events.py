"""Event-grain Gold facts."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from ga4_pipeline.gold.dimension_check import dimension_indexes, validate_dimensions
from ga4_pipeline.gold.dimensions import DimensionResult, build_dimensions, event_dimension_keys

EVENT_FACT_SCHEMA_VERSION = 1

_HEX_DIGITS = frozenset("0123456789abcdef")


@dataclass(frozen=True)
class EventFactResult:
    facts: list[dict]
    diagnostics: dict = field(default_factory=dict)


def build_fact_events(
    events: Iterable[Mapping], dimensions: DimensionResult | None = None
) -> EventFactResult:
    """Build one additive fact row per accepted canonical Silver event."""
    events = list(events)
    event_keys: set[str] = set()
    for event in events:
        _validate_event(event, event_keys)

    dimensions = dimensions if dimensions is not None else build_dimensions(events)
    validate_dimensions(dimensions, {event["property_id"] for event in events})
    dimension_keys = dimension_indexes(dimensions)
    facts = []
    for event in events:
        keys = event_dimension_keys(event)
        references = {
            "date": (keys["date_key"],),
            "page": (event["property_id"], keys["page_key"]),
            "device": (event["property_id"], keys["device_key"]),
            "geo": (event["property_id"], keys["geo_key"]),
        }
        for dimension, reference in references.items():
            if reference not in dimension_keys[dimension]:
                raise ValueError(f"event has no matching {dimension} dimension member")

        engagement_msec = event.get("engagement_time_msec")
        facts.append(
            {
                "event_key": event["event_key"],
                "event_key_version": event["key_version"],
                "fact_schema_version": EVENT_FACT_SCHEMA_VERSION,
                "property_id": event["property_id"],
                "stream_id": event.get("stream_id"),
                "event_date": event.get("event_date"),
                "event_timestamp": event.get("event_timestamp"),
                "event_name": event["event_name"],
                "user_key": _nullable_key(event.get("user_key")),
                "session_key": _nullable_key(event.get("session_key")),
                "date_key": keys["date_key"],
                "page_key": keys["page_key"],
                "device_key": keys["device_key"],
                "geo_key": keys["geo_key"],
                "engagement_seconds": engagement_msec / 1000 if engagement_msec is not None else None,
                "event_count": 1,
            }
        )

    facts.sort(key=lambda fact: fact["event_key"])
    event_counts = Counter(fact["event_name"] for fact in facts)
    event_dates = [fact["event_date"] for fact in facts if fact["event_date"] is not None]
    diagnostics = {
        "fact_schema_version": EVENT_FACT_SCHEMA_VERSION,
        "silver_events_in": len(events),
        "fact_rows_out": len(facts),
        "distinct_event_keys": len(event_keys),
        "event_count_total": sum(fact["event_count"] for fact in facts),
        "events_with_unknown_date": sum(fact["date_key"] == -1 for fact in facts),
        "events_with_unknown_page": sum(fact["page_key"] == "unknown" for fact in facts),
        "events_with_unknown_device": sum(fact["device_key"] == "unknown" for fact in facts),
        "events_with_unknown_geo": sum(fact["geo_key"] == "unknown" for fact in facts),
        "events_without_engagement_time": sum(
            fact["engagement_seconds"] is None for fact in facts
        ),
        "events_without_user_key": sum(fact["user_key"] is None for fact in facts),
        "events_without_session_key": sum(fact["session_key"] is None for fact in facts),
        "events_with_empty_user_key": sum(event.get("user_key") == "" for event in events),
        "events_with_empty_session_key": sum(event.get("session_key") == "" for event in events),
        "event_counts_by_name": dict(sorted(event_counts.items())),
    }
    if event_dates:
        diagnostics["event_date_span"] = [min(event_dates).isoformat(), max(event_dates).isoformat()]
    return EventFactResult(facts=facts, diagnostics=diagnostics)


def _nullable_key(value: str | None) -> str | None:
    return None if value == "" else value


def _validate_event(event: Mapping, event_keys: set[str]) -> None:
    if not isinstance(event, Mapping):
        raise TypeError("Silver event must be a mapping")

    event_key = event.get("event_key")
    if (
        not isinstance(event_key, str)
        or len(event_key) != 64
        or any(character not in "0123456789abcdef" for character in event_key)
    ):
        raise ValueError("Silver event must have a lowercase SHA-256 event_key")
    if event_key in event_keys:
        raise ValueError("Silver events contain a duplicate event_key")
    event_keys.add(event_key)

    key_version = event.get("key_version")
    if type(key_version) is not int or key_version < 1:
        raise ValueError("Silver event must have a positive key_version")

    property_id = event.get("property_id")
    if not isinstance(property_id, str) or not property_id:
        raise ValueError("Silver event must have a property_id")

    event_name = event.get("event_name")
    if not isinstance(event_name, str) or not event_name:
        raise ValueError("Silver event must have an event_name")

    event_date = event.get("event_date")
    if event_date is not None and (
        not isinstance(event_date, date) or isinstance(event_date, datetime)
    ):
        raise ValueError("Silver event_date must be a date or null")

    timestamp = event.get("event_timestamp")
    if timestamp is not None and (
        not isinstance(timestamp, datetime)
        or timestamp.tzinfo is None
        or timestamp.utcoffset() != timedelta(0)
    ):
        raise ValueError("Silver event_timestamp must be UTC or null")

    for field_name in ("user_key", "session_key"):
        value = event.get(field_name)
        if value is None or value == "":
            continue
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in _HEX_DIGITS for character in value)
        ):
            raise ValueError(f"Silver {field_name} must be null, empty or a lowercase SHA-256 key")

    engagement_msec = event.get("engagement_time_msec")
    if engagement_msec is not None and (
        type(engagement_msec) is not int or engagement_msec < 0
    ):
        raise ValueError("Silver engagement_time_msec must be a non-negative integer or null")
