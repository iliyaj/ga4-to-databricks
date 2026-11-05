"""Session-grain Gold facts: one row per accepted Silver session.

Rows depend only on Silver sessions and dimension members, so replays give identical rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from ga4_pipeline.gold.dimension_check import dimension_indexes, validate_dimensions
from ga4_pipeline.gold.dimensions import DimensionResult, build_dimensions, event_dimension_keys
from ga4_pipeline.gold.fact_events import _nullable_key

SESSION_FACT_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class SessionFactResult:
    facts: list[dict]
    diagnostics: dict = field(default_factory=dict)


def build_fact_sessions(
    sessions: Iterable[Mapping], dimensions: DimensionResult | None = None
) -> SessionFactResult:
    """Build one additive fact row per accepted canonical Silver session."""
    sessions = list(sessions)
    session_keys: set[str] = set()
    for session in sessions:
        _validate_session(session, session_keys)

    dimensions = (
        dimensions
        if dimensions is not None
        else build_dimensions(
            [
                pseudo
                for session in sessions
                for pseudo in (
                    _session_event(session, "landing_page"),
                    _session_event(session, "exit_page"),
                )
            ]
        )
    )
    property_ids = {session["property_id"] for session in sessions}
    validate_dimensions(dimensions, property_ids)
    dimension_keys = dimension_indexes(dimensions)

    facts = []
    for session in sessions:
        start_keys = event_dimension_keys(_session_event(session, "landing_page"))
        exit_keys = event_dimension_keys(_session_event(session, "exit_page"))
        dimension_references = (
            ("date", (start_keys["date_key"],)),
            ("page", (session["property_id"], start_keys["page_key"])),
            ("page", (session["property_id"], exit_keys["page_key"])),
            ("device", (session["property_id"], start_keys["device_key"])),
            ("geo", (session["property_id"], start_keys["geo_key"])),
        )
        for dimension, reference in dimension_references:
            if reference not in dimension_keys[dimension]:
                raise ValueError(f"session has no matching {dimension} dimension member")

        facts.append(
            {
                "session_key": session["session_key"],
                "session_key_version": session["session_key_version"],
                "session_rule_version": session["session_rule_version"],
                "fact_schema_version": SESSION_FACT_SCHEMA_VERSION,
                "property_id": session["property_id"],
                "stream_id": session.get("stream_id"),
                "session_date": session["session_date"],
                "session_start_timestamp": session["session_start_timestamp"],
                "session_end_timestamp": session["session_end_timestamp"],
                "user_key": _nullable_key(session.get("user_key")),
                "date_key": start_keys["date_key"],
                "landing_page_key": start_keys["page_key"],
                "exit_page_key": exit_keys["page_key"],
                "device_key": start_keys["device_key"],
                "geo_key": start_keys["geo_key"],
                "event_count": session["event_count"],
                "page_view_count": session["page_view_count"],
                "engagement_seconds": session["engagement_seconds"],
                "session_duration_seconds": session["session_duration_seconds"],
                "is_engaged_session": session["is_engaged_session"],
                "session_count": 1,
            }
        )

    facts.sort(key=lambda fact: fact["session_key"])
    dates = [fact["session_date"] for fact in facts]
    diagnostics = {
        "fact_schema_version": SESSION_FACT_SCHEMA_VERSION,
        "silver_sessions_in": len(sessions),
        "fact_rows_out": len(facts),
        "distinct_session_keys": len({fact["session_key"] for fact in facts}),
        "session_count_total": sum(fact["session_count"] for fact in facts),
        "events_covered": sum(fact["event_count"] for fact in facts),
        "page_view_total": sum(fact["page_view_count"] for fact in facts),
        "engaged_sessions": sum(fact["is_engaged_session"] for fact in facts),
        "sessions_with_unknown_date": sum(fact["date_key"] == -1 for fact in facts),
        "sessions_with_unknown_landing_page": sum(fact["landing_page_key"] == "unknown" for fact in facts),
        "sessions_with_unknown_exit_page": sum(fact["exit_page_key"] == "unknown" for fact in facts),
        "sessions_with_unknown_device": sum(fact["device_key"] == "unknown" for fact in facts),
        "sessions_with_unknown_geo": sum(fact["geo_key"] == "unknown" for fact in facts),
        "sessions_without_user_key": sum(fact["user_key"] is None for fact in facts),
        "sessions_with_empty_user_key": sum(session.get("user_key") == "" for session in sessions),
    }
    if dates:
        diagnostics["session_date_span"] = [min(dates).isoformat(), max(dates).isoformat()]
    return SessionFactResult(facts=facts, diagnostics=diagnostics)


def _session_event(session: Mapping, page_field: str) -> dict:
    """Pseudo-event so dimension keys reuse the exact fact/dimension key rules."""
    return {
        "property_id": session["property_id"],
        "event_date": session["session_date"],
        "page_location": session.get(page_field),
        "device_category": session.get("device_category"),
        "device_os": session.get("device_os"),
        "device_browser": session.get("device_browser"),
        "geo_city": session.get("geo_city"),
        "geo_region": session.get("geo_region"),
        "geo_country": session.get("geo_country"),
    }



def _validate_session(session: Mapping, session_keys: set[str]) -> None:
    if not isinstance(session, Mapping):
        raise TypeError("Silver session must be a mapping")

    session_key = session.get("session_key")
    if (
        not isinstance(session_key, str)
        or len(session_key) != 64
        or any(character not in "0123456789abcdef" for character in session_key)
    ):
        raise ValueError("Silver session must have a lowercase SHA-256 session_key")
    if session_key in session_keys:
        raise ValueError("Silver sessions contain a duplicate session_key")
    session_keys.add(session_key)

    for field_name in ("session_key_version", "session_rule_version", "schema_version"):
        if type(session.get(field_name)) is not int or session.get(field_name) < 1:
            raise ValueError(f"Silver session must have a positive {field_name}")

    property_id = session.get("property_id")
    if not isinstance(property_id, str) or not property_id:
        raise ValueError("Silver session must have a property_id")

    if type(session.get("ga_session_id")) is not int:
        raise ValueError("Silver session must have an integer ga_session_id")

    session_date = session.get("session_date")
    if not isinstance(session_date, date) or isinstance(session_date, datetime):
        raise TypeError("Silver session_date must be a date")

    start = session.get("session_start_timestamp")
    end = session.get("session_end_timestamp")
    for field_name, value in (("session_start_timestamp", start), ("session_end_timestamp", end)):
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise TypeError(f"Silver {field_name} must be a UTC datetime")
    if end < start:
        raise ValueError("Silver session end precedes start")

    duration = session.get("session_duration_seconds")
    engagement = session.get("engagement_seconds")
    for field_name, value in (("session_duration_seconds", duration), ("engagement_seconds", engagement)):
        if not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0:
            raise TypeError(f"Silver {field_name} must be a non-negative number")

    for field_name in ("event_count", "page_view_count"):
        value = session.get(field_name)
        if type(value) is not int or value < 0:
            raise TypeError(f"Silver {field_name} must be a non-negative integer")
    if session["page_view_count"] > session["event_count"] or session["event_count"] < 1:
        raise ValueError("Silver session counts are inconsistent")

    if not isinstance(session.get("is_engaged_session"), bool):
        raise TypeError("Silver is_engaged_session must be boolean")

    for field_name in ("user_key", "stream_id", "landing_page", "exit_page"):
        value = session.get(field_name)
        if value is not None and not isinstance(value, str):
            raise TypeError(f"Silver {field_name} must be a string or null")
