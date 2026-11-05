"""Silver session entity, version 1: one row per user and ``ga_session_id``.

A session is engaged when any eligible event has a ``session_engaged`` parameter of ``1``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

from ga4_pipeline.silver.events import PROPERTY_TIMEZONE

SESSION_KEY_VERSION = 1
SESSION_RULE_VERSION = 1
SCHEMA_VERSION = 1
ENGAGED_STRING = "1"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_ORDER_FIELDS = ("event_timestamp_micros", "event_ordinal", "event_key")


@dataclass(frozen=True)
class SessionResult:
    sessions: list[dict]
    event_session_keys: dict[str, str]
    diagnostics: dict = field(default_factory=dict)


def build_sessions(events: Iterable[Mapping], event_params: Iterable[Mapping]) -> SessionResult:
    """Derive ``silver.ga4_sessions`` rows and per-event session keys."""
    events = list(events)
    engaged_evidence = _engaged_evidence(event_params)
    diagnostics: dict = {
        "session_key_version": SESSION_KEY_VERSION,
        "session_rule_version": SESSION_RULE_VERSION,
        "schema_version": SCHEMA_VERSION,
        "events_in": len(events),
        "session_eligible_events": 0,
        "excluded_missing_user_identity": 0,
        "excluded_empty_user_identity": 0,
        "excluded_missing_ga_session_id": 0,
        "excluded_missing_timestamp": 0,
        "engagement_evidence_events": 0,
        "engagement_evidence_shapes": {},
        "sessions_built": 0,
        "sessions_with_engagement_evidence": 0,
        "events_with_session_key": 0,
    }
    members: dict[tuple, list[Mapping]] = {}
    for event in events:
        _validate_event(event)
        reason = _exclusion_reason(event)
        if reason is not None:
            diagnostics[reason] += 1
            continue
        diagnostics["session_eligible_events"] += 1
        evidence = engaged_evidence.get(event["event_key"])
        if evidence is not None:
            diagnostics["engagement_evidence_events"] += 1
            diagnostics["engagement_evidence_shapes"][evidence[1]] = (
                diagnostics["engagement_evidence_shapes"].get(evidence[1], 0) + 1
            )
        members.setdefault(_namespace(event), []).append(event)
    diagnostics["engagement_evidence_shapes"] = dict(sorted(diagnostics["engagement_evidence_shapes"].items()))

    sessions: list[dict] = []
    event_session_keys: dict[str, str] = {}
    for namespace in sorted(members, key=_namespace_sort):
        session = _session_row(namespace, members[namespace], engaged_evidence)
        sessions.append(session)
        for event in members[namespace]:
            assigned = event_session_keys.get(event["event_key"])
            if assigned is not None:
                raise ValueError(
                    f"event {event['event_key']} assigned to more than one session"
                )
            event_session_keys[event["event_key"]] = session["session_key"]

    diagnostics["sessions_built"] = len(sessions)
    diagnostics["sessions_with_engagement_evidence"] = sum(
        1 for session in sessions if session["is_engaged_session"]
    )
    diagnostics["sessions_without_engagement_evidence"] = (
        diagnostics["sessions_built"] - diagnostics["sessions_with_engagement_evidence"]
    )
    diagnostics["events_with_session_key"] = len(event_session_keys)
    diagnostics["session_event_counts_reconcile"] = (
        sum(session["event_count"] for session in sessions)
        == diagnostics["session_eligible_events"]
    )
    _validate(sessions)
    return SessionResult(
        sessions=sessions, event_session_keys=event_session_keys, diagnostics=diagnostics
    )


def _validate_event(event: Mapping) -> None:
    if not isinstance(event, Mapping):
        raise TypeError("Silver event must be a mapping")
    event_key = event.get("event_key")
    if not isinstance(event_key, str) or not event_key:
        raise ValueError("Silver event must have an event_key")
    user = event.get("user_pseudo_id")
    if user is not None and not isinstance(user, str):
        raise ValueError("Silver user_pseudo_id must be a string or null")
    ga_session_id = event.get("ga_session_id")
    if ga_session_id is not None and type(ga_session_id) is not int:
        raise ValueError("Silver ga_session_id must be an integer or null")
    ordinal = event.get("event_ordinal")
    if type(ordinal) is not int or ordinal < 1:
        raise ValueError("Silver event_ordinal must be a positive integer")
    micros = event.get("event_timestamp_micros")
    if micros is not None and type(micros) is not int:
        raise ValueError("Silver event_timestamp_micros must be an integer or null")
    engagement = event.get("engagement_time_msec")
    if engagement is not None and (type(engagement) is not int or engagement < 0):
        raise ValueError("Silver engagement_time_msec must be a non-negative integer or null")
    event_name = event.get("event_name")
    if not isinstance(event_name, str) or not event_name:
        raise ValueError("Silver event must have an event_name")


def _exclusion_reason(event: Mapping) -> str | None:
    user = event.get("user_pseudo_id")
    if user is None:
        return "excluded_missing_user_identity"
    if user == "":
        return "excluded_empty_user_identity"
    if event.get("ga_session_id") is None:
        return "excluded_missing_ga_session_id"
    if event.get("event_timestamp_micros") is None:
        return "excluded_missing_timestamp"
    return None


def _namespace(event: Mapping) -> tuple:
    return (
        event.get("property_id"),
        event.get("stream_id"),
        event.get("user_pseudo_id"),
        event.get("ga_session_id"),
    )


def _namespace_sort(namespace: tuple) -> tuple:
    return tuple((value is None, str(value)) for value in namespace)


def _session_row(namespace: tuple, rows: list[Mapping], engaged_evidence: dict) -> dict:
    property_id, stream_id, _user_pseudo_id, ga_session_id = namespace
    ordered = sorted(rows, key=lambda event: tuple(event[name] for name in _ORDER_FIELDS))
    start = ordered[0]
    end = ordered[-1]
    engagement_usec = 0
    for event in ordered:
        if event.get("engagement_time_msec") is not None:
            engagement_usec += event["engagement_time_msec"] * 1000
    device = _first_tuple(ordered, ("device_category", "device_os", "device_browser"))
    geo = _first_tuple(ordered, ("geo_city", "geo_region", "geo_country"))
    return {
        "session_key": _session_key(namespace),
        "session_key_version": SESSION_KEY_VERSION,
        "session_rule_version": SESSION_RULE_VERSION,
        "schema_version": SCHEMA_VERSION,
        "property_id": property_id,
        "stream_id": stream_id,
        "user_key": _first_user_key(ordered),
        "ga_session_id": ga_session_id,
        "session_date": _sydney_date(start["event_timestamp_micros"]),
        "session_start_timestamp": _utc_datetime(start["event_timestamp_micros"]),
        "session_end_timestamp": _utc_datetime(end["event_timestamp_micros"]),
        "session_duration_seconds": (end["event_timestamp_micros"] - start["event_timestamp_micros"])
        / 1_000_000,
        "engagement_seconds": engagement_usec / 1_000_000,
        "landing_page": _page(ordered, last=False),
        "exit_page": _page(ordered, last=True),
        "device_category": device[0],
        "device_os": device[1],
        "device_browser": device[2],
        "geo_city": geo[0],
        "geo_region": geo[1],
        "geo_country": geo[2],
        "event_count": len(ordered),
        "page_view_count": sum(1 for event in ordered if event["event_name"] == "page_view"),
        "is_engaged_session": any(
            engaged_evidence.get(event["event_key"], (False, ""))[0] for event in ordered
        ),
    }


def _page(ordered: list[Mapping], last: bool) -> str | None:
    candidates = reversed(ordered) if last else ordered
    for event in candidates:
        page = event.get("page_location")
        if isinstance(page, str) and page:
            return page
    return None


def _first_tuple(ordered: list[Mapping], fields: tuple) -> tuple:
    """Whole-tuple selection: never mix attribute values from different events."""
    for event in ordered:
        values = tuple(event.get(name) for name in fields)
        if any(value is not None for value in values):
            return values
    return tuple(None for _ in fields)


def _first_user_key(ordered: list[Mapping]) -> str | None:
    for event in ordered:
        user_key = event.get("user_key")
        if isinstance(user_key, str) and user_key:
            return user_key
    return None


def _engaged_evidence(event_params: Iterable[Mapping]) -> dict[str, tuple[bool, str]]:
    """Per-event engaged evidence: ``(is_engaged, shape)`` from any occurrence.

    String and int values carry the same flag; the shape records how the export sent it.
    """
    values: dict[str, set] = {}
    shapes: dict[str, set] = {}
    for row in event_params:
        if not isinstance(row, Mapping):
            raise TypeError("Silver event_params rows must be mappings")
        if row.get("param_name") != "session_engaged":
            continue
        event_key = row.get("event_key")
        if not isinstance(event_key, str) or not event_key:
            raise ValueError("parameter child row must reference an event_key")
        string_value = row.get("string_value")
        int_value = row.get("int_value")
        if string_value is None and int_value is None:
            continue
        if string_value is not None and not isinstance(string_value, str):
            raise ValueError("session_engaged string_value must be a string or null")
        if int_value is not None and type(int_value) is not int:
            raise ValueError("session_engaged int_value must be an integer or null")
        values.setdefault(event_key, set()).add(
            string_value if string_value is not None else str(int_value)
        )
        shapes.setdefault(event_key, set()).add("string" if string_value is not None else "int")
    return {
        event_key: (ENGAGED_STRING in values[event_key], "+".join(sorted(shapes[event_key])))
        for event_key in values
    }


def _session_key(namespace: tuple) -> str:
    property_id, stream_id, user_pseudo_id, ga_session_id = namespace
    payload = [
        SESSION_KEY_VERSION,
        "session",
        property_id,
        stream_id,
        user_pseudo_id,
        ga_session_id,
    ]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()


def _sydney_date(micros: int) -> date:
    return (_EPOCH + timedelta(microseconds=micros)).astimezone(PROPERTY_TIMEZONE).date()


def _utc_datetime(micros: int) -> datetime:
    return _EPOCH + timedelta(microseconds=micros)


def _validate(sessions: list[dict]) -> None:
    keys: set[str] = set()
    for session in sessions:
        key = session["session_key"]
        if not isinstance(key, str) or len(key) != 64 or key != key.lower():
            raise ValueError("session_key must be a lowercase 64-character digest")
        if key in keys:
            raise ValueError("duplicate session_key")
        keys.add(key)
        if type(session["ga_session_id"]) is not int:
            raise ValueError("session must have an integer ga_session_id")
        if not isinstance(session["property_id"], str) or not session["property_id"]:
            raise ValueError("session must have a property_id")
        session_date = session["session_date"]
        if not isinstance(session_date, date) or isinstance(session_date, datetime):
            raise TypeError("session_date must be a date")
        for field_name in ("session_start_timestamp", "session_end_timestamp"):
            stamp = session[field_name]
            if not isinstance(stamp, datetime) or stamp.tzinfo is None:
                raise TypeError(f"session {field_name} must be a UTC datetime")
        if session["session_end_timestamp"] < session["session_start_timestamp"]:
            raise ValueError("session end precedes start")
        if session["session_duration_seconds"] < 0:
            raise ValueError("session duration must be non-negative")
        if session["engagement_seconds"] < 0:
            raise ValueError("session engagement must be non-negative")
        if session["event_count"] < 1:
            raise ValueError("session event_count must be positive")
        if session["page_view_count"] < 0 or session["page_view_count"] > session["event_count"]:
            raise ValueError("session page_view_count must be between 0 and event_count")
        if not isinstance(session["is_engaged_session"], bool):
            raise TypeError("is_engaged_session must be boolean")
        for field_name in ("landing_page", "exit_page", "user_key", "stream_id"):
            value = session[field_name]
            if value is not None and not isinstance(value, str):
                raise TypeError(f"session {field_name} must be a string or null")
