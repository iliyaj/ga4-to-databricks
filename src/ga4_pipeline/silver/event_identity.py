"""Versioned canonical event identity for Silver.

``event_key`` is a SHA-256 digest of a structured JSON payload, stable under replay and row order.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

KEY_VERSION = 1
VALUE_FIELDS = ("string_value", "int_value", "float_value", "double_value")
SEQUENCING_FIELDS = ("batch_event_index", "batch_page_id", "event_bundle_sequence_id")

STATUS_UNIQUE = "unique"
STATUS_DEDUPLICATED = "deduplicated"
STATUS_AMBIGUOUS = "ambiguous"


@dataclass(frozen=True)
class KeyedEvent:
    """One canonical Silver event with its key and collision diagnostics."""

    row: Mapping
    event_key: str
    key_version: int
    event_ordinal: int
    collision_status: str
    duplicate_rows_collapsed: int
    distinct_cores: int
    identity_available: bool


def canonical_event_params(row: Mapping) -> list[tuple[str, tuple]]:
    """Parameter entries sorted by name; repeated names keep occurrence order."""
    entries = []
    for entry in row.get("event_params") or []:
        value = entry.get("value") or {}
        entries.append((entry.get("key"), tuple((field, value.get(field)) for field in VALUE_FIELDS)))
    return sorted(entries, key=lambda entry: (entry[0] is None, entry[0]))


def core_content(row: Mapping) -> str:
    """Identity-relevant content, excluding mutable enrichment fields."""
    payload = [
        row.get("event_timestamp"),
        row.get("user_pseudo_id"),
        row.get("user_id"),
        row.get("event_name"),
        canonical_event_params(row),
    ]
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def full_canonical(row: Mapping) -> str:
    """Deterministic serialization of the whole row, used for collapse tie-breaks."""
    return json.dumps(row, separators=(",", ":"), sort_keys=True, default=str)


def identity_payload(row: Mapping, property_id: str, event_ordinal: int) -> list:
    return [
        KEY_VERSION,
        property_id,
        row.get("stream_id"),
        row.get("user_pseudo_id"),
        row.get("user_id"),
        row.get("event_timestamp"),
        row.get("event_name"),
        event_ordinal,
    ]


def derive_event_keys(rows: Iterable[Mapping], property_id: str) -> list[KeyedEvent]:
    """Group Bronze rows by identity, collapse duplicates, order ambiguous groups.

    Exact duplicates become one ``KeyedEvent``; rows that differ in core content keep ordinals.
    """
    groups: dict[tuple, list[Mapping]] = {}
    for row in rows:
        identity = (
            KEY_VERSION,
            property_id,
            row.get("stream_id"),
            row.get("user_pseudo_id"),
            row.get("user_id"),
            row.get("event_timestamp"),
            row.get("event_name"),
        )
        groups.setdefault(identity, []).append(row)

    events: list[KeyedEvent] = []
    for identity, members in groups.items():
        cores: dict[str, list[Mapping]] = {}
        for member in members:
            cores.setdefault(core_content(member), []).append(member)
        ordered_cores = sorted(cores)
        for ordinal, fingerprint in enumerate(ordered_cores, start=1):
            bucket = cores[fingerprint]
            winner = min(bucket, key=full_canonical)
            status = STATUS_AMBIGUOUS if len(ordered_cores) > 1 else STATUS_UNIQUE
            if len(bucket) > 1 and status == STATUS_UNIQUE:
                status = STATUS_DEDUPLICATED
            events.append(
                KeyedEvent(
                    row=winner,
                    event_key=_hash(identity_payload(winner, identity[1], ordinal)),
                    key_version=KEY_VERSION,
                    event_ordinal=ordinal,
                    collision_status=status,
                    duplicate_rows_collapsed=len(bucket) - 1,
                    distinct_cores=len(ordered_cores),
                    identity_available=winner.get("user_pseudo_id") is not None,
                )
            )
    return events


def _hash(payload: list) -> str:
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()


def collision_diagnostics(events: Iterable[KeyedEvent]) -> dict:
    """Aggregate diagnostics safe to surface: hashes and counts, no raw identifiers."""
    events = list(events)
    status_counts = {status: 0 for status in (STATUS_UNIQUE, STATUS_DEDUPLICATED, STATUS_AMBIGUOUS)}
    for event in events:
        status_counts[event.collision_status] += 1
    ambiguous = {}
    for event in events:
        if event.collision_status == STATUS_AMBIGUOUS:
            group = ambiguous.setdefault(
                (event.row.get("stream_id"), event.row.get("event_timestamp"), event.row.get("event_name")),
                {"event_keys": [], "distinct_cores": event.distinct_cores, "sequencing": set()},
            )
            group["event_keys"].append(event.event_key)
            evidence = tuple(event.row.get(field) for field in SEQUENCING_FIELDS)
            if any(value is not None for value in evidence):
                group["sequencing"].add(evidence)
    return {
        "key_version": KEY_VERSION,
        "rows_in": len(events) + sum(e.duplicate_rows_collapsed for e in events),
        "canonical_events": len(events),
        "collision_status_counts": status_counts,
        "duplicate_rows_collapsed": sum(e.duplicate_rows_collapsed for e in events),
        "ambiguous_groups": sorted(
            (
                {
                    "stream_id": stream,
                    "event_timestamp": timestamp,
                    "event_name": name,
                    "distinct_cores": detail["distinct_cores"],
                    "event_keys": sorted(detail["event_keys"]),
                    "sequencing": sorted(detail["sequencing"]),
                }
                for (stream, timestamp, name), detail in ambiguous.items()
            ),
            key=lambda group: (group["event_timestamp"], group["event_name"]),
        ),
    }