"""Conformed Gold dimensions built from canonical Silver events.

Keys depend only on business keys, so rebuilds overwrite attributes but keep members.
"""

from __future__ import annotations

import calendar
import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from urllib.parse import urlparse

KEY_VERSION = 1
SCHEMA_VERSION = 1
UNKNOWN_KEY = "unknown"
UNKNOWN_DATE_KEY = -1

DEVICE_FIELDS = ("device_category", "device_os", "device_browser")
GEO_FIELDS = ("geo_city", "geo_region", "geo_country")


@dataclass(frozen=True)
class DimensionResult:
    date: list[dict]
    page: list[dict]
    device: list[dict]
    geo: list[dict]
    diagnostics: dict = field(default_factory=dict)


def build_dimensions(events: Iterable[Mapping]) -> DimensionResult:
    """Derive dim_date, dim_page, dim_device and dim_geo members from Silver events."""
    events = list(events)
    diagnostics: dict = {
        "schema_version": SCHEMA_VERSION,
        "key_version": KEY_VERSION,
        "events_in": len(events),
        "page_unknown_events": 0,
        "device_unknown_events": 0,
        "geo_unknown_events": 0,
        "date_unknown_events": 0,
        "page_title_conflicts": 0,
    }
    pages: dict[tuple, dict] = {}
    devices: dict[tuple, dict] = {}
    geos: dict[tuple, dict] = {}
    dates: set[date] = set()
    property_ids: set = set()
    for event in events:
        property_id = event.get("property_id")
        property_ids.add(property_id)
        event_date = event.get("event_date")
        if event_date is None:
            diagnostics["date_unknown_events"] += 1
        else:
            dates.add(event_date)
        _index_page(event, pages, diagnostics)
        _index_tuple(event, DEVICE_FIELDS, devices, "device_unknown_events", diagnostics)
        _index_tuple(event, GEO_FIELDS, geos, "geo_unknown_events", diagnostics)

    if dates:
        diagnostics["date_span"] = [min(dates).isoformat(), max(dates).isoformat()]
    result = DimensionResult(
        date=_resolve_dates(dates),
        page=_resolve_pages(pages, diagnostics),
        device=_resolve_tuples("device", DEVICE_FIELDS, devices),
        geo=_resolve_tuples("geo", GEO_FIELDS, geos),
        diagnostics=diagnostics,
    )
    for property_id in sorted(property_ids, key=lambda value: (value is None, value)):
        result.date.append(_unknown_date_row())
        result.page.append(_unknown_page_row(property_id))
        result.device.append(_unknown_tuple_row("device", property_id))
        result.geo.append(_unknown_tuple_row("geo", property_id))
    for dimension in ("date", "page", "device", "geo"):
        diagnostics[f"{dimension}_members"] = len(getattr(result, dimension))
    return result


def event_dimension_keys(event: Mapping) -> dict:
    """Dimension keys for one Silver event, using the same rules as ``build_dimensions``.

    The keys always exist in the member sets, so fact joins keep fact counts.
    """
    property_id = event.get("property_id")
    event_date = event.get("event_date")
    page = _page_business_key(event.get("page_location"))
    device = tuple(event.get(name) for name in DEVICE_FIELDS)
    geo = tuple(event.get(name) for name in GEO_FIELDS)
    return {
        "date_key": _date_key(event_date) if event_date is not None else UNKNOWN_DATE_KEY,
        "page_key": _member_key("page", property_id, page) if page is not None else UNKNOWN_KEY,
        "device_key": (
            _member_key("device", property_id, device)
            if any(value is not None for value in device)
            else UNKNOWN_KEY
        ),
        "geo_key": (
            _member_key("geo", property_id, geo) if any(value is not None for value in geo) else UNKNOWN_KEY
        ),
    }


def _page_business_key(location: object) -> tuple | None:
    """Normalized (hostname, path, query) or None when the URL cannot key a page."""
    if not isinstance(location, str) or not location:
        return None
    parsed = urlparse(location)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return None
    path = parsed.path.rstrip("/") or "/"
    return (parsed.hostname.removeprefix("www."), path, parsed.query)


def _index_page(event: Mapping, pages: dict, diagnostics: dict) -> None:
    key = _page_business_key(event.get("page_location"))
    if key is None:
        diagnostics["page_unknown_events"] += 1
        return
    member = pages.setdefault(key, {"property_id": event.get("property_id"), "titles": set()})
    title = event.get("page_title")
    if title is not None:
        member["titles"].add(title)


def _index_tuple(event: Mapping, fields: tuple, members: dict, counter: str, diagnostics: dict) -> None:
    values = tuple(event.get(name) for name in fields)
    if all(value is None for value in values):
        diagnostics[counter] += 1
        return
    members.setdefault((event.get("property_id"), values), values)


def _resolve_dates(dates: set) -> list[dict]:
    rows: list[dict] = []
    if dates:
        current = date(min(dates).year, 1, 1)
        end = date(max(dates).year, 12, 31)
        while current <= end:
            rows.append(_date_row(current))
            current += timedelta(days=1)
    return rows


def _date_row(current: date) -> dict:
    iso = current.isocalendar()
    return {
        "date_key": _date_key(current),
        "full_date": current,
        "year": current.year,
        "quarter": (current.month - 1) // 3 + 1,
        "month": current.month,
        "month_name": calendar.month_name[current.month],
        "iso_week": iso.week,
        "day_of_month": current.day,
        "day_of_week": current.isoweekday(),
        "day_name": calendar.day_name[current.weekday()],
        "is_weekend": current.weekday() >= 5,
        "is_unknown": False,
    }


def _resolve_pages(pages: dict, diagnostics: dict) -> list[dict]:
    rows: list[dict] = []
    for (hostname, path, query), member in pages.items():
        titles = member["titles"]
        if len(titles) > 1:
            diagnostics["page_title_conflicts"] += 1
        rows.append(
            {
                "page_key": _member_key("page", member["property_id"], (hostname, path, query)),
                "property_id": member["property_id"],
                "page_hostname": hostname,
                "page_path": path,
                "page_query": query,
                "page_title": min(titles) if titles else None,
                "key_version": KEY_VERSION,
                "is_unknown": False,
            }
        )
    return sorted(rows, key=lambda row: row["page_key"])


def _resolve_tuples(dimension: str, fields: tuple, members: dict) -> list[dict]:
    key_column = f"{dimension}_key"
    rows: list[dict] = []
    for (property_id, values) in members:
        row = {
            key_column: _member_key(dimension, property_id, values),
            "property_id": property_id,
            "key_version": KEY_VERSION,
            "is_unknown": False,
        }
        row.update(dict(zip(fields, values)))
        rows.append(row)
    return sorted(rows, key=lambda row: row[key_column])


def _unknown_date_row() -> dict:
    return {
        "date_key": UNKNOWN_DATE_KEY,
        "full_date": None,
        "year": None,
        "quarter": None,
        "month": None,
        "month_name": None,
        "iso_week": None,
        "day_of_month": None,
        "day_of_week": None,
        "day_name": None,
        "is_weekend": None,
        "is_unknown": True,
    }


def _unknown_page_row(property_id) -> dict:
    return {
        "page_key": UNKNOWN_KEY,
        "property_id": property_id,
        "page_hostname": None,
        "page_path": None,
        "page_query": None,
        "page_title": None,
        "key_version": KEY_VERSION,
        "is_unknown": True,
    }


def _unknown_tuple_row(dimension: str, property_id) -> dict:
    return {
        f"{dimension}_key": UNKNOWN_KEY,
        "property_id": property_id,
        **dict.fromkeys(DEVICE_FIELDS if dimension == "device" else GEO_FIELDS),
        "key_version": KEY_VERSION,
        "is_unknown": True,
    }


def _date_key(value: date) -> int:
    return value.year * 10000 + value.month * 100 + value.day


def _member_key(dimension: str, property_id: object, fields: tuple) -> str:
    payload = [KEY_VERSION, dimension, property_id, *fields]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()
