from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlparse
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Australia/Sydney")
FIXTURE_ROOT = Path(__file__).resolve().parent / "fixtures"
GA4_ROOT = FIXTURE_ROOT / "ga4"
EXPECTED_ROOT = FIXTURE_ROOT / "expected"

KNOWN_ASSET = re.compile(r"^ExampleApp[- ](?:Setup[- ])?\d+\.\d+\.\d+.*\.(?:exe|dmg|zip|AppImage)$")
OWN_HOSTS = ("example.com",)


def load_rows(name):
    path = GA4_ROOT / name
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def load_expected():
    return json.loads((EXPECTED_ROOT / "scenarios.json").read_text(encoding="utf-8"))


def canonical(row):
    return json.dumps(row, sort_keys=True)


def distinct_events(rows):
    seen = set()
    result = []
    for row in rows:
        key = canonical(row)
        if key not in seen:
            seen.add(key)
            result.append(row)
    return result


def param_value(row, key):
    for entry in row.get("event_params") or []:
        if entry.get("key") == key:
            value = entry.get("value") or {}
            for field in ("string_value", "int_value", "float_value", "double_value"):
                if value.get(field) is not None:
                    return value[field]
    return None


def has_param(row, key):
    return any(entry.get("key") == key for entry in row.get("event_params") or [])


def ga_session_id(row):
    value = param_value(row, "ga_session_id")
    return int(value) if value is not None else None


def session_key(row):
    user = row.get("user_pseudo_id")
    session = ga_session_id(row)
    if user is None or session is None:
        return None
    return (user, session)


def eligible_sessions(rows):
    return {session_key(row) for row in rows if row["event_name"] == "session_start" and session_key(row)}


def logical_download_clicks(rows):
    seen = set()
    clicks = []
    for row in rows:
        if row["event_name"] != "file_download":
            continue
        key = (row["event_timestamp"], param_value(row, "link_url"), row.get("user_pseudo_id"), ga_session_id(row))
        if key not in seen:
            seen.add(key)
            clicks.append(row)
    return clicks


def sessions_with_download_click(rows):
    return {
        session_key(click)
        for click in logical_download_clicks(rows)
        if session_key(click) is not None
    }


def download_click_rate(rows):
    sessions = eligible_sessions(rows)
    if not sessions:
        return None
    return len(sessions_with_download_click(rows)) / len(sessions)


def midnight_spanning_sessions(rows):
    dates = {}
    for row in rows:
        key = session_key(row)
        if key is not None:
            dates.setdefault(key, set()).add(row["event_date"])
    return {key for key, values in dates.items() if len(values) > 1}


def same_timestamp_groups(rows):
    groups = {}
    for row in distinct_events(rows):
        groups.setdefault(row["event_timestamp"], []).append(row)
    return {ts: group for ts, group in groups.items() if len(group) > 1}


def duplicate_instrumentation_groups(rows):
    groups = {}
    for row in rows:
        if row["event_name"] != "file_download":
            continue
        key = (row["event_timestamp"], param_value(row, "link_url"), row.get("user_pseudo_id"), ga_session_id(row))
        groups.setdefault(key, []).append(row)
    return {key: group for key, group in groups.items() if len(group) > 1}


def genuine_repeat_clicks(rows):
    groups = {}
    for click in logical_download_clicks(rows):
        key = session_key(click)
        if key is None:
            continue
        groups.setdefault((key, param_value(click, "link_url")), []).append(click)
    return sum(1 for group in groups.values() if len(group) > 1)


def events_with_duplicate_param_keys(rows):
    count = 0
    for row in rows:
        keys = [entry.get("key") for entry in row.get("event_params") or []]
        if len(keys) != len(set(keys)):
            count += 1
    return count


def late_arrival_events(rows, primary_date):
    return [row for row in rows if row["event_date"] < primary_date]


def events_without_session(rows):
    return [row for row in rows if ga_session_id(row) is None]


def missing_identity_events(rows):
    return [row for row in rows if row.get("user_pseudo_id") is None]


def classification(row):
    url = param_value(row, "link_url")
    if url is None:
        return "missing_url"
    host = urlparse(url).hostname or ""
    if not any(host == own or host.endswith("." + own) for own in OWN_HOSTS):
        return "external_host"
    name = param_value(row, "file_name")
    if name is None:
        name = unquote(urlparse(url).path.rsplit("/", 1)[-1])
    if KNOWN_ASSET.match(name):
        return "classified"
    return "unknown_asset"


def classification_counts(rows):
    counts = {}
    for click in logical_download_clicks(rows):
        key = classification(click)
        counts[key] = counts.get(key, 0) + 1
    return counts


def click_extensions(rows):
    counts = {}
    for click in logical_download_clicks(rows):
        ext = param_value(click, "file_extension")
        if ext is None:
            url = param_value(click, "link_url") or ""
            ext = unquote(urlparse(url).path.rsplit(".", 1)[-1]) if "." in url else None
        key = ext or "unknown"
        counts[key] = counts.get(key, 0) + 1
    return counts


def events_by_name(rows):
    counts = {}
    for row in rows:
        counts[row["event_name"]] = counts.get(row["event_name"], 0) + 1
    return counts


def session_utc_minutes(rows, session_id):
    stamps = [row["event_timestamp"] for row in rows if ga_session_id(row) == session_id]
    return (max(stamps) - min(stamps)) / 60_000_000


def session_local_clock_minutes(rows, session_id):
    stamps = [row["event_timestamp"] / 1_000_000 for row in rows if ga_session_id(row) == session_id]
    naive = [datetime.fromtimestamp(stamp, TZ).replace(tzinfo=None) for stamp in stamps]
    return (max(naive) - min(naive)).total_seconds() / 60


def iter_rows():
    for path in sorted(GA4_ROOT.glob("*.jsonl")):
        yield path.name, load_rows(path.name)