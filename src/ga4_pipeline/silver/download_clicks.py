"""Versioned website download-intent classification over canonical Silver events."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit, urlunsplit

import yaml

from ga4_pipeline.config_files import DOWNLOAD_EVENTS_PATH as RULE_PATH


@dataclass(frozen=True)
class DownloadClickResult:
    clicks: list[dict]
    diagnostics: dict


def _safe_url(value: object, allowed_hosts: set[str], allowed_query: set[str]) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = urlsplit(value)
        host = parsed.hostname.lower() if parsed.hostname else None
        if parsed.scheme.lower() not in {"http", "https"} or host not in allowed_hosts:
            return None
        if parsed.username or parsed.password or parsed.port not in {None, 80, 443}:
            return None
    except ValueError:
        return None
    query = "&".join(
        part for part in parsed.query.split("&") if part and part.split("=", 1)[0] in allowed_query
    )
    return urlunsplit((parsed.scheme.lower(), host, parsed.path or "/", query, ""))


def _asset(destination: str, assets: dict) -> dict:
    file_name = unquote(PurePosixPath(urlsplit(destination).path).name)
    match = re.fullmatch(assets["file_pattern"], file_name)
    if not match:
        return {}
    extension = match["extension"].lower()
    rule = assets["formats"][extension]
    architecture = next(
        (label for token, label in rule["architectures"].items() if token in match["build"].lower()),
        None,
    )
    return {
        "asset_key": file_name,
        "file_name": file_name,
        "file_extension": extension,
        "target_os": rule["target_os"],
        "architecture": architecture,
        "version": match["version"],
        "metadata_source": "destination_url",
    }


def build_download_clicks(events: list[dict], rule_path: Path = RULE_PATH) -> DownloadClickResult:
    config = yaml.safe_load(rule_path.read_text())
    version = config["version"]
    source_hosts = set(config["source_hosts"])
    allowed_query = set(config["url_query_allowlist"])
    destinations = {
        name: {(item["host"], item.get("path")) for item in rule["destinations"]}
        for name, rule in config["events"].items()
    }
    destination_hosts = {host for allowed in destinations.values() for host, _ in allowed}
    clicks: list[dict] = []
    reasons: Counter[str] = Counter()
    for event in events:
        name = event.get("event_name")
        if name not in destinations:
            reasons["unclassified_event"] += 1
            continue
        if event.get("event_date") is None or event.get("event_timestamp") is None:
            reasons["missing_event_time"] += 1
            continue
        origin = _safe_url(event.get("page_location"), source_hosts, allowed_query)
        destination = _safe_url(event.get("link_url"), destination_hosts, allowed_query)
        if not origin:
            reasons["invalid_origin"] += 1
            continue
        if not destination:
            reasons["invalid_destination"] += 1
            continue
        parsed = urlsplit(destination)
        any_path = (parsed.hostname, None) in destinations[name]
        if not any_path and (parsed.hostname, parsed.path) not in destinations[name]:
            reasons["unmatched_destination"] += 1
            continue
        asset = _asset(destination, config["assets"]) if any_path else {}
        if any_path and not asset:
            reasons["unknown_asset"] += 1
        clicks.append(
            {
                "event_key": event["event_key"],
                "property_id": event["property_id"],
                "event_date": event["event_date"],
                "event_timestamp": event["event_timestamp"],
                "user_key": event.get("user_key"),
                "session_key": event.get("session_key"),
                "origin_page": origin,
                "destination_url": destination,
                "asset_key": asset.get("asset_key"),
                "file_name": asset.get("file_name"),
                "file_extension": asset.get("file_extension"),
                "target_os": asset.get("target_os"),
                "architecture": asset.get("architecture"),
                "version": asset.get("version"),
                "classification_rule_version": version,
                "classification_status": "accepted",
                "metadata_source": asset.get("metadata_source"),
            }
        )
        reasons["accepted"] += 1
    keys = [click["event_key"] for click in clicks]
    if len(keys) != len(set(keys)):
        raise ValueError("download clicks contain duplicate canonical event keys")
    event_names = {event["event_key"]: event["event_name"] for event in events}
    grouped: dict[tuple[str, str, str], list[dict]] = defaultdict(list)
    for click in clicks:
        if click["session_key"]:
            grouped[(click["property_id"], click["session_key"], click["destination_url"])].append(
                click
            )
    window = config["possible_duplicate_window_seconds"]
    for group in grouped.values():
        ordered = sorted(group, key=lambda click: click["event_timestamp"])
        for index, first in enumerate(ordered):
            for second in ordered[index + 1 :]:
                if (second["event_timestamp"] - first["event_timestamp"]).total_seconds() > window:
                    break
                if event_names[first["event_key"]] != event_names[second["event_key"]]:
                    first["classification_status"] = "possible_duplicate_tag"
                    second["classification_status"] = "possible_duplicate_tag"
    reasons["possible_duplicate_tag_events"] = sum(
        click["classification_status"] == "possible_duplicate_tag" for click in clicks
    )
    click_types = {name: rule["click_type"] for name, rule in config["events"].items()}
    return DownloadClickResult(
        clicks,
        {"rule_version": version, "click_types": click_types, "reasons": dict(sorted(reasons.items()))},
    )
