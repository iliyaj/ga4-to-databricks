"""Versioned session traffic attribution over canonical Silver sessions.

Changing the source precedence means a new ``version`` in ``config/attribution_rules.yaml``.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from ga4_pipeline.config_files import CONFIG_DIR
from ga4_pipeline.config_files import DOWNLOAD_EVENTS_PATH as HOSTS_PATH

RULE_PATH = CONFIG_DIR / "attribution_rules.yaml"

DIRECT = ("(direct)", "(none)")
UNKNOWN = ("(unknown)", "(unknown)")
_ORDER_FIELDS = ("event_timestamp_micros", "event_ordinal", "event_key")
_EXPORT_GROUPS = (
    ("cross_channel_campaign", "export_cross_channel"),
    ("manual_campaign", "export_manual_campaign"),
)
_CLICK_IDS = ("gclid", "dclid", "srsltid")


@dataclass(frozen=True)
class AttributionResult:
    rows: list[dict]
    diagnostics: dict


def build_attribution(
    sessions: list[Mapping],
    events: list[Mapping],
    traffic: Mapping[str, Mapping],
    rule_path: Path = RULE_PATH,
    hosts_path: Path = HOSTS_PATH,
) -> AttributionResult:
    config = yaml.safe_load(rule_path.read_text())
    version = config["version"]
    engines = frozenset(config["search_engines"])
    own_hosts = frozenset(yaml.safe_load(hosts_path.read_text())["source_hosts"])
    members: dict[str, list[Mapping]] = {}
    for event in events:
        if event.get("session_key"):
            members.setdefault(event["session_key"], []).append(event)
    methods: Counter[str] = Counter()
    conflicting = 0
    rows = []
    for session in sessions:
        ordered = sorted(
            members.get(session["session_key"], []),
            key=lambda event: tuple(event[name] for name in _ORDER_FIELDS),
        )
        evidence = [traffic.get(event["event_key"], {}) for event in ordered]
        row, conflict = _attribute(session, ordered, evidence, version, engines, own_hosts)
        methods[row["attribution_method"]] += 1
        conflicting += conflict
        rows.append(row)
    diagnostics = {
        "rule_version": version,
        "sessions_in": len(sessions),
        "attribution_rows": len(rows),
        "methods": dict(sorted(methods.items())),
        "sessions_with_conflicting_export_values": conflicting,
    }
    return AttributionResult(rows=rows, diagnostics=diagnostics)


def _attribute(session, ordered, evidence, version, engines, own_hosts) -> tuple[dict, bool]:
    exported, conflict = _exported(evidence)
    entry = [
        item for event, item in zip(ordered, evidence)
        if event["event_timestamp_micros"] == ordered[0]["event_timestamp_micros"]
    ] if ordered else []
    collected = next((item["collected_traffic_source"] for item in entry
                      if _has_collected(item.get("collected_traffic_source"))), {})
    referrer = next((host for event in ordered[:len(entry)]
                     if (host := _host(event.get("page_referrer"))) and host not in own_hosts),
                    None)
    first_user = next((item["traffic_source"] for item in evidence
                       if _has_any(item.get("traffic_source"), ("source", "medium", "name"))), {})

    if exported:
        method, source, medium, campaign, channel = exported
    elif collected.get("gclid"):
        method, source, medium, campaign, channel = "collected_gclid", "google", "cpc", None, None
    elif collected.get("manual_source") or collected.get("manual_medium"):
        method, channel = "collected_utm", None
        source = collected.get("manual_source") or "(not set)"
        medium = collected.get("manual_medium") or "(not set)"
        campaign = collected.get("manual_campaign_name")
    elif referrer and engines.intersection(referrer.split(".")):
        engine = next(label for label in referrer.split(".") if label in engines)
        method, source, medium, campaign, channel = "referrer_search", engine, "organic", None, None
    elif referrer:
        method, source, medium, campaign, channel = "referrer", referrer, "referral", None, None
    elif any(item.get("collected_present") for item in entry):
        method, (source, medium), campaign, channel = "direct", DIRECT, None, None
    else:
        method, (source, medium), campaign, channel = "unknown", UNKNOWN, None, None

    return {
        "session_key": session["session_key"],
        "property_id": session["property_id"],
        "session_date": session["session_date"],
        "attribution_rule_version": version,
        "attribution_method": method,
        "session_source": source,
        "session_medium": medium,
        "session_campaign": campaign,
        "session_default_channel_group": channel,
        "referrer_host": referrer,
        "first_user_source": first_user.get("source"),
        "first_user_medium": first_user.get("medium"),
        "first_user_campaign": first_user.get("name"),
        "collected_source": collected.get("manual_source"),
        "collected_medium": collected.get("manual_medium"),
        "collected_campaign": collected.get("manual_campaign_name"),
        "has_gclid": any(_clicked(item, "gclid") for item in entry),
        "has_dclid": any(_clicked(item, "dclid") for item in entry),
        "has_srsltid": any(_clicked(item, "srsltid") for item in entry),
        "has_export_attribution": exported is not None,
        "has_first_user_attribution": bool(first_user),
    }, conflict


def _exported(evidence: list[Mapping]) -> tuple[tuple | None, bool]:
    seen = []
    for item in evidence:
        last_click = item.get("session_traffic_source_last_click") or {}
        for group, method in _EXPORT_GROUPS:
            campaign = last_click.get(group) or {}
            if campaign.get("source") or campaign.get("medium"):
                seen.append((method, campaign.get("source") or "(not set)",
                             campaign.get("medium") or "(not set)",
                             campaign.get("campaign_name"), campaign.get("default_channel_group")))
                break
    return (seen[0] if seen else None), len(set(seen)) > 1


def _has_collected(value) -> bool:
    return _has_any(value, ("manual_source", "manual_medium", "manual_campaign_name", *_CLICK_IDS))


def _has_any(value, fields: tuple[str, ...]) -> bool:
    return isinstance(value, Mapping) and any(value.get(name) for name in fields)


def _clicked(item: Mapping, name: str) -> bool:
    collected = item.get("collected_traffic_source")
    return isinstance(collected, Mapping) and bool(collected.get(name))


def _host(value) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        host = urlsplit(value).hostname
    except ValueError:
        return None
    return host.lower() if host else None
