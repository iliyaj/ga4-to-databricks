"""Click-grain Gold download facts."""

from __future__ import annotations

from collections.abc import Iterable, Mapping


def build_fact_download_clicks(
    clicks: Iterable[Mapping], event_facts: Iterable[Mapping], click_types: Mapping[str, str]
) -> list[dict]:
    """One row per accepted Silver click, keyed to its event fact's date and page."""
    events = {fact["event_key"]: fact for fact in event_facts}
    facts = []
    for click in clicks:
        event = events.get(click["event_key"])
        if event is None:
            raise ValueError("download click has no matching event fact")
        facts.append(
            {
                "event_key": click["event_key"],
                "property_id": click["property_id"],
                "event_date": click["event_date"],
                "event_timestamp": click["event_timestamp"],
                "click_type": click_types[event["event_name"]],
                "session_key": click.get("session_key"),
                "date_key": event["date_key"],
                "origin_page_key": event["page_key"],
                "destination_url": click["destination_url"],
                "asset_key": click.get("asset_key"),
                "file_name": click.get("file_name"),
                "file_extension": click.get("file_extension"),
                "target_os": click.get("target_os"),
                "architecture": click.get("architecture"),
                "app_version": click.get("version"),
                "classification_rule_version": click["classification_rule_version"],
                "classification_status": click["classification_status"],
                "download_click_count": 1,
            }
        )
    return facts
