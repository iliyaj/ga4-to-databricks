"""URL sanitization for Silver, version 1: redacts tracking identifiers and drops fragments.

Changing the rule means a new ``SANITIZER_VERSION`` and a reprocess, never editing version 1.
"""

from __future__ import annotations

from urllib.parse import unquote, urlparse, urlunparse

SANITIZER_VERSION = 1

# Known click- and ad-tracking identifiers; utm_* is handled by prefix.
TRACKING_PARAMS = frozenset(
    {
        "_ga",
        "dclid",
        "fbclid",
        "gbraid",
        "gclsrc",
        "gclid",
        "igshid",
        "li_fat_id",
        "mc_eid",
        "msclkid",
        "srsltid",
        "ttclid",
        "twclid",
        "wbraid",
    }
)


def _is_tracker(raw_key: str) -> bool:
    key = unquote(raw_key).lower()
    return key.startswith("utm_") or key in TRACKING_PARAMS


def sanitize_url(value: object) -> object:
    """Redact tracking query parameters and the fragment from an absolute URL.

    Non-string, empty or non-absolute values are returned unchanged, never dropped.
    """
    if not isinstance(value, str) or not value:
        return value
    parsed = urlparse(value)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return value
    if parsed.query:
        kept = [pair for pair in parsed.query.split("&") if not _is_tracker(pair.split("=", 1)[0])]
        query = "&".join(kept)
    else:
        query = ""
    return urlunparse(parsed._replace(query=query, fragment=""))
