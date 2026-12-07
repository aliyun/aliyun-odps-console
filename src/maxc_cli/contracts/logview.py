"""Validate LogView URLs before storing or presenting them."""

from __future__ import annotations

import ipaddress
import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit


def sanitize_logview_url(
    value: str | None, *, include_access_token: bool = False,
) -> str | None:
    """Validate LogView URLs, keeping SDK routing and optional instance access.

    CLI output needs the legacy instance-scoped token to open the link. Audit
    records redact the whole LogView field independently. Other query secrets,
    URL userinfo and fragments are never retained.
    """
    if not value:
        return value
    if any(ord(character) < 32 or ord(character) == 127 for character in value):
        return "[redacted invalid LogView URL]"
    try:
        parsed = urlsplit(value)
        hostname = parsed.hostname
        port = parsed.port
    except (TypeError, ValueError):
        # A malformed authority (for example an invalid IPv6 literal) can make
        # urlsplit fail before userinfo is separated. Returning any substring
        # of the original value risks preserving a password or signed token.
        return "[redacted invalid LogView URL]"
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.netloc
        or not hostname
        or port == 0
    ):
        # Opaque, relative, local-file, and script URLs do not satisfy the
        # LogView transport contract. Never return part of an invalid value:
        # its path or scheme-specific payload may itself contain credentials.
        return "[redacted invalid LogView URL]"
    if ":" in hostname:
        try:
            ipaddress.IPv6Address(hostname)
        except ValueError:
            return "[redacted invalid LogView URL]"
        safe_host = f"[{hostname}]"
    else:
        labels = hostname.rstrip(".").split(".")
        if (
            len(hostname) > 253
            or not labels
            or any(
                not label
                or len(label) > 63
                or re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?", label)
                is None
                for label in labels
            )
        ):
            return "[redacted invalid LogView URL]"
        safe_host = hostname
    safe_netloc = safe_host if port is None else f"{safe_host}:{port}"
    query_items = parse_qsl(parsed.query, keep_blank_values=True)
    routing = dict(query_items)
    allowed_keys = set()
    sdk_path = parsed.path.rstrip("/")
    if (
        (sdk_path == "/logview" or sdk_path.endswith("/job-insights"))
        and len(routing) == len(query_items)
        and all(routing.get(key) for key in ("h", "p", "i"))
    ):
        try:
            endpoint = urlsplit(routing["h"])
            valid_endpoint = (
                endpoint.scheme in {"http", "https"}
                and bool(endpoint.hostname)
                and endpoint.username is None
                and endpoint.password is None
                and not endpoint.query
                and not endpoint.fragment
                and sanitize_logview_url(routing["h"]) == routing["h"]
            )
        except ValueError:
            valid_endpoint = False
        if valid_endpoint:
            allowed_keys.update({"h", "p", "i"})
            if sdk_path == "/logview" and include_access_token:
                allowed_keys.add("token")
    safe_items = [
        (key, item)
        for key, item in query_items
        if key in allowed_keys
        or (key.lower() == "subquery" and re.fullmatch(r"[0-9]+", item))
    ]
    safe_query = urlencode(safe_items)
    if (
        safe_items == query_items
        and not parsed.fragment
        and safe_netloc == parsed.netloc
    ):
        return value
    return urlunsplit((parsed.scheme, safe_netloc, parsed.path, safe_query, ""))
