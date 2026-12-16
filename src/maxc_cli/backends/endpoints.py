"""Validate operator-supplied service endpoints for signed and bearer requests."""

import re
from urllib.parse import urlsplit

from ..exceptions import ValidationError

_HOST_RE = re.compile(
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)*"
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?::[0-9]{1,5})?"
)


def validated_host(value, label):
    """Accept any bare host an operator selects; reject URLs, paths and credentials."""
    host = (value or "").strip()
    if not _HOST_RE.fullmatch(host):
        raise ValidationError(
            f"Use a bare {label} host with an optional port, without a scheme, path or credentials."
        )
    _, _, port = host.partition(":")
    if port and not 1 <= int(port) <= 65535:
        raise ValidationError(f"Use a {label} port between 1 and 65535.")
    return host


def validated_https_url(value, label):
    """Accept an https service URL; reject plaintext and embedded credentials."""
    url = (value or "").strip()
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        raise ValidationError(
            f"Use an https:// {label} URL without credentials, query or fragment."
        ) from None
    valid = (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and not parsed.username
        and not parsed.password
        and not parsed.query
        and not parsed.fragment
        and not any(char.isspace() for char in url)
        and "\\" not in url
        and "%" not in parsed.hostname
        and (port is None or 1 <= port <= 65535)
    )
    if not valid:
        raise ValidationError(f"Use an https:// {label} URL without credentials, query or fragment.")
    return url
