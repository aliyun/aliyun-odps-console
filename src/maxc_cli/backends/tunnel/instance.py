"""Read one page from an existing SQL instance without resubmitting its SQL."""

from __future__ import annotations

import re
from dataclasses import dataclass
from itertools import islice
from typing import Any


@dataclass
class InstancePage:
    columns: list[Any]
    records: list[Any]
    total: int
    has_more: bool | None = None
    warning: str | None = None


def _page(reader, offset: int, size: int) -> InstancePage:
    iterator = iter(reader)
    skipped = sum(1 for _ in islice(iterator, offset))
    records = list(islice(iterator, size))
    count = getattr(reader, "count", None)
    has_more = None
    if count is None:
        # CSV fallback readers expose only the accessible records.
        count = skipped + len(records) + sum(1 for _ in iterator)
    elif int(count) < 0:
        has_more = next(iterator, None) is not None
        count = -1 if has_more else skipped + len(records)

    # CSV readers populate header metadata lazily on the first read.
    schema = getattr(reader, "schema", None)
    columns = schema.columns if hasattr(schema, "columns") else getattr(reader, "_csv_columns", None)
    return InstancePage(list(columns or []), records, int(count), has_more)


def _protected_read(error: Exception) -> bool:
    match = re.search(r"Authorization Failed \[([0-9, ]+)\], You have NO privilege 'odps:Read'", str(error))
    return bool(match and "4021" in [code.strip() for code in match.group(1).split(",")])


def read_instance_page(instance, offset: int, size: int) -> InstancePage:
    from odps import options
    from odps.errors import NoPermission, ODPSError
    from requests.exceptions import RequestException
    from urllib3.exceptions import HTTPError

    # PyODPS handles protection at session creation. For MaxQA the first
    # record GET can fail instead, after open_reader() has returned.
    with instance.open_reader() as reader:
        try:
            return _page(reader, offset, size)
        except NoPermission as exc:
            if (
                not str(instance.id).endswith("_mcqa")
                or options.tunnel.limit_instance_tunnel is not None
                or not _protected_read(exc)
            ):
                raise
            count = getattr(reader, "count", None)
            if not isinstance(count, int) or count < 0:
                raise
            denied = exc

    # Reuse the instance, never its unrestricted download session. Repeat
    # the original page from scratch, including any rows skipped before denial.
    try:
        with instance.open_reader(tunnel=True, limit=True, reopen=True) as limited:
            if getattr(limited, "count", None) != count:
                raise denied
            page = _page(limited, offset, size)
            if not page.columns or len(page.records) != min(size, max(0, count - offset)):
                raise denied
    except (ODPSError, RequestException, HTTPError, OSError):
        raise
    except Exception as exc:
        # Malformed limited data must not trigger raw task-result fallback.
        raise denied from exc
    page.warning = "MaxQA Tunnel read denied (4021). Read the same instance in limited mode."
    if getattr(denied, "request_id", None):
        page.warning += f" Request ID: {denied.request_id}"
    return page
