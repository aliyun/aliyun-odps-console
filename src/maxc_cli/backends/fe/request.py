"""Scoped PyODPS request options for FE and result readers."""

from contextlib import contextmanager

from odps.rest import RestClient


class TableDataRestClient(RestClient):
    """Correct the legacy table-sampling parameter in older PyODPS releases.

    Remove this shim when MaxC's minimum PyODPS version includes the
    Table.head() fix that sends curr_schema for legacy table samples.
    """

    def get(self, url, stream=False, **kwargs):
        params = kwargs.get("params") or {}
        if kwargs.get("action") == "data" and "linenum" in params and "schema_name" in params:
            params = dict(params)
            schema_name = params.pop("schema_name")
            params.setdefault("curr_schema", schema_name)
            kwargs["params"] = params
        return super().get(url, stream=stream, **kwargs)


@contextmanager
def _request_options(timeout=30, *, read_timeout=None, local_timezone=None):
    from math import ceil

    from odps import options
    from odps.config import option_context

    # Older SDKs freeze retries in endpoint-cached adapters; keep reader pools isolated.
    session_local = RestClient._session_local
    previous_cache = getattr(session_local, "session_cache", {})
    reader_cache = {}
    session_local.session_cache = reader_cache
    try:
        request_timeout = max(1, min(30, ceil(timeout)))
        effective_read_timeout = max(1, ceil(read_timeout)) if read_timeout is not None else min(options.read_timeout, request_timeout)
        fallback_timeout = effective_read_timeout if read_timeout is not None else min(options.tunnel.legacy_fallback_timeout or request_timeout, request_timeout)
        with option_context({"connect_timeout": min(options.connect_timeout, request_timeout),
                             "read_timeout": effective_read_timeout, "retry_times": 0}):
            options.tunnel.legacy_fallback_timeout = fallback_timeout
            if local_timezone is not None:
                options.local_timezone = local_timezone
            yield
    finally:
        session_local.session_cache = previous_cache
        for session in reader_cache.values():
            session.close()
