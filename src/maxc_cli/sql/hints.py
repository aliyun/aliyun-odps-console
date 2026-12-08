"""Normalize and redact SQL execution hints in user-visible output."""

from __future__ import annotations

import re

_REDACTED_SQL_HINT_VALUE = "<redacted>"


# Schema identifiers can carry tenant names. Keep the applied key in receipts.
_REDACTED_SQL_HINT_KEYS = frozenset({"odps.default.schema"})


_BOOLEAN_SQL_HINT_KEYS = frozenset({
    "odps.ext.hive.lazy.simple.serde.native",
    "odps.function.strictmode",
    "odps.mcqa.disable",
    "odps.namespace.schema",
    "odps.sql.allow.cartesian",
    "odps.sql.allow.namespace.schema",
    "odps.sql.bigquery.compatible",
    "odps.sql.decimal.odps2",
    "odps.sql.hive.compatible",
    "odps.sql.insert.acidtable.deduplicate.enable",
    "odps.sql.timestamp.function.ntz",
    "odps.sql.type.json.enable",
    "odps.sql.type.system.odps2",
    "odps.sql.udf.strict.mode",
    "odps.sql.validate.orderby.limit",
})


_INTEGER_SQL_HINT_RANGES = {
    "odps.instance.priority": (0, 9),
    # The service documents this threshold in bytes but does not publish a
    # narrower upper bound. Limit disclosure to an unsigned 64-bit-safe
    # scalar; arbitrary strings and oversized digit payloads remain redacted.
    "odps.optimizer.auto.mapjoin.threshold": (0, 2**63 - 1),
    "odps.sql.executionengine.batch.rowcount": (1, 1024),
    "odps.sql.job.max.time.hours": (1, 72),
    "odps.sql.mapjoin.memory.max": (0, 8192),
    "odps.sql.rcte.max.iterate.num": (1, 100),
    "odps.sql.udf.timeout": (0, 3600),
}


_ENUM_SQL_HINT_VALUES = {
    "odps.sql.default.zorder.type": frozenset({"global", "local"}),
    "odps.sql.submit.mode": frozenset({"script"}),
}


def _safe_effective_sql_hint_value(normalized_key: str, value: str) -> str:
    """Return *value* only when it belongs to the key's expected domain."""
    if normalized_key in _REDACTED_SQL_HINT_KEYS:
        return _REDACTED_SQL_HINT_VALUE
    text = str(value)
    if not text or text != text.strip():
        return _REDACTED_SQL_HINT_VALUE

    if normalized_key in _BOOLEAN_SQL_HINT_KEYS:
        return text if text.lower() in {"true", "false"} else _REDACTED_SQL_HINT_VALUE

    integer_range = _INTEGER_SQL_HINT_RANGES.get(normalized_key)
    if integer_range is not None:
        # Bound length before int conversion to avoid treating an arbitrary
        # digit payload as a harmless scalar (and to avoid oversized parsing).
        if re.fullmatch(r"[0-9]{1,19}", text) is None:
            return _REDACTED_SQL_HINT_VALUE
        number = int(text)
        lower, upper = integer_range
        return text if lower <= number <= upper else _REDACTED_SQL_HINT_VALUE

    enum_values = _ENUM_SQL_HINT_VALUES.get(normalized_key)
    if enum_values is not None:
        return text if text.lower() in enum_values else _REDACTED_SQL_HINT_VALUE

    # A newly disclosed key needs an explicit output-value policy. This table
    # controls receipt disclosure, never whether an execution hint is allowed.
    return _REDACTED_SQL_HINT_VALUE


def effective_sql_hints_for_output(
    hints: dict[str, str],
    *,
    priority: int | None = None,
) -> dict[str, str]:
    """Return a safe, accurate summary of SQL execution hints.

    ``hints`` must be the validated mapping that is actually passed to
    PyODPS. A reviewed key is not sufficient to disclose its value: the value
    must also match that key's boolean, integer, or enum domain. Provider
    hints can contain arbitrary user input, so unknown values are redacted
    while retaining the effective key. The separately threaded instance
    priority is included only when it is actually supplied to PyODPS.
    """
    effective: dict[str, str] = {}
    for key, value in hints.items():
        normalized_key = key.strip().lower()
        effective[key] = _safe_effective_sql_hint_value(normalized_key, value)
    if priority is not None:
        effective["odps.instance.priority"] = _safe_effective_sql_hint_value(
            "odps.instance.priority",
            str(priority),
        )
    return effective
