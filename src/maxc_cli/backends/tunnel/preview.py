"""Bounded table samples and Tunnel wire value conversion."""

import math
import struct
from contextlib import closing
from datetime import datetime
from decimal import Decimal
from itertools import islice
from urllib.parse import unquote

from ...exceptions import BackendConnectionError, MaxCError
from ..fe.errors import translate_odps_error

TUNNEL = "MaxCompute Tunnel"


def preview_float(value, data_type):
    if not math.isfinite(value):
        return "NaN" if math.isnan(value) else "-Infinity" if value < 0 else "Infinity"
    representation = repr(value)
    if str(data_type).lower() == "float":
        encoded = struct.pack("!f", value)
        for digits in range(1, 10):
            representation = format(value, f".{digits}g")
            if struct.pack("!f", float(representation)) == encoded:
                break
    decimal = Decimal(representation)
    exponent = decimal.adjusted() if decimal else 0
    if exponent < -3 or exponent >= 7:
        mantissa = format(decimal.scaleb(-exponent), "f").rstrip("0").rstrip(".")
        return f"{mantissa if '.' in mantissa else mantissa + '.0'}E{exponent}"
    plain = format(decimal, "f")
    return plain if "." in plain else plain + ".0"


def preview_text(value, data_type=None):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, Decimal):
        plain = format(value, "f") if value else "0"
        return plain.rstrip("0").rstrip(".") if "." in plain else plain
    if isinstance(value, bytes):
        return "".join(chr(byte) if 33 <= byte <= 126 and byte not in {61, 124} else f"={byte:02X}" for byte in value)
    if isinstance(value, float):
        return preview_float(value, data_type)
    if isinstance(value, datetime):
        plain = value.replace(tzinfo=None).isoformat(sep=" ", timespec="seconds")
        precision = f"{value.microsecond:06d}{getattr(value, 'nanosecond', 0):03d}".rstrip("0")
        return f"{plain}.{precision}" if precision and str(data_type).lower() != "datetime" else plain
    if hasattr(value, "_asdict"):
        value = value._asdict()
    if isinstance(value, dict):
        field_types = getattr(data_type, "field_types", {})
        key_type = getattr(data_type, "key_type", None)
        value_type = getattr(data_type, "value_type", None)
        fields = (f"{preview_text(key, key_type)}:{preview_text(item, field_types.get(key, value_type))}"
                  for key, item in value.items())
        return "{" + ", ".join(fields) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(preview_text(item, getattr(data_type, "value_type", None)) for item in value) + "]"
    return str(value)


def table_preview(table, limit):
    columns = table.table_schema.columns
    rows = []
    with closing(table.head(limit, use_legacy=False)) as records:
        for record in islice(records, limit):
            values = record.values
            if len(values) != len(columns):
                raise BackendConnectionError("Tunnel returned a row that does not match the table's columns.")
            rows.append({"values": [preview_text(value, column.type) for value, column in zip(values, columns)]})
    return {
        "name": table.name, "rows": rows,
        "tableColumnInfo": [{"name": column.name, "type": str(column.type).lower(), "comment": column.comment,
                             "label": column.label} for column in columns],
    }


def read_preview(client, path, query):
    parts = path.split("/")
    try:
        table = client.get_table(unquote(parts[6]), project=unquote(parts[4]), schema=query.get("schemaName") or query.get("schema"))
        return {"data": table_preview(table, query["maxItem"]), "requestId": None}
    except MaxCError:
        raise
    except Exception as exc:
        action = "PreviewTable"
        error = translate_odps_error(exc, action)
        error.context = {**(error.context or {}), "action": action, "provider": TUNNEL}
        raise error from exc
