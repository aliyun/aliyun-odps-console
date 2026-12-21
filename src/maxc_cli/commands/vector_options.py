"""Construct the offline HGraph workflow request from public scalar options."""

from __future__ import annotations

import argparse
import math
import os
import stat

from ..contracts.semantic import MAX_FILE_BYTES, safe_path
from ..exceptions import ValidationError
from .registry import nonneg_int, positive_int

# Use the same field inventory for registering flags, checking completeness and
# building the three input objects consumed by vector_recommendation.recommend.
_REQUIRED = {
    "user_input": {
        "base_table": (str, "Source table (one to three unquoted name segments)"),
        "base_vector_col": (str, "Vector column in the base table"),
        "base_id_col": (str, "ID column in the base table"),
        "query_table": (str, "Query table (one to three unquoted name segments)"),
        "query_vector_col": (str, "Vector column in the query table"),
        "query_id_col": (str, "ID column in the query table"),
        "distance_type": (str, "Vector distance metric"),
        "top_k": (positive_int, "Number of nearest neighbors per query (positive integer)"),
    },
    "data_probe": {
        "base_rows": (positive_int, "Measured base row count (positive integer)"),
        "dim": (positive_int, "Vector dimension (positive integer)"),
    },
    "draft_context": {
        "shadow_table": (str, "Unused shadow table name, distinct from both input tables"),
        "index_name": (str, "Unused lowercase index name"),
    },
}
_OPTIONAL = {
    "user_input": {
        "base_partition": (str, "Required for a partitioned base table, e.g. \"ds='2026-01-01' AND region='cn'\""),
        "query_partition": (str, "Query partition equalities joined by AND, using numbers or quoted values"),
        "target_recall": (float, "Recall in (0, 1] (default 0.95)"),
        "max_build_minutes": (float, "Positive build time budget in minutes"),
        "single_job_quota": (positive_int, "Positive single-job quota in CPU units (100 planCpu per unit)"),
        "index_algorithm": (str, "Index algorithm (default hgraph)"),
    },
    "data_probe": {
        "query_rows": (nonneg_int, "Measured query row count (zero or more)"),
        "base_bytes": (nonneg_int, "Measured base table size in bytes (zero or more)"),
    },
}
_CHOICES = {"distance_type": ("l2", "euclidean", "cosine", "dot_product"), "index_algorithm": ("hgraph",)}


def _flag(name):
    return "--" + name.replace("_", "-")


def add_vector_options(parser):
    for fields in (_REQUIRED, _OPTIONAL):
        for group in fields.values():
            for name, (kind, help_text) in group.items():
                parser.add_argument(_flag(name), type=kind, choices=_CHOICES.get(name),
                                    help=("Required. " if fields is _REQUIRED else "") + help_text)
    ddl = parser.add_mutually_exclusive_group()
    ddl.add_argument("--base-table-ddl", help="Full CREATE TABLE statement instead of --ddl-file")
    ddl.add_argument("--ddl-file", help="Regular UTF-8 file with one CREATE TABLE statement (up to 16 MiB)")
    legacy = parser.add_mutually_exclusive_group()
    legacy.add_argument("--file", help=argparse.SUPPRESS)
    legacy.add_argument("--stdin", action="store_true", help=argparse.SUPPRESS)


def _read_ddl(path):
    try:
        source = safe_path(path)
    except ValidationError as exc:
        raise ValidationError("--ddl-file must not traverse symlinks or reparse points.") from exc
    try:
        fd = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValidationError("--ddl-file must be a regular file.")
            raw = stream.read(MAX_FILE_BYTES + 1)
        if len(raw) > MAX_FILE_BYTES:
            raise ValidationError("--ddl-file exceeds 16 MiB.")
        return raw.decode("utf-8")
    except (OSError, ValueError) as exc:
        raise ValidationError("Cannot read --ddl-file. Supply a readable UTF-8 file.") from exc


def vector_request(args):
    request = {key: {} for key in _REQUIRED}
    missing = []
    for fields in (_REQUIRED, _OPTIONAL):
        for group, keys in fields.items():
            for name in keys:
                value = getattr(args, name)
                if value is not None:
                    if isinstance(value, float) and not math.isfinite(value):
                        raise ValidationError(f"{_flag(name)} must be finite.")
                    request[group]["topK" if name == "top_k" else name] = value
                elif fields is _REQUIRED:
                    missing.append(_flag(name))
    if args.file is not None or args.stdin:
        if any(request.values()) or args.ddl_file is not None or args.base_table_ddl is not None:
            raise ValidationError("Do not mix --file or --stdin with vector planning flags.")
        return None
    if not args.ddl_file and not args.base_table_ddl:
        missing.append("--ddl-file or --base-table-ddl")
    if missing:
        raise ValidationError("Missing vector planning inputs: " + ", ".join(missing) + ".")
    request["user_input"]["base_table_ddl"] = _read_ddl(args.ddl_file) if args.ddl_file else args.base_table_ddl
    return request
