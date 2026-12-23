"""Generate argparse options from a single tool schema, preserving MaxC spellings."""

from __future__ import annotations

import argparse
import json
import math

from ..contracts.mcp_inputs import ASK, JOB, SEARCH
from ..exceptions import ValidationError
from .registry import positive_int

# Destinations used by MaxC's router and by older Python callers. Other
# destinations are namespaced so the server cannot set argparse internals.
LEGACY = {
    ASK: {"question", "max_docs", "region"},
    SEARCH: {"query", "limit", "region"},
    JOB: {
        "project",
        "question",
        "logview_url",
        "reference_job",
        "depth",
        "region",
        "schema",
        "task_name",
        "subquery_id",
        "history_window_days",
    },
}
POSITIONAL = {ASK: "question", SEARCH: "query", JOB: "instance_id"}


def number(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError
    return result


def reject_constant(value):
    raise ValueError("non-finite number")


def composite(value):
    try:
        return json.loads(value, parse_constant=reject_constant)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected valid JSON") from exc


def register(parser, tool, schema):
    destinations = {}
    props = schema["properties"]
    parser.set_defaults(mcp_input_schema=schema, mcp_destinations=destinations)
    if tool == JOB:
        parser.set_defaults(
            question=None, project=None, logview_url=None, constraint=None, related_job=None
        )
    for key, field in props.items():
        dest = key if key in LEGACY[tool] else "mcp_value_" + key
        destinations[key] = dest
        help_text = " ".join(field.get("description", key.replace("_", " ")).split()).replace(
            "%", "%%"
        )
        kind = field.get("type")
        if isinstance(kind, list) and "null" in kind and len(kind) == 2:
            kind = next(k for k in kind if k != "null")
        if (
            "default" in field
            and isinstance(field["default"], (int, float, str))
            and "default" not in help_text.lower()
        ):
            help_text += " (server default: " + str(field["default"]).replace("%", "%%") + ")"
        if key in schema.get("required", []) and key != POSITIONAL[tool]:
            help_text += " (required by MCP)"
        kwargs = {"help": help_text}
        if key == POSITIONAL[tool]:
            if tool == JOB:
                parser.add_argument("job_id", nargs="?", help=help_text)
            else:
                parser.add_argument(key, **kwargs)
            del destinations[key]
            continue
        flag = "--" + key.replace("_", "-")
        if kind == "boolean":
            kwargs["action"] = argparse.BooleanOptionalAction
        elif kind in ("object", "array") or isinstance(kind, list) or not kind:
            kwargs.update(type=composite, metavar="JSON")
        elif kind == "integer":
            kwargs["type"] = (
                positive_int if key in ("limit", "max_docs", "history_window_days") else int
            )
        elif kind == "number":
            kwargs["type"] = number
        if field.get("enum") and kind in ("integer", "number", "string"):
            kwargs["choices"] = field["enum"]
        if tool == JOB and key == "reference_job":
            kwargs.update(type=str, nargs=2, metavar="PROJECT JOB_ID")
        if tool == JOB and key == "question":
            # --native-rules and --question are mutually exclusive.
            target = parser.add_mutually_exclusive_group()
            target.add_argument(
                "--native-rules",
                action="store_true",
                help="Start native SQL diagnosis with job ID, --project and --allow-write",
            )
        else:
            target = parser
        if dest.startswith("mcp_value_") and kind != "boolean":
            kwargs.setdefault("metavar", key.upper())
        # Keep the legacy search default visible to both argparse and Manifest.
        # Do not inject defaults for newly discovered fields into tools/call.
        default = None
        if tool == SEARCH and key == "limit" and field.get("default", 5) == 5:
            default = 5
        action = target.add_argument(flag, dest=dest, default=default, **kwargs)
        action.mcp_key = key
        action.business_required = key in schema.get("required", [])
    if tool == JOB:
        if "question" not in props:
            parser.add_argument("--native-rules", action="store_true")
        if "constraints" in props:
            parser.add_argument(
                "--constraint", action="append", help="Repeat for each diagnosis constraint"
            )
        if "related_jobs" in props:
            parser.add_argument(
                "--related-job",
                nargs=2,
                action="append",
                metavar="PROJECT JOB_ID",
                help="Repeat for each related job",
            )
    if tool == SEARCH and {"before_lines", "after_lines"} <= props.keys():
        parser.add_argument("--context-lines", type=int, help="Set both before and after lines")


def values(args):
    result = {
        k: getattr(args, dest)
        for k, dest in args.mcp_destinations.items()
        if getattr(args, dest) is not None
    }
    if getattr(args, "context_lines", None) is not None:
        if args.context_lines < 0 or {"before_lines", "after_lines"} & result.keys():
            raise ValidationError("Use nonnegative --context-lines or separate before/after lines.")
        result.update(before_lines=args.context_lines, after_lines=args.context_lines)
    if getattr(args, "constraint", None):
        if "constraints" in result:
            raise ValidationError("Use --constraint or --constraints, not both.")
        result["constraints"] = args.constraint
    if getattr(args, "related_job", None):
        if "related_jobs" in result:
            raise ValidationError("Use --related-job or --related-jobs, not both.")
        result["related_jobs"] = [{"project": p, "instance_id": i} for p, i in args.related_job]
    if "reference_job" in result:
        project, instance = result["reference_job"]
        result["reference_job"] = {"project": project, "instance_id": instance}
    return result
