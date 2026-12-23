"""Offline input snapshot based on Gateway aec4f35c. No runtime defaults sent implicitly."""

from __future__ import annotations

from ..exceptions import ValidationError

ASK = "maxcompute_kb_ask"
SEARCH = "maxcompute_kb_search"
JOB = "maxcompute_diagnose_job"
TOOLS = {"knowledge.ask": ASK, "knowledge.search": SEARCH, "job.diagnose": JOB}


def text(description):
    return {"type": "string", "description": description}


def schema(properties, required=(), **rules):
    return {
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
        **rules,
    }


COMMON = {
    "region": text("MaxCompute region (uses configured default when omitted)"),
    "model_mode": {
        **text("Enhanced uses MaxAgent Credits. Requires explicit --allow-write."),
        "enum": ["standard", "enhanced"],
        "default": "standard",
    },
}
LOCATION = {
    "project": text("Project that owns the job"),
    "instance_id": text("Instance ID, mutually exclusive with Logview URL"),
    "logview_url": text("Original HTTPS Logview URL instead of job ID"),
    "schema": text("Schema for this instance"),
    "region": COMMON["region"],
    "task_name": text("Exact task name for a multi-task job"),
    "subquery_id": text("Exact session subquery ID"),
}
TARGETS = [
    {"required": ["instance_id", "project"], "not": {"required": ["logview_url"]}},
    {"required": ["logview_url"], "not": {"required": ["instance_id"]}},
]
REFERENCE = schema(LOCATION, oneOf=TARGETS)
SNAPSHOT = {
    ASK: schema(
        {
            "question": text("Question in natural language"),
            "max_docs": {
                "type": "integer",
                "minimum": 1,
                "description": "Maximum source documents",
            },
            **COMMON,
        },
        ["question"],
    ),
    SEARCH: schema(
        {
            "query": text("Keyword or phrase to locate in documentation"),
            "limit": {
                "type": "integer",
                "minimum": 1,
                "default": 5,
                "description": "Maximum documents",
            },
            "before_lines": {"type": "integer", "minimum": 0},
            "after_lines": {"type": "integer", "minimum": 0},
            **COMMON,
        },
        ["query"],
    ),
    JOB: schema(
        {
            **LOCATION,
            **COMMON,
            "question": {
                **text("Gateway question for the job. Requires --allow-write, may consume credits"),
                "maxLength": 4096,
            },
            "depth": {
                **text("Gateway analysis depth"),
                "enum": ["standard", "deep"],
                "default": "standard",
            },
            "history_window_days": {"type": "integer", "minimum": 1, "maximum": 30, "default": 7},
            "constraints": {
                "type": "array",
                "maxItems": 16,
                "items": {"type": "string", "minLength": 1, "maxLength": 1024},
            },
            "focus": {"type": "object"},
            "reference_job": REFERENCE,
            "related_jobs": {"type": "array", "items": REFERENCE, "maxItems": 3},
        },
        oneOf=TARGETS,
    ),
}


def validate(schema, arguments, *, allow_write=False):
    from jsonschema import Draft202012Validator

    if arguments.get("model_mode") == "enhanced" and not allow_write:
        raise ValidationError(
            "Enhanced model mode may consume MaxAgent Credits. Confirm with --allow-write."
        )
    if "constraints" in arguments and isinstance(arguments["constraints"], list):
        if any(isinstance(item, str) and not item.strip() for item in arguments["constraints"]):
            raise ValidationError("Supply nonempty diagnosis constraints.")
    error = next(Draft202012Validator(schema).iter_errors(arguments), None)
    if error:
        # Do not echo request values (URLs can contain access tokens).
        path = ".".join(map(str, error.absolute_path)) or "arguments"
        if error.validator == "required":
            missing = [k for k in error.validator_value if k not in error.instance]
            raise ValidationError(f"Missing required MCP input in {path}: {', '.join(missing)}")
        raise ValidationError(f"Invalid MCP input at {path} ({error.validator}).")
