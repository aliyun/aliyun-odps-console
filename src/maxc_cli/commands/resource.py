"""Resource command registration and handlers."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _csv_arg_list, _make_parser
from ..contracts.native_operations import (
    PACKAGE_OBJECT_TYPES,
    PROJECT_PROPERTY_VALUES,
    SECURITY_OPERATIONS,
    TABLE_PRIVILEGES,
)
from ..contracts.resource_writes import OPS_WRITES
from ..exceptions import ValidationError
from ..presentation.results import _emit_envelope
from .contracts import CommandContract
from .samples import OPS_REQUEST_EXAMPLES

if TYPE_CHECKING:
    from ..app import MaxCApp


def _add_ops_write_leaf(parent, verb, command, operation):
    leaf = _make_parser(parent, verb, command, help=f"{verb.replace('-', ' ').capitalize()} via {operation.action}")
    payload = leaf.add_mutually_exclusive_group()
    payload.add_argument("--request-json", help="Exact typed request as one JSON object")
    payload.add_argument("--request-file", help="File containing the exact typed JSON request")
    leaf.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    leaf.set_defaults(handler=_handle_ops_write, resolved_command=command, maxc_contract=CommandContract(write_opt_in=True))
    if command in _NATIVE_CREATE_TARGETS:
        leaf.add_argument("name", nargs="?", help="Name for an empty resource")
        leaf.add_argument("--project", help="Project for an empty resource")
    elif command == "meta.project.update-description":
        leaf.add_argument("--project", help="Target MaxCompute project")
        leaf.add_argument("--description", help="New project description")
    elif command == "meta.project.update-properties":
        leaf.add_argument("--project", help="Target MaxCompute project")
        leaf.add_argument("--key", choices=PROJECT_PROPERTY_VALUES, help="Project property to update")
        leaf.add_argument("--value", help="New property value")


def _handle_ops_write(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    command = args.resolved_command
    native_fields = {
        "meta.project.update-description": ("description",),
        "meta.project.update-properties": ("key", "value"),
    }.get(command, ())
    target = _NATIVE_CREATE_TARGETS.get(command)
    if target or native_fields:
        fields = ("project", "name") if target else ("project", *native_fields)
        values = {field: getattr(args, field) for field in fields}
        if args.request_file is None and args.request_json is None:
            if any(value is None for value in values.values()):
                raise ValidationError("Supply every named resource argument or a typed JSON request.")
            project = values.pop("project")
            if target:
                envelope = app.native_create(command, target, project, values["name"])
            else:
                envelope = app.native_project(command, project, **values)
            _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
            return
        if any(value is not None for value in values.values()):
            raise ValidationError("Use either named resource arguments or a typed JSON request.")
    try:
        if args.request_file:
            with Path(args.request_file).open("rb") as source:
                raw = source.read(96 * 1024 + 1)
        elif args.request_json is not None:
            raw = args.request_json.encode()
        else:
            raise ValueError("request missing")
        if len(raw) > 96 * 1024:
            raise ValueError("request too large")
        request = json.loads(raw)
        if not isinstance(request, dict):
            raise ValueError("expected object")
        json.dumps(request, allow_nan=False)
    except (OSError, ValueError, RecursionError) as exc:
        raise ValidationError("Supply a single JSON object of at most 96 KiB.") from exc
    envelope = app.ops_write(args.resolved_command, request)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _add_metadata_batch_args(parser, *, example=None, guidance=None):
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--file", help="Read a JSON request from a regular file")
    options.add_argument("--stdin", action="store_true", help="Read a JSON request from standard input")
    if example is not None or guidance:
        blocks = []
        if example is not None:
            blocks.append("Example request JSON for --stdin or --file\n" + json.dumps(example))
        if guidance:
            blocks.append(guidance)
        parser.epilog = "\n\n".join(blocks)


def _add_ops_command(commands, name, command, operation, summary):
    example = OPS_REQUEST_EXAMPLES.get(command)
    request_help = "Example request JSON for --stdin or --file\n" + json.dumps(example) if example is not None else None
    if command.startswith("job.periodic-task."):
        request_help += ("\n\nProject is required; schema is optional. Without schema the source uses its "
                         "project-level scope, not all schemas.")
    if command == "job.periodic-task.list":
        request_help += ('\nOptional source filters: "taskNamePrefix", "status" (active or paused), '
                         '"sortField" (createTime or lastModifiedTime), and "order" (asc or desc).')
    if command == "job.periodic-task.runs":
        request_help += ('\nOptional source filters: "status" (submitted, failed, terminated, cancelled), '
                         '"sortField" (submittedAtTime or endAtTime), and "order" (asc or desc).')
    if command == "data.tunnel.metrics":
        shared_tunnel = {"quota": {"name": "default"}, "window": example["window"],
                         "metrics": ["throughput", "request"], "grain": "timeseries"}
        request_help += "\n\nShared Tunnel default without a project\n" + json.dumps(shared_tunnel)
        request_help += "\nShared Tunnel slot_max requires an explicit project."
    if command in {"quota.metrics", "data.tunnel.metrics"}:
        request_help += ('\nAdd "summary": true to the JSON request to return the count and first, last, '
                         "minimum and maximum samples instead of the full series; coverage is unchanged.")
    if command == "storage.trend":
        request_help += ('\nUse "aggregation": "date" or "type" for a source storage aggregate. '
                         'Omit "types" and optionally set "statsType" to "STORAGE_TYPE" or "PROJECT".')
    if command == "quota.get":
        request_help += ('\nUse "sections": ["detail"] with an exact Quota reference for regional billing, '
                         'configured capacities and any child Quotas returned by the source.')
    if command == "storage.mv.details":
        request_help += ('\nUse the "utility" section with an exact project, or "tenant-utility" for the current tenant. '
                         'Both require a boolean "sinceCreated". '
                         'Use "recommendation-utility" or "tenant-recommendation-utility" for potential '
                         'benefits of recommendations. The "status" section returns creation status.')
    if command == "meta.catalog":
        request_help += ('\nUse "resource" with exact "project", "resourceName", and optional "schemaName" '
                         'to read resource details. Use "resources" to list resources. '
                         'Use "table-metadata" with an exact "project", "schemaName", and "table" '
                         'to read partition columns and the table data modification timestamp. '
                         'Use "table-preview" with the same exact scope and "maxItem" from 1 to 100 '
                         'to read a bounded Tunnel sample.')
    if command == "auth.audit-details":
        request_help += ('\nUse {"section":"tenant-settings"} to read current caller-tenant settings. '
                         'Use "tenant-info" for the tenant ID and boolean settings, or "registered-users" '
                         'with a page limit to list registered MaxCompute accounts. '
                         'Use "tenant-role-inventory" for tenant-defined roles or "tenant-user" '
                         'with the exact "accountId" for one tenant user. '
                         'These sections use the current caller tenant. '
                         'Use "role-object-acl" with the original "project", "roleName", '
                         '"objectType", and "objectName" for object-specific actions.')
    if command == "meta.project.controls":
        request_help += ('\nUse "project-inventory" with optional "prefix", "quotaNickName" and "page" '
                         'for the regional project inventory. '
                         'Use "status" with the exact "project" to read its current FE status. '
                         'Use "user" with the exact "project" and "userId" for one project user.')
    if command == "storage.auto-cluster.list":
        request_help += ('\nFor project-scoped inventory, use "table" to filter by table name. '
                         'Use "timeBasis": "since_created" for observations since creation. '
                         'Optional "sortField" and "order" select source ordering.')
    parser = _make_parser(commands, name, command, help=summary, epilog=request_help)
    _add_metadata_batch_args(parser)
    parser.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    parser.set_defaults(handler=_handle_ops, resolved_command=command, operation=operation)
    return parser


def _handle_native_security(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    command = args.resolved_command
    fields = SECURITY_OPERATIONS[command][2]
    options = {field: getattr(args, field) for field in fields}
    if not args.project or not args.name or any(value is None for value in options.values()):
        raise ValidationError("Supply the project, name and required object or principal.")
    if getattr(args, "schema", None) is not None:
        options["schema"] = args.schema
    envelope = app.native_security(command, args.project, args.name, **options)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_ops(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    request = _structured_request(args)
    command = args.resolved_command
    operation = args.operation
    project = getattr(args, "project", None)
    if getattr(args, "public_command", None) == "project.list" and args.command_view == "inventory":
        supplied = {key: getattr(args, key, None) for key in ("prefix", "limit", "cursor")}
        if any(value is not None for value in supplied.values()):
            if request is not None:
                raise ValidationError("Use either --file/--stdin or --prefix/--limit/--cursor, not both.")
            request = {}
            if supplied["prefix"] is not None:
                request["prefix"] = supplied["prefix"]
            page = {key: supplied[key] for key in ("limit", "cursor") if supplied[key] is not None}
            if page:
                request["page"] = page
    if getattr(args, "public_command", None) == "catalog.table.describe" and any(
            getattr(args, key, None) for key in ("table_name", "project", "schema", "full", "metadata_only")):
        raise ValidationError(
            "The catalog view requires an exact JSON target. Omit --view to use the table, project, schema, "
            "full, and metadata-only command-line options."
        )
    if (getattr(args, "public_command", None) == "permission.role.acl.get"
            and args.command_view == "role" and getattr(args, "schema", None)):
        raise ValidationError("The role ACL view does not accept --schema. Omit --view to use schema-qualified metadata.")
    scope_arguments = ("project", "name", "parent", "sections", "instance", "object_name", "key")
    if request is not None and any(getattr(args, key, None) for key in scope_arguments):
        raise ValidationError("Use either a structured request or command-line scope flags.")
    if request is None and command == "auth.grants":
        request = {"project": project or app.config.default_project}
    if request is None and command == "schedule.list":
        request = {}
    if request is None and getattr(args, "use_view_request", False) and command != "auth.check-table-acl":
        if not any(getattr(args, key, None) for key in scope_arguments):
            request = {}
    if command == "auth.check-table-acl" and request is not None and args.acl_action:
        raise ValidationError("Use either the JSON request or --operation.")
    if request is None and command == "auth.check-table-acl":
        acl_action = (args.acl_action or "").lower()
        if not args.object_name or not args.project or args.type != "Table" or acl_action not in {"select", "describe"}:
            raise ValidationError("For a control-plane check, specify the project, table and SELECT or DESCRIBE.")
        request = {"table": args.object_name, "project": args.project, "action": acl_action}
        if args.schema:
            request["schema"] = args.schema
    if request is None and command == "job.evidence":
        request = {"target": {"project": project or app.config.default_project, "instanceId": args.instance}}
        if args.sections:
            request["sections"] = _csv_arg_list(args.sections)
    if command == "job.evidence" and request and request.get("sections") == ["rules"]:
        operation = "job_rule_check"
    if request is None and command in {"quota.list", "quota.get"}:
        request = {"project": project} if project else {}
        if command == "quota.get":
            request["quota"] = {"name": args.name}
            if args.parent:
                request["quota"]["parent"] = {"name": args.parent}
    if request is None:
        raise ValidationError("Supply a JSON request through --file or --stdin.")
    tunnel_summary = getattr(args, "tunnel_summary", None)
    if tunnel_summary is not None:
        if "metric" in request:
            raise ValidationError("--summary selects the summary metric. Omit metric from the request.")
        operation = "tunnel_metrics_summary"
        request = {**request, "metric": tunnel_summary}
    section = getattr(args, "request_section", None)
    if section is not None:
        if "section" in request:
            raise ValidationError("The command path selects the section. Omit section from the request.")
        request = {"section": section, **request}
    for key, value in getattr(args, "request_selectors", {}).items():
        if key in request and request[key] != value:
            raise ValidationError(f"The command path selects {key}={value}.")
        request[key] = value
    envelope = app.ops_read(command, operation, request)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _structured_request(args, *, required=False):
    from ..contracts.semantic import MAX_FILE_BYTES, read_json

    if getattr(args, "file", None):
        return read_json(args.file)
    if getattr(args, "stdin", False):
        raw = sys.stdin.read(MAX_FILE_BYTES + 1)
        try:
            if len(raw.encode("utf-8")) > MAX_FILE_BYTES:
                raise ValueError("request too large")
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("expected object")
            return value
        except (ValueError, RecursionError) as exc:
            raise ValidationError("Standard input must contain a bounded JSON object.") from exc
    if required:
        raise ValidationError("Supply a JSON request through --file or --stdin.")
    return None


_NATIVE_CREATE_TARGETS = {
    "auth.role.create": "role", "meta.schema.create": "schema", "meta.package.create": "package",
}


def _add_native_security(commands, root):
    for command, (_target, _writes, required) in SECURITY_OPERATIONS.items():
        group, name = command.split(".")
        if group != root:
            continue
        native = _make_parser(commands, name, command, help=f"{name.replace('-', ' ').capitalize()} via ODPS")
        native.add_argument("name", help="Exact Package or role name")
        native.add_argument("--project", required=True, help="Project that owns the Package or role")
        for field in required:
            choices = {"object_type": PACKAGE_OBJECT_TYPES, "privilege": TABLE_PRIVILEGES}.get(field)
            if command == "meta.package-add-object":
                choices = {"object_type": ("table",), "privilege": ("select",)}.get(field, choices)
            field_help = {
                "object_type": "Type of object to add or remove",
                "object_name": "Exact object name",
                "privilege": "Privilege to grant or revoke",
                "principal": "Exact user or role principal",
            }[field]
            native.add_argument(f"--{field.replace('_', '-')}", required=True, choices=choices, help=field_help)
        if "object_name" in required:
            native.add_argument("--schema", help="Exact schema, if the target project uses schemas")
        native.set_defaults(handler=_handle_native_security, resolved_command=command)


def _add_ops_write_commands(parent, group):
    resources = {group: parent}
    for command, operation in OPS_WRITES.items():
        if not command.startswith(group + "."):
            continue
        path, _, verb = command.rpartition(".")
        if path not in resources:
            resource = path.split(".", 1)[1]
            resource_parser = _make_parser(parent, resource, path, help=f"Manage {resource.replace('-', ' ')} resources")
            resources[path] = _add_required_subparsers(resource_parser, dest="ops_write_operation")
        _add_ops_write_leaf(resources[path], verb, command, operation)
    return resources
