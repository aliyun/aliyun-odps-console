"""Resource command registration and handlers."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser
from ..contracts.native_operations import (
    PACKAGE_OBJECT_TYPES,
    PROJECT_PROPERTY_VALUES,
    SECURITY_OPERATIONS,
    TABLE_PRIVILEGES,
)
from ..contracts.resource_writes import OPS_WRITES
from ..exceptions import ValidationError
from ..presentation.results import _emit_envelope
from .contracts import CommandContract, _manifest_effect
from .samples import OPS_REQUEST_EXAMPLES

if TYPE_CHECKING:
    from ..app import MaxCApp


def _add_ops_write_leaf(parent, verb, command, operation):
    from . import write_options

    leaf = _make_parser(parent, verb, command, help=f"{verb.replace('-', ' ').capitalize()} via {operation.action}")
    leaf.set_defaults(handler=_handle_ops_write, resolved_command=command, maxc_contract=CommandContract(write_opt_in=True))
    if command in _NATIVE_CREATE_TARGETS:
        leaf.add_argument("name", nargs="?", help="Required resource name")
    elif command == "meta.project.update-properties":
        leaf.add_argument("--key", choices=PROJECT_PROPERTY_VALUES, help="Project property odps.sql.validate.orderby.limit")
        leaf.add_argument("--value", choices=("true", "false"), help="New value for --key (true or false)")
    write_options.add_arguments(leaf, command)
    leaf.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    payload = leaf.add_mutually_exclusive_group()
    payload.add_argument("--request-json", help="Legacy typed JSON object instead of business arguments")
    payload.add_argument("--request-file", help="Legacy typed JSON file instead of business arguments")


def _handle_ops_write(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    from . import write_options

    command = args.resolved_command
    target = _NATIVE_CREATE_TARGETS.get(command)
    fields = write_options.values(args)
    property_pair = command == "meta.project.update-properties" and (args.key is not None or args.value is not None)
    if fields is None:
        if (target and args.name is not None) or property_pair:
            raise ValidationError("Do not combine --request-json or --request-file with business arguments.")
    elif target:
        if not args.name:
            raise ValidationError("Supply the resource name before --project.")
        if len(fields) == 1:
            envelope = app.native_create(command, target, fields["project_name"], args.name)
            _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
            return
        fields[target + "_name"] = args.name
    elif property_pair or command == "meta.project.update-description":
        project = fields.pop("project_name")
        if property_pair:
            if fields or args.key is None or args.value is None:
                raise ValidationError("Supply --key and --value together, without other project settings.")
            fields = {"key": args.key, "value": args.value}
        envelope = app.native_project(command, project, **fields)
        _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
        return
    request = write_options.request(command, fields) if fields is not None else None
    try:
        if request is not None:
            raw = json.dumps(request, ensure_ascii=False, separators=(",", ":")).encode()
        elif args.request_file:
            with Path(args.request_file).open("rb") as source:
                raw = source.read(96 * 1024 + 1)
        elif args.request_json is not None:
            raw = args.request_json.encode()
        else:
            raise ValueError("request missing")
        if len(raw) > 96 * 1024:
            raise ValueError("request too large")
        if request is None:
            request = json.loads(raw)
            if not isinstance(request, dict):
                raise ValueError("expected object")
            json.dumps(request, allow_nan=False)
    except (OSError, ValueError, RecursionError) as exc:
        if fields is not None:
            raise ValidationError("Keep the combined arguments within 96 KiB of UTF-8 data.") from exc
        raise ValidationError("Supply a single JSON object of at most 96 KiB.") from exc
    if fields is not None and command in {"quota.plan.create", "quota.plan.update"}:
        from ..workflows.operation_writes import complete_quota_plan

        request = complete_quota_plan(app.backend, command, request)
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
    if command == "auth.user-permissions":
        request_help += ('\nA single project and userName default to "detailLevel": "full". '
                         'Use "detailLevel": "summary" for a bounded sample. Do not mix this pair with principals.'
                         '\n\nBatch request for 1 to 100 exact project/user pairs before deduplication (default summary)\n'
                         + json.dumps({"principals": [example], "detailLevel": "summary"})
                         + "\nUse original user names. Retry only detailPrincipals with detailLevel full. "
                         "Missing fields remain unknown. Inspect complete and each item for failures.")
    if command == "storage.usage":
        request_help += ("\n\nExact table snapshot, preserving the requested schema\n"
                         + json.dumps({"scope": {"kind": "table", "project": "my_proj", "schema": "sales",
                                                 "name": "orders"}, "date": "20261217"})
                         + "\n\nRank tables by size across the project's current caller-visible schemas\n"
                         + json.dumps({"scope": {"kind": "project", "name": "my_proj"},
                                       "date": "20261217", "page": {"limit": 10}})
                         + "\nCheck coverage.complete and failedSchemas before using the ranking. "
                         "Pass nextCursor as page.cursor with unchanged scope, date and limit.")
    if command == "job.top":
        request_help += ("\nUse a window of at most 31 days. Above seven days, return the merged Top N "
                         "from seven-day windows without a cursor. For shorter windows, follow nextCursor "
                         "even on empty pages. Resource metrics of -1 are excluded and counted in "
                         "coverage.unavailableMetricRows. Total counts source jobs, including excluded rows.")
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
                         'Omit "types" and optionally set "statsType" to "STORAGE_TYPE" or "PROJECT".'
                         '\n\nCurrent account in this region for one day (yyyyMMdd in TIMEZONE)\n'
                         + json.dumps({"scope": {"kind": "principal"}, "date": "20261201",
                                       "metric": "size", "aggregation": "type"})
                         + '\nUse this scope only for an explicit account request. Keep the reported units. '
                         'The "$sum" row is the total.')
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
    from .detail_options import reject_unused

    reject_unused(args)
    command = args.resolved_command
    fields = SECURITY_OPERATIONS[command][2]
    options = {field: getattr(args, field) for field in fields}
    if not args.project or not args.name or any(value is None for value in options.values()):
        raise ValidationError("Supply the project, name and required object or principal.")
    if getattr(args, "schema", None) is not None:
        options["schema"] = args.schema
    envelope = app.native_security(command, args.project, args.name, **options)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _read_request(app, args):
    from . import detail_options, query_options

    request = _structured_request(args)
    if args.resolved_command == "auth.check-table-acl":
        if request is not None:
            if args.project or args.object_name or args.schema or args.acl_action or args.type != "Table":
                raise ValidationError("Use either --file/--stdin or command-line scope flags.")
            return request
        action = (args.acl_action or "").lower()
        if not args.object_name or not args.project or args.type != "Table" or action not in {"select", "describe"}:
            raise ValidationError("Use --project, --table and --operation Select or Describe for a control-plane check.")
        request = {"table": args.object_name, "project": args.project, "action": action}
        if args.schema:
            request["schema"] = args.schema
        return request
    if getattr(args, "detail_views", None):
        detail = detail_options.build(args, request)
        if detail is not None:
            return detail
    if request is not None:
        scope = {"project", "name", "parent", "sections", "instance", "object_name", "key"}
        if any((key in scope or key.startswith("op_")) and value is not None for key, value in vars(args).items()):
            raise ValidationError("Use either --file/--stdin or command-line scope flags.")
        return request
    default_project = getattr(getattr(app, "config", None), "default_project", None)
    request = query_options.build(args, default_project=default_project)
    if request is None:
        raise ValidationError("Check the required arguments and available views with -h.")
    return request


def _handle_ops(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    command = args.resolved_command
    operation = args.operation
    request = _read_request(app, args)
    if command == "job.evidence" and request.get("sections") == ["rules"]:
        operation = "job_rule_check"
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
    if getattr(args, "start_if_missing", False):
        envelope = app.ops_write("storage.estimate", request)
    else:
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


class _ExactSecurityArgument(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if getattr(namespace, self.dest, None) is not None:
            raise argparse.ArgumentError(self, f"Supply {option_string} exactly once.")
        setattr(namespace, self.dest, values)


def _handle_security_command(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    from ..workflows.security_command import single_security_command

    statement = single_security_command(args.security_command)
    envelope = app.native_security("auth.execute", args.project, None, statement=statement)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _add_native_security(commands, root):
    if root == "auth":
        execute = _make_parser(commands, "execute", "auth.execute",
                               help="Submit one MaxCompute security command to the project authorization service")
        execute.add_argument("--project", required=True, action=_ExactSecurityArgument,
                             help="Exact project where the command will run")
        execute.add_argument("--command", dest="security_command", required=True, action=_ExactSecurityArgument,
                             metavar="COMMAND",
                             help="One quoted security command. Confirm the exact text and project before execution.")
        execute.set_defaults(
            handler=_handle_security_command, resolved_command="auth.execute",
            maxc_contract=CommandContract(
                write_opt_in=True,
                effects=lambda: [_manifest_effect("remote", "data_mutation", "odps_security_command",
                                                  agent_allowed=False, confirmation="exact project and security command")],
            ),
        )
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
                "principal": "Exact ODPS principal. Quote 'ALIYUN$account' or 'RAM$account:user' literally",
            }[field]
            fixed = choices[0] if choices and len(choices) == 1 else None
            native.add_argument(f"--{field.replace('_', '-')}", required=fixed is None, default=fixed,
                                choices=choices, help=field_help)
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
