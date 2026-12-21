"""Expose exact source read keys as flags, using the same routes as read_details."""

from __future__ import annotations

import re

from ..contracts.detail_routes import SOURCES, route_fields
from ..exceptions import ValidationError

_NAMES = {
    "roleName": "role", "planName": "plan", "ruleName": "rule", "networkLinkName": "link",
    "schemaName": "schema", "nickname": "quota", "quotaNickName": "quota",
    "maxItem": "limit", "id": "recommendation-id", "isAccumulate": "accumulate",
    "ascOrder": "ascending", "partitionName": "partition", "displayTimezone": "timezone",
}
_BOOLEANS = {"sinceCreated", "isAccumulate", "ascOrder"}
_INTEGERS = {"limit", "maxItem", "recentDays", "dayToLowFrequency", "dayToLongTerm"}
_DATES = {"date", "beginDate", "endDate", "startDate", "from", "to", "createDate"}
_VALUES = {
    "project": "my_proj", "table": "orders", "schemaName": "default", "maxItem": "5",
    "backupRegion": "cn-shanghai", "quotaPath": "parent#child", "partitionName": "ds=20260101",
    "objectType": "table", "objectName": "orders", "roleName": "analyst", "nickname": "analytics",
    "dayToLowFrequency": "30", "dayToLongTerm": "90", "sinceCreated": "true", "isAccumulate": "false",
    "userId": "123456789", "accountId": "123456789",
}
_HELP = {
    "limit": "Rows per page, 1–100 (default 20)", "maxItem": "Preview row count, 1–100",
    "cursor": "Previous nextCursor with unchanged filters, view and limit",
    "quotaPath": "Quota hierarchy, e.g. parent#child", "nickname": "Exact Quota nickname",
    "quotaNickName": "Filter inventory by exact Quota nickname",
    "schemaName": "Exact schema name", "partitionName": "Exact partition, e.g. ds=20260101",
    "sinceCreated": "Include history since creation", "isAccumulate": "Accumulate values over time",
    "ascOrder": "Sort in ascending order", "displayTimezone": "Display time zone, e.g. Asia/Shanghai",
    "sourceProject": "Project that published the package", "projectLike": "Project name filter",
    "projectPrefix": "Project name prefix", "backupRegion": "Backup region ID, e.g. cn-shanghai",
    "recentDays": "Lookback in days, 1–3650", "dayToLowFrequency": "Days to infrequent access, 1–3650",
    "dayToLongTerm": "Days to long-term storage, 1–3650, greater than --day-to-low-frequency",
    "id": "Exact recommendation ID", "partitionPrefix": "Partition prefix, e.g. ds=2026",
    "pathType": "Source quota path type", "orderColumn": "Source column to sort by",
    "suggestType": "Storage recommendation type filter",
}
# Positionals shared with the default front-end command.
_POSITIONAL = {"roleName": "name", "packageName": "name", "table": "table_name"}
_NATIVE = {
    "project.list": "Lists accessible projects. Use --view inventory for quota filtering or a request file.\n"
                    "  maxc project list --limit 20",
    "tenant.settings.get": "Omit the key to list settings. Use --view raw for the full source response or a request file.\n"
                           "  maxc tenant settings get openStorage",
    "catalog.table.describe": "Describe a table by name. Only the default view accepts --full or --metadata-only.\n"
                              "  maxc catalog table describe orders --project my_proj",
    "permission.role.acl.get": "Supply the role, project and table. For --view object with --schema, use an unqualified table.\n"
                               "  maxc permission role acl get analyst --project my_proj --object-name orders",
    "permission.role.members.list": "Supply the role and project.\n  maxc permission role members list analyst --project my_proj",
    "permission.package.get": "Supply the package and project.\n  maxc permission package get sales --project my_proj",
}


def _flag(key):
    return "--" + _NAMES.get(key, re.sub(r"([A-Z])", r"-\1", key).lower())


def _choices(path, key):
    if key in _BOOLEANS:
        return ("true", "false")
    if key == "objectType":
        return ("table", "resource", "function", "package", "instance", "project")
    if key == "type" and path == "storage.compare":
        return ("size", "amount")
    if key == "type" and path == "optimize.materialized-view.auto.trend":
        return ("count", "savedCu", "savedCalculation", "savedTime", "costStorage", "savedBill")
    return None


def _sample(path, key):
    if key in _DATES:
        return "2026-01-02" if key in {"to", "endDate"} else "2026-01-01"
    return _VALUES.get(key, (_choices(path, key) or ["example"])[0])


def _register(parser, path, key):
    positional = _POSITIONAL.get(key)
    if positional and any(a.dest == positional and not a.option_strings for a in parser._actions):
        return positional, ""
    flag = _flag(key)
    existing = parser._option_string_actions.get(flag)
    if existing:
        return existing.dest, flag
    help_text = _HELP.get(key, "Exact " + flag[2:].replace("-", " "))
    if key in _DATES:
        help_text += " (YYYY-MM-DD)"
    action = parser.add_argument(
        flag, dest="detail_" + key, type=int if key in _INTEGERS else str,
        choices=_choices(path, key), help=help_text,
    )
    return action.dest, flag


def configure(parser, path):
    defaults = parser._defaults
    views = {None: (defaults, defaults.get("request_section")), **defaults.get("command_views", {})}
    routes = {}
    lines = []
    for view, (source, section) in views.items():
        route = SOURCES.get(source.get("operation"), {}).get(section)
        if not route:
            continue
        _, query, required, paging = route_fields(route)
        optional = [key for key in query if key not in required]
        if paging:
            optional.extend(("limit", "cursor"))
        arguments = {key: _register(parser, path, key) for key in required + optional}
        routes[view] = (required, arguments)
        parts = ["maxc", path.replace(".", " ")]
        if view and "--view" in parser._option_string_actions:
            parts.extend(["--view", view])
        for key in required:
            flag = arguments[key][1]
            if flag:
                parts.append(flag)
            parts.append(_sample(path, key))
        lines.append("  " + " ".join(parts))
        if optional:
            lines.append("    Optional: " + ", ".join(arguments[key][1] for key in optional))
    if not routes:
        return
    parser.set_defaults(detail_views=routes)
    # Required for all ordinary forms. View-specific requirements stay with the examples.
    selector = parser._option_string_actions.get("--view")
    if None in routes or (selector and selector.required):
        common = set.intersection(*(set(keys) for keys, _ in routes.values()))
        for key in common:
            flag = next(iter(routes.values()))[1][key][1]
            if flag:
                parser._option_string_actions[flag].business_required = True
    blocks = []
    if path in _NATIVE:
        blocks.append("Default\n" + _NATIVE[path])
        if path == "catalog.table.describe":
            blocks.append(parser.epilog.split("\n\nWithout --view", 1)[0])
    elif None not in routes and parser.epilog and "Available views:" not in parser.epilog:
        blocks.append(parser.epilog)
    if path == "storage.estimate":
        blocks.append("Read only by default. Requires a deployment with lookup-only support and "
                      "MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED=1. If unsupported, the read fails safely. "
                      "Only after approval, use --start-if-missing --allow-write to create a project estimate.")
    heading = "Examples (required inputs per view)" if any(routes) else "Example"
    blocks.append(heading + "\n" + "\n".join(lines))
    if path == "optimize.materialized-view.auto.get":
        blocks.append("Use a name from optimize materialized-view auto list --view project --project my_proj "
                      "--from 2026-01-01 --to 2026-01-02. Supply --schema for a view in a named schema. "
                      "For a manually created view use optimize materialized-view get.")
    if path == "project.properties.get":
        blocks.append("Omit --key for all properties. For one raw property:\n"
                      "  maxc project properties get --project my_proj --key odps.namespace.schema")

    parser.epilog = "\n\n".join(blocks)


def reject_unused(args):
    """Forbid silently dropping scope when switching between a native and a detail read."""
    routes = getattr(args, "detail_views", {})
    view = getattr(args, "command_view", None)
    selected = routes.get(view)
    if selected:
        allowed = {dest for dest, _ in selected[1].values()}
        for dest, value in vars(args).items():
            if dest in allowed or dest == "detail_views" or value is None:
                continue
            if dest.startswith(("op_", "detail_")) or (
                dest in {"project", "name", "schema", "object_name", "key", "full", "metadata_only", "batch_tables", "batch_projects", "batch_sections"} and value
            ):
                label = _flag(dest[7:]) if dest.startswith("detail_") else "--" + dest.removeprefix("op_").replace("_", "-")
                label = {"key": "setting key", "batch_tables": "--table", "batch_projects": "--target-project",
                         "batch_sections": "--section"}.get(dest, label)
                raise ValidationError(f"{label} is unavailable for this view. Check the selected view with -h.")
    else:
        for dest, value in vars(args).items():
            if dest.startswith("detail_") and dest != "detail_views" and value is not None:
                raise ValidationError(f"{_flag(dest[7:])} requires a matching --view. See -h for the available views.")


def build(args, request):
    reject_unused(args)
    view = getattr(args, "command_view", None)
    selected = getattr(args, "detail_views", {}).get(view)
    if not selected:
        return None
    required, arguments = selected
    result = {}
    for key, (dest, flag) in arguments.items():
        value = getattr(args, dest, None)
        if value is None:
            continue
        if request is not None:
            raise ValidationError(f"Use either --file/--stdin or {flag or dest}, not both.")
        if key in {"limit", "cursor"}:
            result.setdefault("page", {})[key] = value
        else:
            result[key] = (value == "true") if key in _BOOLEANS else value
    if request is not None:
        return request
    missing = [arguments[k][1] or arguments[k][0] for k in required if k not in result]
    if missing:
        raise ValidationError("Supply " + ", ".join(missing) + " for this command. See -h for an example.")
    return result
