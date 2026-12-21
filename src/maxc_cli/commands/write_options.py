"""Business arguments for the closed set of resource writes.

Only fields registered for the selected command can enter a request. The normal
write workflow still performs schema, confirmation, scope and provider checks.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..contracts.resource_writes import OPS_WRITES
from ..exceptions import ValidationError
from .registry import nonneg_int


@dataclass(frozen=True)
class Field:
    flag: str
    help: str
    key: str = ""
    required: bool = False
    choices: tuple = ()
    repeat: bool = False
    switch: bool = False
    nargs: int | str | None = None
    integer: bool = False
    metavar: str = ""

    @property
    def dest(self):
        return self.key or self.flag.replace("-", "_")

    def register(self, parser):
        help_text = self.help
        kwargs = {}
        if self.required:
            help_text = "Required. " + help_text
        if self.choices:
            kwargs["choices"] = self.choices
            help_text += " (" + ", ".join(self.choices) + ")"
        if self.repeat:
            kwargs["action"] = "append"
            help_text += ". Repeat for more entries"
        if self.switch:
            kwargs["action"] = "store_true"
        if self.integer:
            kwargs["type"] = nonneg_int
        if self.nargs:
            kwargs["nargs"] = self.nargs
        if self.metavar:
            kwargs["metavar"] = self.metavar
        elif self.choices == _BOOL:
            kwargs["metavar"] = "BOOL"
        elif self.integer:
            kwargs["metavar"] = "N"
        action = parser.add_argument("--" + self.flag, dest=self.dest, help=help_text, default=None, **kwargs)
        action.business_required = self.required


_BOOL = ("true", "false")
_PROJECT = Field("project", "Exact project name", "project_name", required=True)
_ROLE = Field("role", "Role name", "role_name", required=True)
_QUOTA = Field("quota", "Quota nickname", "quota_nickname", required=True)
_PLAN = Field("plan", "Plan name", "plan_name", required=True)
_RULE = Field("rule", "Routing rule name", "rule_name", required=True)
_LINK = Field("link", "Network link name", "network_link_name", required=True)
_TASK = Field("task-id", "Exact MaxAgent-Ops task ID from schedule maxagent list", required=True)
_CONFIRM_TASK = Field("confirm-task-id", "Repeat the exact --task-id", required=True)
_CONFIRM_PROJECT = Field("confirm-project", "Repeat the exact --project", "confirm_project_name", required=True)
_SETTINGS = (
    Field("timezone", "Project time zone, e.g. Asia/Shanghai"),
    Field("retention-days", "Time travel retention in days (0 to 36500)", integer=True),
    Field("allow-full-scan", "Permit full table scans", choices=_BOOL),
    Field("type-system", "SQL type system", choices=("1", "2", "hive")),
    Field("enable-decimal-2", "Enable Decimal 2", choices=_BOOL),
    Field("sql-metering-max", "SQL metering upper limit"),
    Field("tunnel-quota", "Tunnel Quota nickname"),
    Field("enable-tunnel-quota-route", "Enable Tunnel Quota routing", choices=_BOOL),
    Field("fdc-quota", "FDC Quota nickname"),
    Field("enable-tiered-storage", "Enable tiered storage", choices=_BOOL),
)
_SECURITY = (
    Field("using-acl", "Check access by ACL", choices=_BOOL),
    Field("using-policy", "Check access by policy", choices=_BOOL),
    Field("object-creator-has-access-permission", "Allow creators to access objects", choices=_BOOL),
    Field("object-creator-has-grant-permission", "Allow creators to grant privileges", choices=_BOOL),
    Field("label-security", "Enable label security", choices=_BOOL),
    Field("enable-download-privilege", "Enforce download privileges", choices=_BOOL),
    Field("enable-namespace-privilege", "Enable namespace privileges", choices=_BOOL),
    Field("project-protection-enabled", "Enable project protection. Replaces existing exceptions", choices=_BOOL),
    Field("enable-tenant-resource-access-control", "Enable tenant resource access control", choices=_BOOL),
    Field("enable-ram-resource-access-control", "Only disabling RAM access control is supported", choices=("false",)),
)
_GRANT = Field("grant", "Grant privileges, e.g. table sales.orders Select,Describe", repeat=True, nargs=3,
               metavar="TYPE [SCHEMA.]NAME PRIVILEGES")
_ADD_RESOURCE = Field("add-resource", "Add a resource, e.g. table orders Select,Describe",
                      repeat=True, nargs="+", metavar="TYPE [SCHEMA.]NAME [PRIVILEGES]")
_LIFECYCLE = tuple(
    Field(f"{tier}-after-{event}", f"Move to {tier} after more than N days since last {event.replace('-', ' ')}",
          integer=True)
    for tier in ("longterm", "low-frequency")
    for event in ("modification", "access", "tier-modification")
)
_PLAN_FIELDS = (
    _QUOTA, _PLAN,
    Field("quota-type", "Require this parent Quota type, e.g. FUXI_OFFLINE", "type"),
    Field("quota-id", "Require this parent Quota ID", "id"),
    Field("version", "Require this parent Quota version"),
    Field("min-cu", "Minimum compute units (>= 0)", integer=True),
    Field("max-cu", "Maximum compute units (>= minimum)", integer=True),
    Field("adhoc-cu", "Ad hoc compute units (>= 0)", integer=True),
    Field("child", "Existing child allocation, e.g. etl FUXI_OFFLINE 0 10", repeat=True, nargs=4,
          metavar="NICKNAME TYPE MIN_CU MAX_CU"),
)
_RULE_FIELDS = (
    _QUOTA, _RULE,
    Field("mode", "Routing mode, e.g. NORMAL. Check existing modes with quota routing-rule list", required=True),
    Field("project", "Match this project", "project_names", repeat=True),
    Field("user", "Match this user", "user_list", repeat=True),
    Field("product-id", "Match this product ID", "product_id_list", repeat=True),
    Field("job-type", "Match this job type", "type_list", repeat=True),
    Field("priority-range", "Match two non-negative integer priorities", nargs=2, integer=True, metavar="LOW HIGH"),
)
_TASK_FIELDS = (
    Field("task-name", "Task name (up to 256 UTF-8 bytes)"),
    Field("trigger-time", "Quoted six-field cron expression, e.g. '0 0 9 * * ?' for 09:00 daily"),
    Field("task-content", "Quoted task instructions (up to 65536 UTF-8 bytes)"),
    Field("status", "Scheduling status", choices=("enable", "disable")),
    Field("template-id", "MaxAgent task template ID"),
    Field("push-type", "Notification type"),
)
_FIELDS = {
    "meta.project.create": (
        _PROJECT, Field("default-quota", "Default Quota nickname", required=True),
        Field("description", "Project description", "comment"), Field("product-type", "Project product type"),
        *_SETTINGS,
    ),
    "meta.project.update-description": (_PROJECT, Field("description", "New description (up to 1024 UTF-8 bytes)",
                                                        required=True)),
    "meta.project.update-properties": (_PROJECT, *_SETTINGS),
    "meta.project.set-default-quota": (_PROJECT, _QUOTA),
    "meta.project.set-status": (_PROJECT, Field("status", "New project status", required=True,
                                                choices=("available", "frozen"))),
    "meta.project.update-security": (_PROJECT, *_SECURITY),
    "meta.project.set-ip-whitelist": (
        _PROJECT, Field("ip", "Public IP or exact CIDR", "ip_list", repeat=True),
        Field("vpc-ip", "VPC IP or exact CIDR", "vpc_ip_list", repeat=True),
        Field("clear-ip", "Remove all public allowlist entries", switch=True),
        Field("clear-vpc-ip", "Remove all VPC allowlist entries", switch=True),
        Field("acknowledge-wide-public-cidr-risk", "Accept risk for a public /16 or wider", switch=True),
    ),
    "meta.project.set-outbound-address": (
        _PROJECT, Field("old-address", "Current outbound host:port", "old_address_list", repeat=True),
        Field("from-empty", "Confirm there are currently no outbound addresses", switch=True),
        Field("new-address", "Desired outbound host:port", "new_address_list", repeat=True),
        Field("clear", "Remove all current outbound addresses", switch=True),
    ),
    "meta.project.set-trusted-projects": (
        _PROJECT, Field("add-project", "Project to trust", "add_project_names", repeat=True),
        Field("remove-project", "Project to stop trusting", "remove_project_names", repeat=True),
    ),
    "meta.project.update-tenant-role": (
        _PROJECT, _ROLE, Field("action", "Tenant role binding", required=True, choices=("enable", "disable")),
    ),
    "auth.role.create": (_PROJECT, Field("role-type", "Type of role", choices=("admin", "resource")), _GRANT),
    "auth.role.update": (
        _PROJECT, _ROLE, _GRANT,
        Field("revoke", "Revoke privileges", repeat=True, nargs=3, metavar="TYPE [SCHEMA.]NAME PRIVILEGES"),
        Field("clear-policy", "Remove the role policy", switch=True),
    ),
    "auth.role.update-members": (
        _PROJECT, _ROLE, Field("add-user", "User to grant this role", "add_user_names", repeat=True),
        Field("remove-user", "User to revoke this role from", "remove_user_names", repeat=True),
    ),
    "meta.package.create": (
        _PROJECT, _ADD_RESOURCE, Field("install", "Install SOURCE_PROJECT.PACKAGE without --add-resource",
                                      "is_install", switch=True),
    ),
    "meta.package.update": (
        _PROJECT, Field("package", "Target package name", "package_name", required=True),
        Field("allow-project", "Allow PROJECT or PROJECT:LABEL to install (numeric label)", repeat=True),
        Field("disallow-project", "Revoke permission for PROJECT to install", repeat=True),
        _ADD_RESOURCE, Field("remove-resource", "Remove a resource", repeat=True, nargs=2, metavar="TYPE [SCHEMA.]NAME"),
    ),
    "meta.schema.create": (_PROJECT, Field("comment", "Schema comment")),
    "meta.table.update-lifecycle": (
        _PROJECT, Field("table", "Exact table name", "table_name", required=True),
        Field("schema", "Schema name", "schema_name"), *_LIFECYCLE,
    ),
    "meta.table.set-storage-tier": (
        _PROJECT, Field("table", "Exact table name", "table_name", required=True, repeat=True),
        Field("schema", "Common schema for all tables", "schema_name"),
        Field("partition", "Common partition, e.g. 'ds=20261201,region=cn'", "partition_spec"),
        Field("tier", "New storage tier", "storage_tier", required=True, choices=("standard", "lowfrequency", "longterm")),
    ),
    "meta.replication.create": (
        _PROJECT, Field("backup-region", "Destination region ID", required=True),
        Field("acknowledge-cost-and-replication", "Accept replication and its cost", required=True, switch=True),
    ),
    "meta.replication.delete": (_PROJECT, _CONFIRM_PROJECT),
    "meta.disaster-recovery.create": (
        _PROJECT, Field("acknowledge-resource-change", "Accept resource changes", required=True, switch=True),
    ),
    "meta.disaster-recovery.delete": (_PROJECT, _CONFIRM_PROJECT),
    "meta.network-link.create": (
        _LINK, Field("vpc-id", "VPC ID", required=True), Field("vswitch-id", "vSwitch ID", required=True),
        Field("security-group-id", "Security group ID", required=True),
    ),
    "meta.network-link.delete": (
        _LINK, Field("confirm-link", "Repeat the exact --link", "confirm_network_link_name", required=True),
    ),
    "quota.plan.create": _PLAN_FIELDS,
    "quota.plan.update": _PLAN_FIELDS,
    "quota.plan.delete": (_QUOTA, _PLAN, Field("confirm-plan", "Repeat the exact --plan", "confirm_plan_name",
                                               required=True)),
    "quota.routing-rule.create": _RULE_FIELDS,
    "quota.routing-rule.update": _RULE_FIELDS,
    "quota.routing-rule.delete": (_QUOTA, _RULE, Field("confirm-rule", "Repeat the exact --rule",
                                                      "confirm_rule_name", required=True)),
    "quota.schedule.update": (
        _QUOTA, Field("daily", "Daily switch (24-hour clock, zone offset 0 to 12)", repeat=True,
                      nargs=3, metavar="HH:MM UTC±H PLAN"),
        Field("once", "Switch to PLAN once"), Field("clear", "Remove all scheduled switches", switch=True),
    ),
    "quota.sub-quota.batch-update": (
        _QUOTA, Field("create", "Create a child Quota", repeat=True, nargs=4, metavar="NICKNAME TYPE MIN_CU MAX_CU"),
        Field("update", "Change a child allocation", repeat=True, nargs=4, metavar="NICKNAME TYPE MIN_CU MAX_CU"),
        Field("delete", "Exact child nickname to delete", repeat=True),
    ),
    "schedule.create": _TASK_FIELDS,
    "schedule.update": (_TASK, *_TASK_FIELDS),
    "schedule.trigger": (_TASK, _CONFIRM_TASK),
    "schedule.delete": (_TASK, _CONFIRM_TASK),
}


_EXAMPLES = {
    "meta.project.create": "--project my_proj --default-quota analytics",
    "meta.project.update-description": "--project my_proj --description 'Daily sales reports'",
    "meta.project.update-properties": "--project my_proj --key odps.sql.validate.orderby.limit --value true",
    "meta.project.set-default-quota": "--project my_proj --quota analytics",
    "meta.project.set-status": "--project my_proj --status available",
    "meta.project.update-security": "--project my_proj --using-acl true",
    "meta.project.set-ip-whitelist": "--project my_proj --ip 192.0.2.10 --vpc-ip 10.1.0.0/24",
    "meta.project.set-outbound-address": "--project my_proj --from-empty --new-address www.aliyun.com:443",
    "meta.project.set-trusted-projects": "--project my_proj --add-project sales",
    "meta.project.update-tenant-role": "--project my_proj --role analysts --action enable",
    "auth.role.create": "analysts --project my_proj",
    "auth.role.update": "--project my_proj --role analysts --grant table orders Select,Describe",
    "auth.role.update-members": "--project my_proj --role analysts --add-user 'RAM$1001:alice'",
    "meta.package.create": "sales_pkg --project my_proj",
    "meta.package.update": "--project my_proj --package sales_pkg --allow-project reporting",
    "meta.schema.create": "sales --project my_proj",
    "meta.table.update-lifecycle": "--project my_proj --table orders --longterm-after-modification 90",
    "meta.table.set-storage-tier": "--project my_proj --table orders --tier lowfrequency",
    "meta.replication.create": "--project my_proj --backup-region cn-shanghai --acknowledge-cost-and-replication",
    "meta.replication.delete": "--project my_proj --confirm-project my_proj",
    "meta.disaster-recovery.create": "--project my_proj --acknowledge-resource-change",
    "meta.disaster-recovery.delete": "--project my_proj --confirm-project my_proj",
    "meta.network-link.create": "--link sales --vpc-id vpc-abc --vswitch-id vsw-abc --security-group-id sg-abc",
    "meta.network-link.delete": "--link sales --confirm-link sales",
    "quota.plan.create": "--quota analytics --plan day --min-cu 0 --max-cu 10",
    "quota.plan.update": "--quota analytics --plan day --min-cu 0 --max-cu 20",
    "quota.plan.delete": "--quota analytics --plan day --confirm-plan day",
    "quota.routing-rule.create": "--quota 'parent#analytics' --rule reporting --mode NORMAL --project my_proj --job-type SQL",
    "quota.routing-rule.update": "--quota 'parent#analytics' --rule reporting --mode NORMAL --project sales --job-type SQL",
    "quota.routing-rule.delete": "--quota 'parent#analytics' --rule reporting --confirm-rule reporting",
    "quota.schedule.update": "--quota analytics --daily 08:00 UTC+8 day --daily 20:00 UTC+8 night",
    "quota.sub-quota.batch-update": "--quota analytics --create etl FUXI_OFFLINE 0 10",
    "schedule.create": "--task-name daily --trigger-time '0 0 9 * * ?' --task-content 'SELECT 1' --status disable",
    "schedule.update": "--task-id task_123 --status disable",
    "schedule.trigger": "--task-id task_123 --confirm-task-id task_123",
    "schedule.delete": "--task-id task_123 --confirm-task-id task_123",
}

_ROLE_TYPES = ("table", "resource", "function", "package", "project", "instance")
_PACKAGE_TYPES = ("table", "resource", "function")
_ROLE_HELP = "Use one of these object types — " + ", ".join(_ROLE_TYPES) + ". Use comma-separated privileges."
_PACKAGE_HELP = "Use one of these resource types — " + ", ".join(_PACKAGE_TYPES) + ". Use comma-separated privileges."
_NOTES = {
    "meta.project.update-properties": "Use --key with --value, or set one or more named settings such as --allow-full-scan false.",
    "meta.project.set-ip-whitelist": "Use --ip or --vpc-ip to replace a list (up to 256). Keep your own address in scope.\n"
                                     "To empty a list use --clear-ip or --clear-vpc-ip. Clearing both may remove access restrictions.\n"
                                     "Omitted lists are unchanged.\n"
                                     "Use unique addresses or aligned networks. A /0 network is prohibited.",
    "meta.project.set-outbound-address": "Check network project egress list first. Supply --old-address or --from-empty,\n"
                                         "then --new-address or --clear. Repeat each address flag for the complete list (up to 200).\n"
                                         "To remove the last address, use --old-address www.aliyun.com:443 --clear.",
    "meta.project.set-trusted-projects": "Add or remove at least one project. List each project once (up to 100 per list).",
    "meta.project.update-security": "Set at least one security option. Omitted options are unchanged.",
    "auth.role.create": _ROLE_HELP,
    "auth.role.update": "Use --grant, --revoke or --clear-policy. " + _ROLE_HELP,
    "auth.role.update-members": "Add or remove at least one user. Quote names containing $. List each user once.\n"
                                "Granting a role can also add the user to the project.",
    "meta.package.create": _PACKAGE_HELP,
    "meta.package.update": "Specify at least one project or resource change. " + _PACKAGE_HELP,
    "meta.schema.create": "Requires a project with the three-tier schema model enabled.",
    "meta.table.update-lifecycle": "Supply at least one age threshold in whole days (0 to 2147483647).",
    "meta.table.set-storage-tier": "Apply one tier to up to 200 tables. Without --partition, change each whole table.",
    "meta.network-link.create": "Creates a PASSTHROUGH network link in the configured region.",
    "quota.plan.create": "Named arguments copy the Default plan, then apply your allocation changes.\n"
                         "Inspect it first with maxc quota plan get --quota analytics --plan Default.\n"
                         "Omitted settings and children stay unchanged. Creating a plan does not activate it.\n"
                         "Choose a new name and a distinct allocation. Compare with quota plan list before creating.",
    "quota.plan.update": "Named arguments read the selected plan and replace only the allocations you specify.\n"
                         "Inspect it first with maxc quota plan get --quota analytics --plan day.\n"
                         "Omitted settings and children stay unchanged. Updating a plan does not activate it.",
    "quota.routing-rule.create": "Use --quota with a Quota path, e.g. 'parent#child'. Supply the matching conditions.",
    "quota.routing-rule.update": "Replace the rule. Include all conditions to keep. Use the exact Quota path.",
    "quota.routing-rule.delete": "Use --quota with the exact Quota path, e.g. 'parent#child'.",
    "quota.schedule.update": "Replace the whole schedule. Include every daily switch to keep, and at most one --once.\n"
                             "Use --clear alone to remove the schedule. Duplicate triggers are rejected.",
    "quota.sub-quota.batch-update": "Use --create, --update or --delete. Each child may appear once (up to 1000 children).\n"
                                    "Use the child's Quota type and whole CU values with 0 <= minimum <= maximum.\n"
                                    "New children start with zero minimum, maximum and reserved elastic CU.",
    "schedule.create": "Set at least one task field. The example creates a MaxAgent-Ops task with automatic runs disabled.",
    "schedule.update": "Set at least one task field in addition to --task-id.",
    "schedule.trigger": "Run the selected MaxAgent-Ops task immediately. This can incur charges.",
}


def configure(parser, public_path):
    command = parser.get_default("resolved_command")
    if command not in OPS_WRITES:
        return
    sections = [f"Example\n  {parser.prog} {_EXAMPLES[command]} --allow-write --json"]
    if command in _NOTES:
        sections.append(_NOTES[command])
    sections.append("Use --allow-write only after checking the target and changes. Read back the result.\n"
                    "For legacy clients, --request-json and --request-file each take a single object (up to 96 KiB).\n"
                    "Use one of them alone in place of business arguments. Inspect the legacy schema offline with\n"
                    f"  maxc agent manifest --command {public_path} --json")
    parser.epilog = "\n\n".join(sections)


def add_arguments(parser, command):
    for field in _FIELDS[command]:
        field.register(parser)


def api_selectors(command):
    """Options that switch a dual-path write from native ODPS to OpenAPI."""
    if command == "meta.project.update-description":
        return []
    return [field.dest for field in _FIELDS[command] if field is not _PROJECT]


def values(args):
    """Collect only this operation's declared options. Keep explicit false and zero."""
    fields = _FIELDS[args.resolved_command]
    data = {f.dest: getattr(args, f.dest) for f in fields if getattr(args, f.dest) is not None}
    if args.request_json is not None or args.request_file is not None:
        if data:
            raise ValidationError("Do not combine --request-json or --request-file with business arguments.")
        return None
    missing = ["--" + f.flag for f in fields if f.required and f.dest not in data]
    if missing:
        raise ValidationError("Supply " + ", ".join(missing) + ".")
    for field in fields:
        if field.dest in data and field.choices in (_BOOL, ("false",)):
            data[field.dest] = data[field.dest] == "true"
    return data


def _resources(entries, types):
    resources = {}
    for parts in entries:
        if len(parts) not in (2, 3) or parts[0] not in types:
            raise ValidationError("Use TYPE [SCHEMA.]NAME [PRIVILEGES] with type " + ", ".join(types) + ".")
        kind, name = parts[:2]
        schema, separator, name = name.rpartition(".")
        if not name or (separator and (not schema or "." in schema)):
            raise ValidationError("Supply NAME or SCHEMA.NAME for each resource.")
        item = {"name": name}
        if schema:
            item["schema_name"] = schema
        if len(parts) == 3:
            item["actions"] = parts[2].split(",")
        resources.setdefault(kind, []).append(item)
    return resources


def _package(data):
    for action, flag in (("add", "allow_project"), ("remove", "disallow_project")):
        change = {}
        if flag in data:
            projects = []
            for entry in data.pop(flag):
                project, sep, label = entry.partition(":")
                if sep and (action == "remove" or not label.isdigit()):
                    raise ValidationError("Only --allow-project supports a numeric label after PROJECT:LABEL.")
                projects.append({"project_name": project, **({"label": label} if sep else {})})
            change["allowed_project_list"] = projects
        key = action + "_resource"
        if key in data:
            change["resource_list"] = _resources(data.pop(key), _PACKAGE_TYPES)
        if change:
            data[action] = change


def _child(parts):
    nickname, kind, lower, upper = parts
    try:
        lower, upper = int(lower), int(upper)
        if not 0 <= lower <= upper:
            raise ValueError
    except ValueError as exc:
        raise ValidationError("Use NICKNAME TYPE MIN_CU MAX_CU with integers 0 <= MIN_CU <= MAX_CU.") from exc
    return {"nick_name": nickname, "type": kind, "parameter": {"min_cu": lower, "max_cu": upper}}


def _quota_request(command, data):
    quota = data.pop("quota_nickname")
    request = {"quota_nickname": quota}
    if command in {"quota.plan.create", "quota.plan.update"}:
        name = data.pop("plan_name")
        params = {key: data.pop(key) for key in ("min_cu", "max_cu", "adhoc_cu") if key in data}
        if params:
            data["parameter"] = params
        if "child" in data:
            children = [_child(parts) for parts in data.pop("child")]
            if len({child["nick_name"] for child in children}) != len(children):
                raise ValidationError("Specify each --child nickname once.")
            data["sub_quotas"] = children
        request["plan"] = {"name": name, "quota": {"nick_name": quota, **data}}
        if command.endswith(".update"):
            request["plan_name"] = name
    elif command in {"quota.routing-rule.create", "quota.routing-rule.update"}:
        name = data.pop("rule_name")
        request["rule"] = {"name": name, **data}
        if command.endswith(".update"):
            request["rule_name"] = name
    elif command == "quota.schedule.update":
        if data.get("clear") and len(data) != 1:
            raise ValidationError("Use --clear without --daily or --once.")
        request["schedules"] = [
            {"type": "daily", "condition": {"at": at}, "timezone": zone, "plan": name}
            for at, zone, name in data.get("daily", [])
        ]
        if "once" in data:
            request["schedules"].append({"type": "once", "plan": data["once"]})
    elif command == "quota.sub-quota.batch-update":
        request["actions"] = [
            {"action": action, "quota": {"nick_name": entry} if action == "delete" else _child(entry)}
            for action, entries in data.items() for entry in entries
        ]
        for item in request["actions"]:
            if item["action"] == "create":
                item["quota"]["parameter"].update(elastic_min_cu=0, elastic_max_cu=0, elastic_reserved_cu=0)
    return request


_NEEDS_CHANGE = {
    "meta.project.update-properties", "meta.project.update-security", "meta.project.set-ip-whitelist",
    "meta.project.set-trusted-projects", "auth.role.update", "auth.role.update-members", "meta.package.update",
    "quota.schedule.update", "quota.sub-quota.batch-update", "schedule.create", "schedule.update",
}


def request(command, data):
    """Map declared values into the same bounded, typed objects as legacy input."""
    if command in _NEEDS_CHANGE:
        changes = {f.dest for f in _FIELDS[command] if not f.required}
        changes.discard("acknowledge_wide_public_cidr_risk")
        if changes.isdisjoint(data):
            raise ValidationError("Supply a change. " + _NOTES[command])
    if command == "meta.project.set-ip-whitelist":
        for key, flag in (("ip_list", "clear_ip"), ("vpc_ip_list", "clear_vpc_ip")):
            if data.pop(flag, False):
                if key in data:
                    raise ValidationError("Choose entries or clear the same list, not both.")
                data[key] = []
    elif command == "meta.project.set-outbound-address":
        for key, empty in (("old_address_list", "from_empty"), ("new_address_list", "clear")):
            if (key in data) == bool(data.pop(empty, False)):
                raise ValidationError(_NOTES[command])
            data.setdefault(key, [])
        if not data["old_address_list"] and not data["new_address_list"]:
            raise ValidationError("Supply an address to add or remove.")
    elif command in {"meta.project.create", "meta.project.update-properties"}:
        settings = {f.dest: data.pop(f.dest) for f in _SETTINGS if f.dest in data}
        if settings:
            data["properties" if command.endswith(".create") else "settings"] = settings
    elif command in {"auth.role.create", "auth.role.update"}:
        if "grant" in data:
            key = "acl" if command.endswith(".create") else "grant_acl"
            data[key] = _resources(data.pop("grant"), _ROLE_TYPES)
        if "revoke" in data:
            data["revoke_acl"] = _resources(data.pop("revoke"), _ROLE_TYPES)
    elif command == "meta.package.create":
        if "add_resource" in data:
            if data.get("is_install"):
                raise ValidationError("Use --install without --add-resource.")
            data["resource_list"] = _resources(data.pop("add_resource"), _PACKAGE_TYPES)
    elif command == "meta.package.update":
        _package(data)
    elif command == "meta.table.update-lifecycle":
        levels = {}
        for field in _LIFECYCLE:
            if field.dest in data:
                tier, event = field.dest.split("_after_")
                key = f"days_after_last_{event}_greater_than"
                levels.setdefault("tier_to_" + tier, {})[key] = data.pop(field.dest)
        if not levels:
            raise ValidationError(_NOTES[command])
        data.update(levels)
    elif command == "meta.table.set-storage-tier":
        project = data.pop("project_name")
        tables = data.pop("table_name")
        return {"project_name": project, "items": [{"table_name": table, **data} for table in tables]}
    elif command.startswith("quota.") and not command.endswith(".delete"):
        return _quota_request(command, data)
    return data
