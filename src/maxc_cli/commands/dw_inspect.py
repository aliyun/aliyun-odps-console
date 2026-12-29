"""Explicit, read-only code and development inspection commands."""

from argparse import ArgumentTypeError

from ..presentation.results import _emit_envelope
from .contracts import CommandContract, _manifest_condition, _manifest_effect
from .registry import _make_parser, positive_int

# Shared groups (task, instance, node, deployment) are owned by existing registrars.
_OPERATIONS = {
    "table": {"code": "Find the producers of a table and read the current production script."},
    "task": {
        "code": "Read the current production task script.",
        "dependencies": "List direct upstream or downstream production tasks.",
        "operations": "List production task operation history.",
    },
    "instance": {
        "code": "Read the script reported by an instance, without inferring final executed SQL.",
        "operations": "List instance operation history.",
    },
    "node": {
        "list": "List development nodes and their scheduling task IDs.",
        "dependencies": "List development node dependencies.",
        "code": "Read a development node script or a specified version snapshot.",
        "versions": "List saved, deployed or undeployed snapshots of one node.",
        "diff": "Compare two explicit snapshots of the same node.",
    },
    "workflow": {
        "list": "List workflow definitions.",
        "get": "Read workflow metadata without scripts.",
    },
    "deployment": {"list": "List publication runs without advancing stages."},
    "function": {"list": "List workspace functions.", "get": "Inspect function metadata."},
    "resource": {"list": "List workspace resources.", "get": "Inspect resource metadata."},
    "datasource": {"list": "List workspace data sources without connection settings."},
}


def _page_size(value):
    size = positive_int(value)
    if size > 100:
        raise ArgumentTypeError("Page size may not exceed 100.")
    return size


def _effects(path):
    result = [_manifest_effect("remote", "read", path.replace(".", "_"))]
    if path.endswith(".code"):
        result.append(
            _manifest_effect(
                "local",
                "create",
                "script_file",
                when=_manifest_condition("output_file", present=True),
            )
        )
    return result


def register_reads(children, group):
    for action, title in _OPERATIONS.get(group, {}).items():
        path = f"dataworks.{group}.{action}"
        parser = _make_parser(children, action, path, help=title, description=title)
        parser.set_defaults(
            handler=_run,
            maxc_contract=CommandContract(effects=lambda path=path: _effects(path)),
        )
        add = parser.add_argument
        add("--json", action="store_true", help="Emit the v2 JSON envelope")
        if action == "code":
            add(
                "--output-file",
                help="Save full UTF-8 script to a new private file instead of stdout",
            )
        if group == "table":
            add("table_name", nargs="?", help="MaxCompute table or project.table")
            add("--project", help="MaxCompute project")
            add(
                "--table-guid",
                help="Exact DataWorks ODPS table GUID, including schema when applicable",
            )
            add(
                "--start-date",
                help="First date YYYY-MM-DD (default last seven calendar days, UTC+08)",
            )
            add("--end-date", help="Last date YYYY-MM-DD, paired with --start-date")
            add("--task-id", type=positive_int, help="Choose a verified producer")
            add(
                "--node-id",
                type=positive_int,
                help="Verify a known development node against the selected production task",
            )
            add(
                "--resolve-node",
                action="store_true",
                help="Look for the matching development node unless --node-id is given",
            )
        else:
            if group not in ("task", "instance"):
                add(
                    "--workspace-id",
                    type=positive_int,
                    required=True,
                    help="DataWorks workspace ID",
                )
            if action != "list":
                add(f"--{group}-id", type=positive_int, required=True, help=f"DataWorks {group} ID")
        if action in ("list", "versions", "dependencies", "operations"):
            add("--page", type=positive_int, default=1, help="Page number starting at 1")
            add(
                "--limit",
                type=_page_size,
                default=10,
                help="Page size up to 100 (some public APIs require at least 10)",
            )
        if action == "operations":
            add("--date", help="Date YYYY-MM-DD (UTC+08), defaults to service current day")
        if group == "task" and action == "dependencies":
            add("--direction", required=True, choices=("up", "down"), help="Dependency direction")
        if group == "node" and action == "code":
            add(
                "--snapshot-id",
                help="Snapshot ID from node versions, defaults to current development script",
            )
        if action == "versions":
            add(
                "--type",
                choices=("Saved", "Deployed", "UnDeployed"),
                default="Deployed",
                help="Snapshot type",
            )
        if action == "diff":
            add("--from", dest="older", required=True, help="Base snapshot ID")
            add("--to", dest="newer", required=True, help="Target snapshot ID")


def _run(app, args, stdout):
    from ..workflows.dw_inspect import execute

    _emit_envelope(execute(app, args), args=args, stdout=stdout, default_format="json")


def register_table_reads(children, prefix):
    lineage = _make_parser(
        children,
        "lineage",
        prefix + ".lineage",
        help="Read one page of upstream or downstream tables from DataWorks.",
    )
    lineage.add_argument(
        "--direction",
        choices=("up", "down"),
        required=True,
        help="Read upstream or downstream tables",
    )
    outputs = _make_parser(
        children,
        "outputs",
        prefix + ".outputs",
        help="Read DataWorks table output history for a date range, without reading rows.",
    )
    outputs.add_argument("--start-date", required=True, help="Start date (YYYY-MM-DD)")
    outputs.add_argument("--end-date", required=True, help="End date (YYYY-MM-DD)")
    outputs.add_argument("--task-id", help="Filter by DataWorks scheduling task ID")
    for parser, target in (
        (lineage, "dataworks_table_lineage"),
        (outputs, "dataworks_table_outputs"),
    ):
        parser.add_argument(
            "table_name",
            nargs="?",
            metavar="[table_name]",
            help="Two-tier MaxCompute table name or project.table",
        )
        parser.add_argument("--project", help="MaxCompute project for the table name")
        parser.add_argument(
            "--table-guid",
            help="Exact ODPS table GUID from DataWorks, instead of a name and project",
        )
        parser.add_argument(
            "--limit", type=positive_int, default=10, help="Page size (1-100, default 10)"
        )
        parser.add_argument(
            "--cursor", help="Use the next_cursor from the same query, region and page size"
        )
        parser.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
        parser.set_defaults(
            handler=_handle_dataworks_table,
            maxc_contract=CommandContract(
                effects=lambda target=target: [_manifest_effect("remote", "read", target)],
            ),
        )


def _handle_dataworks_table(app, args, stdout) -> None:
    scope = dict(
        table=args.table_name,
        project=args.project,
        guid=args.table_guid,
        limit=args.limit,
        cursor=args.cursor,
    )
    if args.resolved_command.startswith("dataworks.table."):
        scope["command"] = args.resolved_command
    if hasattr(args, "direction"):
        envelope = app.table_lineage(direction=args.direction, **scope)
    else:
        envelope = app.table_outputs(
            start=args.start_date, end=args.end_date, task_id=args.task_id, **scope
        )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
