"""DataWorks query and development commands."""

from dataclasses import fields

from ..contracts.dataworks import DataWorksQuery
from ..presentation.results import _emit_envelope
from .contracts import CommandContract, _manifest_condition, _manifest_effect
from .dw_inspect import register_reads, register_table_reads
from .registry import _add_required_subparsers, _make_parser, positive_int


def _read(parser, command, *, paged=True):
    if paged:
        parser.add_argument("--limit", type=positive_int, default=10, help="Records per page (1-100)")
        parser.add_argument("--cursor", help="Continuation from the same request and page size")
    parser.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    target = command.replace(".", "_").replace("-", "_")
    parser.set_defaults(handler=_handle, maxc_contract=CommandContract(
        effects=lambda: [_manifest_effect("remote", "read", target)],
    ))
    return parser


def _workspace(parser):
    parser.add_argument("--workspace-id", required=True, type=positive_int,
                        help="Numeric DataWorks workspace ID, distinct from a MaxCompute project name")


def _direction(parser):
    parser.add_argument("--direction", required=True, choices=("up", "down"), help="Upstream or downstream")


def _children(parent, group):
    parser = _make_parser(parent, group, "dataworks." + group, help="DataWorks " + group)
    children = _add_required_subparsers(parser, dest="dataworks_command")

    register_reads(children, group)
    return children


def _group(parent, group):
    children = _children(parent, group)

    def register_read(name, description, *, paged=True):
        command = f"dataworks.{group}.{name}"
        return _read(_make_parser(children, name, command, help=description, description=description), command, paged=paged)

    return register_read


def register(subparsers):
    root = _make_parser(subparsers, "dataworks", "dataworks", help="Read DataWorks metadata and run status")
    children = _add_required_subparsers(root, dest="dataworks_group")

    from .dw_authoring import register_authoring

    for group in ("node", "sync", "deployment"):
        register_authoring(_children(children, group), group)
    for group in ("workflow", "function", "resource", "datasource"):
        _children(children, group)
    register_table_reads(_children(children, "table"), "dataworks.table")
    column = _read(_make_parser(children, "column-lineage", "dataworks.column-lineage",
                                help="Read upstream or downstream DataWorks column lineage."),
                   "dataworks.column-lineage")
    field = _group(children, "column")("lineage", "Read upstream or downstream DataWorks column lineage.")
    for parser in (column, field):
        parser.add_argument("--column-guid", required=True, help="Exact ODPS column GUID from DataWorks")
        _direction(parser)

    workspace = _group(children, "workspace")
    spaces = workspace("list", "List a member's workspaces internally or tenant workspaces on public cloud.")
    spaces.description = "Use --tenant on public cloud or --member-id with the exact internal member ID internally."
    spaces.add_argument("--member-id", help="Internal member base ID, preserving WB and leading zeros")
    spaces.add_argument("--tenant", action="store_true", help="Explicitly request public tenant scope")
    _workspace(workspace("get", "Read one DataWorks workspace without application keys.", paged=False))

    task = _group(children, "task")
    tasks = task("list", "Find scheduled tasks in one workspace and environment.")
    tasks.add_argument("--name", help="Task name filter")
    instance = _group(children, "instance")
    instances = instance("list", "Find existing task instances for one business date.")
    for parser in (tasks, instances):
        _workspace(parser)
        parser.add_argument("--env", choices=("Prod", "Dev"), required=True, help="DataWorks environment")
    instances.add_argument("--biz-date", required=True, help="YYYY-MM-DD at UTC+08:00 midnight or Unix milliseconds")
    instances.add_argument("--task-id", type=positive_int, help="DataWorks task ID")
    instances.add_argument("--status", help="Instance state", choices=("NotRun", "Running", "Failure", "Success", "WaitTime", "WaitResource"))
    detail = instance("get", "Read the status and timing of one DataWorks task instance.", paged=False)
    dependencies = instance("dependencies", "Inspect direct upstream or downstream task instances.")
    _direction(dependencies)
    for parser in (detail, dependencies):
        parser.add_argument("--instance-id", type=positive_int, required=True, help="DataWorks task instance ID")

    for name, help_text in (
        ("trace", "Trace one DataWorks instance, its dependencies and scheduling waits."),
        ("compare", "Compare two DataWorks cycles or two offline trace JSON snapshots."),
    ):
        parser = instance(name, help_text, paged=False)
        target = parser.add_mutually_exclusive_group(required=True)
        target.add_argument("--instance-id", type=positive_int, help="DataWorks task instance ID")
        target.add_argument("--from-job", help="MaxCompute instance ID (requires --project and source XML access)")
        parser.add_argument("--project", help="MaxCompute project owning --from-job")
        if name == "compare":
            target.add_argument("--current-file", help="Current trace --json file (offline)")
            reference = parser.add_mutually_exclusive_group()
            reference.add_argument("--reference-file", help="Reference trace --json file (offline)")
            reference.add_argument("--reference-dw-instance-id", type=positive_int, help="Reference DataWorks instance")
            reference.add_argument("--reference-biz-date", help="Reference business date YYYY-MM-DD (default: automatic)")
            parser.add_argument("--report-dir", help="New directory for Markdown, JSON and optional SVG")
        parser.set_defaults(handler=_timeline, maxc_contract=_timeline_contract(name))

    quality = _group(children, "quality")
    scans = quality("scans", "List existing data quality scans in a workspace.")
    _workspace(scans)
    scans.add_argument("--table", help="Table name filter, not proof of an exact match")
    runs = quality("runs", "List existing quality runs without starting a scan.")
    _workspace(runs)
    runs.add_argument("--scan-id", type=positive_int, help="Limit results to one existing scan")
    runs.add_argument("--status", help="Quality run state", choices=("Error", "Fail", "Kill", "Pass", "Running", "Warn"))
    run = quality("get", "Read a quality run and rule statuses without samples or rule code.", paged=False)
    run.add_argument("--run-id", type=positive_int, required=True, help="Quality run ID, distinct from scan ID")


def _handle(app, args, stdout):
    query = DataWorksQuery(**{f.name: getattr(args, f.name) for f in fields(DataWorksQuery) if hasattr(args, f.name)})
    envelope = app.dataworks_read(args.resolved_command, query)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _timeline_contract(name):
    compare = name == "compare"
    online = _manifest_condition("current_file", present=False) if compare else None

    def effects():
        reads = [
            _manifest_effect("remote", "read", "dataworks_instance_" + name, when=online),
            _manifest_effect("remote", "read", "maxcompute_job_source",
                             when=_manifest_condition("from_job", present=True)),
        ]
        if compare:
            reads.extend([
                _manifest_effect("local", "read", "trace_files", when=_manifest_condition("current_file", present=True)),
                _manifest_effect("local", "create", "comparison_report", when=_manifest_condition("report_dir", present=True)),
            ])
        return reads

    def requirements():
        rule = {"when": online, "mode": "required", "reason": "Online instance reads require DataWorks access."}
        return {key: {"mode": "conditional", "rules": [rule], "otherwise": "none"}
                for key in ("network", "credentials")}

    return CommandContract(effects=effects, requirements=requirements if compare else None)


def _timeline(app, args, stdout):
    from ..presentation.instance_report import emit_timeline
    from ..workflows.instance_trace import timeline

    result, chart = timeline(app, args.resolved_command, instance_id=args.instance_id,
                             from_job=args.from_job, project=args.project,
                             current_file=getattr(args, "current_file", None),
                             reference_file=getattr(args, "reference_file", None),
                             reference_id=getattr(args, "reference_dw_instance_id", None),
                             reference_date=getattr(args, "reference_biz_date", None),
                             report_dir=getattr(args, "report_dir", None))
    emit_timeline(result, chart, args, stdout, cwd=app.cwd)
    app.log(args.resolved_command, result.status, {"region": result.metadata.get("region")})
