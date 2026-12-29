"""Public options for reads whose request shape is specific to a workflow."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from textwrap import wrap

from ..exceptions import ValidationError


@dataclass(frozen=True)
class Flag:
    name: str
    help: str
    field: str = ""
    choices: tuple = ()
    required: bool = False
    repeat: int = 0
    maximum: int = 0
    switch: bool = False

    def register(self, parser):
        required = "Required without --view. " if parser.get_default("command_views") else "Required. "
        text = (required if self.required else "") + self.help
        if len(self.choices) > 1:
            text += " Choices: " + ", ".join(self.choices) + "."
        if self.repeat:
            text += f" Repeat for up to {self.repeat} distinct values."
        if self.maximum:
            text += f" Range: 1 to {self.maximum}."
        option = "--" + self.name
        if option in parser._option_string_actions:
            # Keep the dest and parsing behavior of pre-existing CLI options.
            parser._option_string_actions[option].help = text
            return
        kwargs = {}
        if self.choices:
            kwargs["choices"] = self.choices
        if self.maximum:
            kwargs["type"] = int
        if self.repeat:
            kwargs["action"] = "append"
        if self.switch:
            kwargs.update(action="store_true", default=None)
        parser.add_argument(option, dest="op_" + self.name.replace("-", "_"), help=text, **kwargs)

    def read(self, args):
        name = self.name.replace("-", "_")
        value = getattr(args, "op_" + name, getattr(args, name, None))
        if value is None:
            if self.required:
                raise ValidationError(f"Supply --{self.name}. {self.help}")
            return None
        if isinstance(value, str) and not value.strip():
            raise ValidationError(f"Supply a non-empty --{self.name}.")
        if self.maximum and not 1 <= value <= self.maximum:
            raise ValidationError(f"Use --{self.name} from 1 to {self.maximum}.")
        if self.repeat and (len(value) > self.repeat or len(set(value)) != len(value)):
            raise ValidationError(f"Use --{self.name} for up to {self.repeat} distinct values.")
        return value


@dataclass(frozen=True)
class Query:
    flags: tuple
    example: str
    guidance: str = ""
    more_examples: tuple = ()


def _page(default=20):
    return (Flag("limit", f"Page size (default {default}).", "page.limit", maximum=100),
            Flag("cursor", "Use nextCursor from the previous page with the same filters and limit.", "page.cursor"))


def _window(days=7, *, required=True):
    return (
        Flag("start", "Inclusive ISO date or whole-second timestamp, e.g. 2026-01-01T00:00:00+08:00.",
             "window.start", required=required),
        Flag("end", f"Exclusive end in the same format, up to {days} {'day' if days == 1 else 'days'} after --start.",
             "window.end", required=required),
        Flag("timezone", "IANA zone for local timestamps and dates, e.g. Asia/Shanghai (default TIMEZONE). "
             "Include an offset or specify a zone.", "window.timezone"),
    )


PROJECT = Flag("project", "Exact project name.", required=True)
OPTIONAL_PROJECT = Flag("project", "Exact project name.")
SCOPE = Flag("scope", "Use principal for the current account in this region.", choices=("principal",))
PROJECT_SCOPE = "Choose --project NAME or --scope principal."
SCHEMA = Flag("schema", "Exact schema name.")
QUOTA = Flag("quota", "Exact compute Quota nickname or internal name.", "quota.name")
PARENT = Flag("parent", "Parent of the child Quota.", "quota.parent.name")
LEVEL = Flag("level", "Quota level. Omit --parent for primary.", "quota.level", ("primary", "secondary"))
TARGET = (OPTIONAL_PROJECT, QUOTA, PARENT, LEVEL, SCOPE)
TARGET_HELP = "Choose --project NAME, --quota NAME, both together, or --scope principal alone."
STATUS = ("submitted", "running", "terminated", "failed", "cancelled")
EVIDENCE = ("context", "instance", "timeline", "source-entity", "rules", "execution-history",
            "substatus-history", "operation-history", "job-graph")
PERIOD = "--start 2026-01-01T00:00:00+08:00 --end 2026-01-02T00:00:00+08:00"
SUMMARY = "Return count, first, last, minimum and maximum samples instead of the full series."
MINUTES = "Use whole-minute boundaries at least two minutes apart."
TUNNEL = (OPTIONAL_PROJECT, Flag("quota", "Shared default or a dedicated Tunnel Quota nickname.", "quota.name"), PARENT)
DATE = Flag("date", "Snapshot day in YYYYMMDD.", required=True)
BIZ_DATE = Flag("biz-date", "Business day in YYYYMMDD.", "bizDate", required=True)
RANK_LIMIT = Flag("limit", "Maximum number of results.", maximum=1000)
BILLING = (
    SCOPE, Flag("project-id", "Original billing project ID."),
    Flag("start", "First billing day, YYYY-MM-DD.", "window.start", required=True),
    Flag("end", "Exclusive day, YYYY-MM-DD. Up to 32 complete days.", "window.end", required=True),
)
BILLING_HELP = ("Choose --project-id ID or --scope principal. Set TIMEZONE to the billing source's IANA "
                "time zone, e.g. export TIMEZONE=Asia/Shanghai.")
BILLING_CYCLE = Flag("billing-cycle", "Original billing cycle in YYYY-MM.", "billingCycle", required=True)
BILLING_CODE = "Set MAXC_BSS_PIP_CODE to your deployment's MaxCompute billing product code, e.g. odps."
TASK_ID = Flag("task-id", "Exact task ID from schedule maxagent list.", "taskId", required=True)
TASK_LIMIT = Flag("limit", "Maximum number of results (default 20).", maximum=100)
TASK_NAME = Flag("name", "Exact periodic task name.", required=True)
TASK_SCOPE = ("Project is required and schema is optional. Without --schema the source uses project scope, "
              "not all schemas.")
ORDER = Flag("order", "Sort direction with --sort-field.", choices=("asc", "desc"))
PERMISSION_USER = "Original account name. Quote names containing $, e.g. 'ALIYUN$alice'."

QUERIES = {
    "billing.daily-summary": Query((
        *BILLING, Flag("group-by", "Group daily bills (default fee_item).", "groupBy", ("fee_item", "project")),
        Flag("top-n", "Maximum groups per day.", "topN", maximum=100),
    ), "--project-id my_proj --start 2026-01-01 --end 2026-01-02 --group-by fee_item", BILLING_HELP),
    "billing.estimate": Query((
        *BILLING, Flag("grain", "List-price estimates by fee item (default summary).", choices=("summary", "daily")),
        *_page(),
    ), "--scope principal --start 2026-01-01 --end 2026-01-02 --grain daily",
        BILLING_HELP + " Paging requires --grain daily."),
    "billing.instance.get": Query((
        BILLING_CYCLE, Flag("instance-id", "Exact billed instance ID.", "instanceId", required=True),
        Flag("billing-date", "Optional YYYY-MM-DD in the requested billing cycle.", "billingDate"), *_page(),
    ), "--billing-cycle 2026-01 --instance-id example", BILLING_CODE),
    "billing.settlement.get": Query((
        BILLING_CYCLE, Flag("record-id", "Exact settlement record ID.", "recordId", required=True), *_page(),
    ), "--billing-cycle 2026-01 --record-id example", BILLING_CODE),
    "billing.metering": Query((
        PROJECT, *_window(31),
        Flag("section", "Metering breakdown (default records).",
             choices=("records", "usage", "instances", "signatures")),
        Flag("usage-type", "Required only for usage. Use the exact billing usage type.", "usageType"),
        Flag("instance-id", "Filter instances by exact ID.", "instanceId"), *_page(),
    ), "--project my_proj --section records " + PERIOD, "Only instances and signatures support paging."),
    "data.tunnel.detail": Query((
        *TUNNEL, *_window(1),
        Flag("metric", "Detail to return.", choices=("slot_usage_detail", "request_detail", "request_error_detail",
                                                    "throughput_summary", "throughput_detail"), required=True),
        Flag("group-by", "Group detail rows.", "groupList",
             ("project", "quota", "table", "operation", "code"), repeat=5),
        Flag("table", "Filter by exact table in --project.", "tableList", repeat=100),
        Flag("operation", "Filter by transfer operation.", "operationList",
             ("upload", "download", "stream_upload", "max_storage_read", "download_instance",
              "upsert", "max_storage_write", "table_preview"), repeat=8),
        Flag("limit", "Maximum rows (default 20, no cursor).", "page.limit", maximum=100),
    ), "--project my_proj --metric request_detail " + PERIOD,
        "Supply --project or a dedicated --quota. Shared default needs --project. Use whole-minute boundaries."),
    "data.tunnel.metrics": Query((
        *TUNNEL, *_window(),
        Flag("metric", "Time series to return.", "metrics",
             ("slot_usage", "slot_max", "throughput", "throughput_speed", "request"), repeat=5),
        Flag("summarize-series", SUMMARY, "summary", switch=True),
    ), "--project my_proj --quota default --metric throughput " + PERIOD,
        "Use --quota and --metric for series. Or use --summary slot|throughput|request with --project and/or "
        "--quota, omitting --metric and --summarize-series. Dedicated Quotas require --parent. "
        "For slot or slot_max, supply --project for shared access and omit it for a dedicated Quota. " + MINUTES,
        ("--project my_proj --summary slot " + PERIOD,)),
    "job.anomaly.list": Query((
        OPTIONAL_PROJECT, SCOPE, Flag("quota", "Exact Quota nickname.", "quota.name"), *_window(),
        Flag("instance-id", "Exact instance ID.", "instanceIds", repeat=100),
        Flag("status", "Filter by job status.", choices=STATUS),
        Flag("type", "Match any selected anomaly dimension within each page.", "types",
             ("time", "cpu", "memory", "input-bytes"), repeat=4),
        Flag("order-by", "Source ranking (default anomaly-score).", "orderBy",
             ("anomaly-score", "severity", "end-time", "duration", "cpu", "memory", "input-bytes")),
        Flag("asc", "Sort in ascending order.", switch=True), *_page(),
    ), "--project my_proj --type time --limit 20 " + PERIOD,
        TARGET_HELP + " End time and type are filtered locally on each source page. Follow nextCursor even "
        "on empty pages. sourceTotalCount counts partition candidates. Rows without a verified end time "
        "(including running snapshots) appear in unverifiedItems. Detection freshness is unknown."),
    "job.count": Query((
        SCOPE, OPTIONAL_PROJECT, *_window(),
        Flag("source", "Default: fe. Use observation for legacy principal index counts.", choices=("fe", "observation")),
        Flag("status", "Default: terminated (successful on FE), failed and cancelled. FE cannot isolate submitted.",
             "statuses", STATUS, repeat=5),
    ), "--scope principal --status failed " + PERIOD,
        PROJECT_SCOPE + " Counts visible FE instances by start time. Check coverage.complete and rates before "
        "reporting totals or percentages. Partial scans return null totals and observed outcomes."),
    "job.top": Query((
        *TARGET, *_window(31), Flag("metric", "Rank by this resource.", choices=("cpu", "memory", "input_bytes",
                                                                                 "duration"), required=True),
        Flag("status", "Filter by job status.", "filters.status", STATUS),
        Flag("job-type", "Filter by exact type, e.g. SQL.", "filters.jobType"),
        Flag("instance-id", "Filter by exact instance ID.", "filters.instanceIds", repeat=100), *_page(5),
    ), "--project my_proj --metric cpu --limit 5 " + PERIOD,
        TARGET_HELP + " Above seven days, results merge seven-day windows without a cursor. "
        "For shorter windows follow nextCursor even on empty pages. Resource values of -1 are excluded "
        "and counted in coverage.unavailableMetricRows."),
    "job.snapshot": Query((
        OPTIONAL_PROJECT, QUOTA, *_window(1), Flag("status", "Filter by job status.", choices=STATUS), *_page(),
    ), "--project my_proj " + PERIOD, "Supply --project and/or an exact --quota without a parent."),
    "job.quota-usage": Query((
        PROJECT, Flag("instance", "Exact job instance ID.", "instanceId", required=True),
        Flag("summary", "Return peaks, wait frequency and coincident utilization at or above 90 percent.", switch=True),
    ), "--project my_proj --instance instance_id --summary"),
    "job.compare": Query((
        PROJECT, Flag("instance", "Exact job instance ID.", "instanceId", required=True),
        Flag("reference", "Different reference instance in the same project.", required=True),
    ), "--project my_proj --instance instance_id --reference reference_id"),
    "quota.distribution": Query((
        Flag("quota", "Exact Quota nickname.", "quota.name", required=True),
        Flag("at", "ISO 8601 timestamp with UTC offset.", required=True),
        OPTIONAL_PROJECT, Flag("instance", "Instance ID, requires --project.", "instanceId"),
    ), "--quota analytics --at 2026-12-28T10:00:00+08:00",
        "Supply --project and --instance together to identify the current job. Check the actual sample time."),
    "job.metrics": Query((
        *TARGET, *_window(), Flag("metric", "Metric to read.", "metrics", (
            "job_count", "cpu_usage", "memory_usage", "input_bytes", "duration_avg", "duration_p50",
            "duration_p90", "duration_p95", "duration_p99"), required=True, repeat=8),
    ), "--scope principal --metric input_bytes " + PERIOD, TARGET_HELP),
    "job.evidence": Query((
        Flag("project", "Project owning the instance (default: current project).", "target.project"),
        Flag("instance", "Exact instance ID.", "target.instanceId", required=True),
        Flag("sections", "Repeat or separate by commas. Default context. Choose up to nine distinct sections: "
             + ", ".join(EVIDENCE) + ", or mv-refresh alone."),
        Flag("view-schema", "Required schema for mv-refresh only.", "view.schema"),
        Flag("view-name", "Required materialized view name for mv-refresh only.", "view.name"),
        Flag("limit", "Timeline allows up to 50 (default 10). History and job graph default to 50.", maximum=100),
    ), "--project my_proj --instance 20260101000000000abcdef --sections context,timeline",
        "Check sectionStatus for multi-section reads. Rules show stored results only.",
        ("--project my_proj --instance 20260101000000000abcdef --sections mv-refresh "
         "--view-schema default --view-name daily_report",)),
    "optimize.auto-cluster.list": Query((
        OPTIONAL_PROJECT, SCOPE, Flag("table", "Exact table in --project."),
        Flag("time-basis", "Observation period (default fixed_window).", "timeBasis",
             ("fixed_window", "since_created")),
        Flag("sort-field", "Exact source field to order by.", "sortField"), ORDER, *_page(),
    ), "--project my_proj --limit 5", PROJECT_SCOPE),
    "optimize.auto-cluster.recommendations": Query((
        PROJECT, Flag("date", "Optional recommendation day in YYYYMMDD."), *_page(),
    ), "--project my_proj"),
    "optimize.materialized-view.list": Query((PROJECT, *_page()), "--project my_proj --limit 5"),
    "optimize.materialized-view.recommendation-utility": Query((PROJECT,), "--project my_proj"),
    "optimize.materialized-view.recommendations": Query((
        SCOPE, OPTIONAL_PROJECT, Flag("from", "First day, YYYYMMDD or YYYY-MM-DD."),
        Flag("to", "Last day, YYYYMMDD or YYYY-MM-DD."), *_page(),
    ), "--scope principal --from 20260101 --to 20260107 --limit 5", PROJECT_SCOPE),
    "optimize.sql.stats": Query((
        BIZ_DATE, Flag("include-daily-summary", "Include daily totals.", "includeDailySummary", switch=True),
    ), "--biz-date 20260101 --include-daily-summary"),
    "optimize.sql.credits": Query((BIZ_DATE,), "--biz-date 20260101"),
    "optimize.sql.savings-ranking": Query((
        BIZ_DATE, Flag("limit", "Maximum number of projects.", maximum=2147483647),
    ), "--biz-date 20260101 --limit 10"),
    "optimize.sql.top-jobs": Query((BIZ_DATE, RANK_LIMIT), "--biz-date 20260101 --limit 3"),
    "permission.audit.project": Query((
        Flag("project", "Exact project name.", "projects", required=True, repeat=10),
        Flag("dimension", "Defaults to the first four.", "dimensions",
             ("users", "roles", "trusted", "privilegedRoleMembers", "tenantRoles", "actionTrail"), repeat=6),
        Flag("start", "ActionTrail inclusive start, e.g. 2026-01-01T00:00:00Z.", "actionTrailWindow.start"),
        Flag("end", "Exclusive end with a UTC offset.", "actionTrailWindow.end"),
    ), "--project my_proj --dimension trusted",
        "Only --dimension actionTrail requires --start and --end. Use whole seconds within the last 30 days, "
        "no more than 24 hours apart."),
    "permission.grants.list": Query((Flag("project", "Exact project name (default: current project)."),),
                                    "--project my_proj"),
    "permission.project.trusted-projects.list": Query((PROJECT,), "--project my_proj"),
    "permission.role.policy": Query((PROJECT, Flag("role", "Exact project role name.", required=True)),
                                    "--project my_proj --role analytics"),
    "permission.table.grants": Query((PROJECT, SCHEMA, Flag("table", "Exact table name.", required=True)),
                                     "--project my_proj --schema default --table events"),
    "permission.user.list": Query((
        PROJECT, Flag("details", "Include details instead of names only.", switch=True),
        Flag("user-name", PERMISSION_USER, "userName"), Flag("user-id", "Exact user ID.", "userId"), *_page(10),
    ), "--project my_proj --limit 10"),
    "permission.user.permissions": Query((
        OPTIONAL_PROJECT, Flag("user-name", PERMISSION_USER, "userName"),
        Flag("principal", "Batch pair PROJECT:USER, e.g. 'my_proj:ALIYUN$alice'.", "principals", repeat=100),
        Flag("detail-level", "Default full for one user, summary for batches.", "detailLevel", ("summary", "full")),
    ), "--project my_proj --user-name 'ALIYUN$alice'",
        "Use --project with --user-name or repeat --principal for a batch of principals. Check complete "
        "and each item for failures.",
        ("--principal 'my_proj:ALIYUN$alice' --principal 'other_proj:ALIYUN$bob' --detail-level summary",)),
    "quota.get": Query((
        OPTIONAL_PROJECT, Flag("name", "Exact compute Quota nickname or internal name.", "quota.name", required=True),
        PARENT, LEVEL, Flag("section", "Basic (default) or regional detail with capacities and child Quotas.",
                            "sections", ("basic", "detail")),
    ), "--name analytics --section detail"),
    "quota.list": Query((
        OPTIONAL_PROJECT, Flag("kind", "Quota type (default compute). Omit --project for tunnel.",
                               choices=("compute", "tunnel")), *_page(50),
    ), "--kind compute --limit 5", "Tunnel pages default to 20 rows."),
    "quota.metrics": Query((
        OPTIONAL_PROJECT, Flag("quota", QUOTA.help, "quota.name", required=True), PARENT, LEVEL, *_window(),
        Flag("metric", "Metric to read.", "metrics", ("cpu", "memory"), required=True, repeat=2),
        Flag("aggregation", "Bucket aggregation (default max).", choices=("max", "avg")),
        Flag("interval", "Bucket width in seconds, 60, 300 or 900.", maximum=900),
        Flag("threshold", "Count buckets at or above this value. Requires --summary and one metric."),
        Flag("grain", "Use minute for 1-minute samples over up to three days, otherwise omit.", choices=("minute",)),
        Flag("summary", SUMMARY, switch=True),
    ), "--quota analytics --metric cpu " + PERIOD, MINUTES),
    "quota.ha-restore.plan": Query((
        Flag("source", "Prepaid Standard primary Quota nickname.", required=True),
        Flag("target", "Distinct prepaid HA primary Quota nickname.", required=True),
        Flag("timezone", "UTC offset for the schedule, UTC-12 to UTC+12 in whole hours (default UTC+8)."),
    ), "--source standard_pool --target ha_pool --timezone UTC+8",
        "Both Quotas must share the tenant and minimum and maximum CU. This command only plans the restore."),
    "schedule.maxagent.get": Query((TASK_ID,), "--task-id example_task"),
    "schedule.maxagent.list": Query((TASK_LIMIT,), "--limit 3"),
    "schedule.maxagent.runs": Query((TASK_ID, TASK_LIMIT), "--task-id example_task --limit 3"),
    "schedule.maxcompute.get": Query((PROJECT, SCHEMA, TASK_NAME), "--project my_proj --name daily_task", TASK_SCOPE),
    "schedule.maxcompute.list": Query((
        PROJECT, SCHEMA, Flag("task-name-prefix", "1 to 255 letters, digits or underscores.", "taskNamePrefix"),
        Flag("status", "Filter tasks.", choices=("active", "paused")),
        Flag("sort-field", "Task sort key.", "sortField", ("createTime", "lastModifiedTime")), ORDER, *_page(),
    ), "--project my_proj --limit 5", TASK_SCOPE),
    "schedule.maxcompute.runs": Query((
        PROJECT, SCHEMA, TASK_NAME, *_window(15),
        Flag("status", "Filter runs.", choices=("submitted", "failed", "terminated", "cancelled")),
        Flag("sort-field", "Run sort key.", "sortField", ("submittedAtTime", "endAtTime")), ORDER, *_page(),
    ), "--project my_proj --name daily_task " + PERIOD, TASK_SCOPE),
    "storage.recommendations": Query((PROJECT, SCHEMA, *_page()), "--project my_proj",
                                     "Omit --schema for a project summary. Only schema results support paging."),
    "storage.trend": Query((
        OPTIONAL_PROJECT, SCOPE, *_window(31, required=False),
        Flag("date", "One account day in YYYYMMDD, with TIMEZONE set to the source's IANA zone."),
        Flag("aggregation", "Group by date or type, without --type.", choices=("date", "type")),
        Flag("stats-type", "Statistics for --aggregation (default STORAGE_TYPE).",
             "statsType", ("PROJECT", "STORAGE_TYPE")),
        Flag("type", "Project size series only.", "types", ("totalStorage", "standardStorage", "longTermStorage",
                                                            "lowFreqStorage", "recycleBinStorage"), repeat=5),
    ), "--project my_proj " + PERIOD,
        "Use --project with --start and --end or --scope principal with --date for a one-day total by type. "
        "Set TIMEZONE to the storage source's IANA zone for the account total. The $sum row is the total.",
        ("--scope principal --date 20260101",)),
    "storage.usage": Query((
        DATE, SCOPE, OPTIONAL_PROJECT, SCHEMA, Flag("table", "Exact table in --project, optionally with --schema."),
        *_page(50),
    ), "--project my_proj --date 20260101 --limit 10",
        "Use --scope principal for an unpaged total or --project to rank tables across caller-visible schemas. "
        "Narrow by --schema and/or --table. Check coverage.complete and failedSchemas before using a ranking.",
        ("--project my_proj --schema sales --table orders --date 20260101", "--scope principal --date 20260101")),
    "tenant.binding.list": Query((
        Flag("section", "Look up an object (default) or project.", choices=("object", "project")),
        Flag("name", "Exact object or project name for the selected section.", required=True),
        Flag("type", "Object type.", choices=("networklink", "server", "image", "quota", "external"), required=True),
        *_page(),
    ), "--section object --name example_link --type networklink"),
}


def configure(parser: argparse.ArgumentParser, public_path: str) -> None:
    """Mount ordinary options after the shared parser has chosen its public path."""
    query = QUERIES.get(public_path)
    if not query:
        return
    for flag in query.flags:
        flag.register(parser)
        if flag.required and not parser.get_default("command_views"):
            parser._option_string_actions["--" + flag.name].business_required = True
    blocks = []
    if query.guidance:
        blocks.append("\n".join(wrap(query.guidance, width=85, break_on_hyphens=False)))
    examples = (query.example, *query.more_examples)
    blocks.append(("Examples" if query.more_examples else "Example") +
                  "".join(f"\n  {parser.prog} {example}" for example in examples))
    # Keep existing machine-readable examples for structured clients. A public
    # subcommand that selects a section cannot reuse the parent request.
    if public_path in {"permission.grants.list", "billing.instance.get", "billing.settlement.get",
                       "job.evidence", "quota.get", "quota.list", "schedule.maxcompute.get",
                       "schedule.maxcompute.list", "schedule.maxcompute.runs"} and parser.epilog:
        blocks.append(parser.epilog.split("\n\n", 1)[0])
    if public_path in {"billing.estimate", "billing.daily-summary"}:
        blocks.append("Use whole days with an exclusive end. In file requests window.timezone must match TIMEZONE.")
    if public_path in {"quota.metrics", "data.tunnel.metrics"}:
        blocks.append('For file requests, the equivalent is "summary": true. Series coverage is unchanged.')
    parser.epilog = "\n\n".join(blocks)


def build(args: argparse.Namespace, default_project=None):
    """Translate ordinary arguments into the same requests the workflows already validate."""
    path = getattr(args, "public_command", None)
    query = QUERIES.get(path)
    if not query or getattr(args, "command_view", None) or getattr(args, "file", None) or getattr(args, "stdin", False):
        return None
    request = {}
    for flag in query.flags:
        value = flag.read(args)
        if value is None:
            continue
        *parents, key = (flag.field or flag.name).split(".")
        target = request
        for name in parents:
            target = target.setdefault(name, {})
        target[key] = value
    if path == "permission.grants.list" and not request:
        if not default_project:
            raise ValidationError("Supply --project or configure a default project.")
        return {"project": default_project}
    if "quota" in request:
        quota = request["quota"]
        if "name" not in quota:
            raise ValidationError("Supply --quota when using --parent or --level.")
        if quota.get("level") == "primary" and "parent" in quota:
            raise ValidationError("Omit --parent for --level primary.")
    if "scope" in request and any(key in request for key in ("project", "quota", "project-id", "schema", "table")):
        raise ValidationError("Use --scope principal alone, without a project, schema, table or Quota.")
    if path == "job.count" and not request.keys() & {"project", "scope"}:
        raise ValidationError(PROJECT_SCOPE)
    if path.startswith("billing."):
        _billing(path, request)
    elif path.startswith("storage."):
        _storage(path, request)
    elif path.startswith("permission."):
        _permissions(path, request)
    elif path.startswith("data.tunnel."):
        _tunnel(path, request, args.tunnel_summary if path.endswith(".metrics") else None)
    elif path == "job.evidence":
        _evidence(request, default_project)
    elif path in {"job.anomaly.list", "job.top", "job.metrics", "job.snapshot"}:
        if not request.keys() & {"project", "quota", "scope"}:
            raise ValidationError(TARGET_HELP if path != "job.snapshot" else "Supply --project and/or --quota.")
    elif path in {"optimize.auto-cluster.list", "optimize.materialized-view.recommendations"}:
        if not request.keys() & {"project", "scope"}:
            raise ValidationError(PROJECT_SCOPE)
    elif path == "quota.get" and "sections" in request:
        request["sections"] = [request["sections"]]
    elif path == "quota.list" and request.get("kind") == "tunnel" and "project" in request:
        raise ValidationError("Omit --project for --kind tunnel.")
    elif path == "quota.ha-restore.plan" and request["source"] == request["target"]:
        raise ValidationError("Supply distinct --source and --target Quota nicknames.")
    elif path.startswith("schedule.maxcompute.") and "order" in request and "sortField" not in request:
        raise ValidationError("Supply --sort-field with --order.")
    elif path == "tenant.binding.list":
        request.setdefault("section", "object")
    return request


def _billing(path, request):
    if path in {"billing.estimate", "billing.daily-summary"}:
        if "project-id" in request:
            request["scope"] = {"kind": "source_project_id", "name": request.pop("project-id")}
        elif "scope" in request:
            request["scope"] = {"kind": "principal"}
        else:
            raise ValidationError("Supply --project-id or --scope principal.")
        if "groupBy" in request:
            request["groupBy"] = [request["groupBy"]]
        if "page" in request and request.get("grain") != "daily":
            raise ValidationError("Supply --grain daily to use --limit or --cursor.")
    if path == "billing.metering":
        section = request.setdefault("section", "records")
        if (section == "usage") != ("usageType" in request):
            raise ValidationError("Use --section usage and --usage-type together.")
        if section != "instances" and "instanceId" in request:
            raise ValidationError("Only --section instances supports --instance-id.")
        if section not in {"instances", "signatures"} and "page" in request:
            raise ValidationError("Use --section instances or signatures with --limit or --cursor.")


def _storage(path, request):
    principal = "scope" in request
    if not principal and "project" not in request:
        raise ValidationError(PROJECT_SCOPE)
    if principal:
        request["scope"] = {"kind": "principal"}
    if path == "storage.trend":
        request["metric"] = "size"
        if principal:
            if "date" not in request or "window" in request or "types" in request:
                raise ValidationError("Use --scope principal with --date only, without a project window or --type.")
            if (request.setdefault("aggregation", "type") != "type"
                    or request.get("statsType", "STORAGE_TYPE") != "STORAGE_TYPE"):
                raise ValidationError("Use --aggregation type and --stats-type STORAGE_TYPE for --scope principal.")
        elif "date" in request or not {"start", "end"} <= request.get("window", {}).keys():
            raise ValidationError("With --project use --start and --end, and omit --date.")
        if "types" in request and "aggregation" in request:
            raise ValidationError("Omit --type with --aggregation.")
        if "statsType" in request and "aggregation" not in request:
            raise ValidationError("Supply --aggregation with --stats-type.")
        return
    if principal:
        if "page" in request:
            raise ValidationError("Omit --limit and --cursor for --scope principal.")
        return
    project = request.pop("project")
    if "table" in request:
        scope = {"kind": "table", "project": project, "name": request.pop("table")}
        if "schema" in request:
            scope["schema"] = request.pop("schema")
    elif "schema" in request:
        scope = {"kind": "schema", "project": project, "name": request.pop("schema")}
    else:
        if path == "storage.recommendations" and "page" in request:
            raise ValidationError("Only schema recommendations support --limit and --cursor. Supply --schema.")
        scope = {"kind": "project", "name": project}
    request["scope"] = scope


def _permissions(path, request):
    if path == "permission.user.list" and request.pop("details", None):
        request["view"] = "details"
    elif path == "permission.user.permissions":
        if "principals" in request:
            if "project" in request or "userName" in request:
                raise ValidationError("Use --principal separately from --project and --user-name.")
            pairs = []
            for item in request["principals"]:
                project, _, user = item.partition(":")
                if not project or not user:
                    raise ValidationError("Use --principal PROJECT:USER for each project and account.")
                pairs.append({"project": project, "userName": user})
            request["principals"] = pairs
        elif not {"project", "userName"} <= request.keys():
            raise ValidationError("Supply --project and --user-name, or repeat --principal PROJECT:USER.")
    elif path == "permission.audit.project":
        if "actionTrail" in request.get("dimensions", ()):
            if len(request.get("actionTrailWindow", {})) != 2:
                raise ValidationError("Supply both --start and --end with --dimension actionTrail.")
        elif "actionTrailWindow" in request:
            raise ValidationError("Use --dimension actionTrail with --start and --end.")


def _tunnel(path, request, summary):
    quota = request.get("quota", {})
    shared = quota.get("name") == "default" and "parent" not in quota
    if not quota and "project" not in request:
        raise ValidationError("Supply --project and/or --quota.")
    if path == "data.tunnel.detail":
        if shared and "project" not in request:
            raise ValidationError("Supply --project with --quota default.")
        return
    if quota and not shared and "parent" not in quota:
        raise ValidationError("Use --quota default for shared Tunnel or add --parent for a dedicated Quota.")
    if summary is not None:
        if "metrics" in request or "summary" in request:
            raise ValidationError("Omit --metric and --summarize-series with --summary.")
    else:
        if not quota or "metrics" not in request:
            raise ValidationError("Use --quota and --metric for series or select --summary.")
        request["grain"] = "timeseries"
    if summary == "slot" or "slot_max" in request.get("metrics", ()):
        if (shared and "project" not in request) or ("parent" in quota and "project" in request):
            raise ValidationError("For slots, include --project for shared access and omit it for dedicated Quotas.")


def _evidence(request, default_project):
    target = request["target"]
    if "project" not in target:
        if not default_project:
            raise ValidationError("Supply --project or configure a default project.")
        target["project"] = default_project
    if "sections" in request:
        request["sections"] = [part.strip() for value in request["sections"] for part in value.split(",")]
    sections = request.get("sections", ["context"])
    if "mv-refresh" in sections or "view" in request:
        if sections != ["mv-refresh"] or len(request.get("view", {})) != 2:
            raise ValidationError("Use --sections mv-refresh alone with both --view-schema and --view-name.")
    elif len(set(sections)) != len(sections) or not set(sections) <= set(EVIDENCE):
        raise ValidationError("Use --sections with distinct names: " + ", ".join(EVIDENCE) + ".")
    if "limit" in request:
        if "timeline" in sections and request["limit"] > 50:
            raise ValidationError("Use --limit 1 to 50 with timeline.")
        if not set(sections) & {"timeline", "execution-history", "substatus-history", "operation-history", "job-graph"}:
            raise ValidationError("Use --limit only with timeline, history or job-graph sections.")
