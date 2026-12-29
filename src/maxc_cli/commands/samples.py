"""Static fallback sample text for ``--help``. Keys are dotted command names.

Style: 1-3 lines, concrete and copy-pasteable. Prefer realistic project names
('my_proj') over placeholders ('PROJECT'). Wrap user-facing commands in the
quoting style they'd actually type.
"""
from __future__ import annotations

from .layout import COMMAND_NAMES, QUERY_MODES

_OPS_EXAMPLE_WINDOW = {"start": "2026-01-01T00:00:00+08:00", "end": "2026-01-02T00:00:00+08:00"}
_OPS_PROJECT = {"project": "my_proj"}
_OPS_TABLE = {**_OPS_PROJECT, "schema": "default", "table": "events"}

OPS_REQUEST_EXAMPLES = {
    "auth.grants": _OPS_PROJECT,
    "billing.actual": {"kind": "instance", "billingCycle": "2026-01",
                       "instanceId": "my_proj;cn-shanghai", "page": {"limit": 5}},
    "job.count": {"scope": "principal", "window": _OPS_EXAMPLE_WINDOW},
    "job.evidence": {"target": {"project": "my_proj", "instanceId": "20260101000000000abcdef"},
                     "sections": ["context"]},
    "schedule.list": {"limit": 3},
    "schedule.get": {"taskId": "example_task"},
    "schedule.runs": {"taskId": "example_task", "limit": 3},
    "job.tuning": {"section": "top-jobs", "bizDate": "20260101", "limit": 3},
    "job.periodic-task.list": {"project": "my_proj", "page": {"limit": 5}},
    "job.periodic-task.get": {"project": "my_proj", "schema": "default", "name": "daily_task"},
    "job.periodic-task.runs": {"project": "my_proj", "schema": "default", "name": "daily_task",
                               "window": _OPS_EXAMPLE_WINDOW, "page": {"limit": 5}},
    "job.top": {"scope": "principal", "metric": "cpu", "window": _OPS_EXAMPLE_WINDOW, "page": {"limit": 5}},
    "job.anomaly.list": {**_OPS_PROJECT, "window": _OPS_EXAMPLE_WINDOW},
    "job.snapshot": {**_OPS_PROJECT, "window": _OPS_EXAMPLE_WINDOW},
    "job.quota-usage": {**_OPS_PROJECT, "instanceId": "instance_id"},
    "job.compare": {**_OPS_PROJECT, "instanceId": "instance_id", "reference": "reference_id"},
    "quota.distribution": {"quota": {"name": "analytics"}, "at": "2026-12-28T10:00:00+08:00"},
    "job.metrics": {"scope": "principal", "window": _OPS_EXAMPLE_WINDOW, "metrics": ["input_bytes"]},
    "meta.project.users": {**_OPS_PROJECT, "page": {"limit": 10}},
    "auth.check-table-acl": {**_OPS_TABLE, "action": "select"},
    "auth.table-grants": _OPS_TABLE,
    "auth.user-permissions": {"project": "my_proj", "userName": "ALIYUN$example"},
    "quota.ha-restore.plan": {"source": "standard_pool", "target": "ha_pool", "timezone": "UTC+8"},
    "auth.project-audit": {"projects": ["my_proj"], "dimensions": ["trusted"]},
    "auth.role-policy": {**_OPS_PROJECT, "role": "analytics"},
    "auth.trusted-projects": _OPS_PROJECT,
    "billing.estimate": {"scope": {"kind": "principal"}, "window": {"start": "2026-01-01", "end": "2026-01-02"},
                         "grain": "summary"},
    "billing.daily-summary": {"scope": {"kind": "source_project_id", "name": "my_proj"},
                              "window": {"start": "2026-01-01", "end": "2026-01-02"}, "groupBy": ["fee_item"]},
    "storage.usage": {"scope": {"kind": "principal"}, "date": "20260101"},
    "storage.recommendations": {"scope": {"kind": "project", "name": "my_proj"}},
    "storage.auto-cluster.list": {**_OPS_PROJECT, "page": {"limit": 5}},
    "storage.auto-cluster.recommendations": _OPS_PROJECT,
    "storage.mv.list": {**_OPS_PROJECT, "page": {"limit": 5}},
    "storage.mv.recommendations": {"scope": "principal", "from": "20260101", "to": "20260107", "page": {"limit": 5}},
    "storage.mv.recommendation-utility": _OPS_PROJECT,
    "meta.catalog": {**_OPS_PROJECT, "section": "resources", "page": {"limit": 10}},
    "meta.project.controls": {**_OPS_PROJECT, "section": "properties"},
    "meta.environment": {"section": "endpoints"},
    "meta.tenant-binding": {"section": "object", "name": "example_link", "type": "networklink"},
    "meta.resilience": {"section": "replications", "project": "example_project"},
    "auth.audit-details": {**_OPS_PROJECT, "section": "role-acl", "roleName": "analytics"},
    "quota.plan.list": {"nickname": "os_my_quota"},
    "quota.plan.get": {"nickname": "os_my_quota", "planName": "weekday"},
    "quota.effective-plan.get": {"nickname": "os_my_quota"},
    "quota.schedule.get": {"nickname": "os_my_quota", "displayTimezone": "UTC+8"},
    "quota.routing-rule.list": {"quotaPath": "os_my_quota#analytics"},
    "quota.routing-rule.get": {"quotaPath": "os_my_quota#analytics", "ruleName": "example_rule"},
    "quota.active-projects": {"nickname": "os_my_quota"},
    "meta.project.user": {**_OPS_PROJECT, "userId": "example_user"},
    "quota.list": {"kind": "compute", "page": {"limit": 5}},
    "quota.get": {"kind": "compute", "quota": {"name": "analytics"}, "sections": ["basic"]},
    "quota.metrics": {"quota": {"name": "analytics"}, "window": _OPS_EXAMPLE_WINDOW, "metrics": ["cpu"]},
    "data.tunnel.metrics": {
        **_OPS_PROJECT, "quota": {"name": "default"}, "window": _OPS_EXAMPLE_WINDOW,
        "metrics": ["throughput"], "grain": "timeseries",
    },
    "data.tunnel.detail": {**_OPS_PROJECT, "metric": "request_detail", "window": _OPS_EXAMPLE_WINDOW},
    "billing.metering": {**_OPS_PROJECT, "section": "records", "window": _OPS_EXAMPLE_WINDOW},
    "storage.details": {**_OPS_TABLE, "section": "partitions", "date": "20260101"},
    "storage.trend": {**_OPS_PROJECT, "metric": "size", "window": _OPS_EXAMPLE_WINDOW},
    "storage.auto-cluster.details": {**_OPS_PROJECT, "section": "utility"},
    "storage.mv.details": {**_OPS_PROJECT, "section": "auto-trend", "from": "2026-01-01", "to": "2026-01-07",
                           "type": "savedCu", "isAccumulate": False},
}

SAMPLES: dict[str, str] = {
    "meta.tenant.settings.get": "maxc meta tenant settings get sql-ai-tuning --json",
    "meta.tenant.settings.set": "maxc meta tenant settings set openStorage --enabled true --allow-write",
    "meta.project.get": "maxc meta project get --project my_proj --json",
    "meta.project.enable-schema": "maxc meta project enable-schema --project my_proj --confirm-project my_proj --allow-write",
    "meta.package-add-object": "maxc meta package-add-object analytics --project my_proj --object-name orders --allow-write",
    "meta.package-remove-object": "maxc meta package-remove-object analytics --project my_proj --object-type table --object-name orders --allow-write",
    "meta.package-describe": "maxc meta package-describe demo --project my_proj --json",
    "auth.grant-table-acl": "maxc auth grant-table-acl analyst --project my_proj --object-name orders --privilege select --allow-write",
    "auth.revoke-table-acl": "maxc auth revoke-table-acl analyst --project my_proj --object-name orders --privilege select --allow-write",
    "auth.role-table-acl": "maxc auth role-table-acl analytics --project my_proj --object-name events --json",
    "auth.execute": "maxc auth execute --project my_proj --command 'SHOW PACKAGES' --allow-write",
    "auth.grant-role-member": "maxc auth grant-role-member analyst --project my_proj --principal 'RAM$account:alice' --allow-write",
    "auth.revoke-role-member": "maxc auth revoke-role-member analyst --project my_proj --principal 'RAM$account:alice' --allow-write",
    "auth.role-members": "maxc auth role-members analytics --project my_proj --json",
    "__top__": (
        "maxc auth login\n"
        'maxc query "SELECT 1" --project my_proj --json\n'
        "maxc meta list-tables --project my_proj"
    ),
    "semantic.list": "maxc semantic list --namespace <account_id> --json",
    "semantic.get": "maxc semantic get sales --namespace <account_id> --source PUBLISHED --revision <revision> --json",
    "semantic.revisions": "maxc semantic revisions sales --namespace <account_id> --json",
    "semantic.export": "maxc semantic export sales --namespace <account_id> --output sales.json --json",
    "semantic.publish": "maxc semantic publish sales --namespace <account_id> --expected-spec-id <spec_id> --expected-revision <reviewed_revision> --json",
    "semantic.delete": "maxc semantic delete sales --namespace <account_id> --expected-spec-id <spec_id> --json",
    "semantic.search-context": "maxc semantic search-context --name sales --max-packages 1 --json",
    "semantic.suggestions.generate": "maxc semantic suggestions generate sales --selection use-existing --json",
    "semantic.suggestions.status": "maxc semantic suggestions status sales_scan --job-id <observed_job_id> --json",
    "semantic.suggestions.apply": "maxc semantic suggestions apply sales --expected-suggestions-revision <revision> --sections glossary --json",
    "auth.grants": "maxc auth grants --project my_proj --json",
    "auth.check-table-acl": "maxc auth check-table-acl --source control-plane --project my_proj --table orders --operation Select",
    "job.evidence": "maxc job evidence --project my_proj --instance \"$INSTANCE_ID\" --sections context --json",
    "tenant.get": "maxc tenant get --json",
    "quota.list": "maxc quota list --json",
    "quota.get": "maxc quota get --name analytics --json",
    "quota.analysis.demand": "maxc quota analysis demand --quota analytics --allow-write --json",
    "quota.analysis.assess": "maxc quota analysis assess --quota analytics --baseline 07:00 --allow-write --json\nmaxc quota analysis assess --projects etl_a,etl_b --target-quota analytics --baseline 07:00 --allow-write",
    "quota.analysis.recommend": "maxc quota analysis recommend --projects etl_a,etl_b --target 07:00=10m --allow-write --json",
    "quota.analysis.resume": "maxc quota analysis resume \"$ANALYSIS_REF\" --json",
    # ── query ──────────────────────────────────────────────────────────────
    "query": (
        'maxc query "SELECT 1" --project my_proj --json\n'
        "maxc query cost \"SELECT * FROM default.big_table WHERE ds='20260101'\"\n"
        "maxc query validate \"SELECT * FROM default.events WHERE dt='20260101'\""
    ),
    # ── auth ───────────────────────────────────────────────────────────────
    "auth": "maxc auth login --oauth\nmaxc auth whoami --json\nmaxc auth logout --json",
    "auth.login": (
        "maxc auth login --oauth\n"
        "maxc auth login --from-env --json\n"
        "maxc auth login --reuse-auth --project my_proj --region cn-hangzhou --json"
    ),
    "auth.login-proxy": (
        "maxc auth login-proxy --project \"$PROJECT\" --odps-endpoint \"$ODPS_ENDPOINT\" --json",
    ),
    "auth.login-external": (
        "maxc auth login-external --process-command 'credential-helper --format json'"
    ),
    "auth.logout": "maxc auth logout --json",
    "auth.whoami": "maxc auth whoami\nmaxc auth whoami --json",
    "auth.can-i": (
        "maxc permission can-i --table default.orders --operation SELECT --project my_proj"
    ),
    # ── job ────────────────────────────────────────────────────────────────
    "job": (
        "maxc job submit \"SELECT count(*) FROM default.orders WHERE ds='20260101'\"\n"
        "maxc job list --limit 20\n"
        "maxc job status \"$JOB_ID\""
    ),
    "job.submit": (
        "maxc job submit \"SELECT count(*) FROM default.orders WHERE ds='20260101'\"\n"
        'maxc job submit --file query.sql --project my_proj'
    ),
    "job.status": "maxc job status \"$JOB_ID\"\nmaxc job status \"$JOB_ID\" --json",
    "job.wait": (
        "maxc job wait \"$JOB_ID\"\n"
        "maxc job wait \"$JOB_ID\" --timeout 600 --stream"
    ),
    "job.task-detail": "maxc job task-detail \"$JOB_ID\" --task-name AnonymousSQLTask --json",
    "job.task-summary": "maxc job task-summary \"$JOB_ID\" --task-name AnonymousSQLTask --json",
    "job.workers": "maxc job workers \"$JOB_ID\" --task-name AnonymousSQLTask --json",
    "job.logview-save": "maxc job logview-save \"$INSTANCE_ID\" --project my_proj --output logview.zip\nmaxc job logview-save \"$INSTANCE_ID\" --project my_proj --kind source-xml --output job.xml",
    "job.worker-log": (
        "maxc job worker-log \"$JOB_ID\" \"$LOG_ID\" --log-type stdout --size 1048576 --json\n"
        "maxc job worker-log \"$JOB_ID\" --first-worker --log-type stderr --size 128 --summary --json"
    ),
    "job.result": (
        "maxc job result \"$JOB_ID\"\n"
        "maxc job result \"$JOB_ID\" --max-rows 1000 --json"
    ),
    "job.cancel": "maxc job cancel \"$JOB_ID\" --allow-write",
    "job.list": "maxc job list\nmaxc job list --limit 50 --json",
    # ── meta ───────────────────────────────────────────────────────────────
    "meta": (
        "maxc meta list-tables --project my_proj\n"
        "maxc meta describe default.orders --project my_proj\n"
        "maxc meta search orders"
    ),
    "meta.list-tables": (
        "maxc meta list-tables --project my_proj\n"
        "maxc meta list-tables --schema default --limit 50 --json"
    ),
    "meta.describe": (
        "maxc meta describe default.orders --project my_proj\n"
        "maxc meta describe default.orders --project my_proj --full --json"
    ),
    "meta.list-functions": (
        "maxc meta list-functions --project my_proj --prefix normalize_ --limit 20 --json\n"
        "maxc meta list-functions --project my_proj --schema default --limit 20 --json"
    ),
    "meta.publish-function": (
        "maxc meta publish-function normalize --project my_proj --schema default "
        "--class-name norm.Normalize --file norm.py --dry-run --json"
    ),
    "meta.describe-function": (
        "maxc meta describe-function normalize_phone --project my_proj --json\n"
        "maxc meta describe-function normalize_phone --project my_proj --schema default --json"
    ),
    "meta.search": (
        "maxc meta search orders\n"
        "maxc meta search user --project my_proj --json\n"
        "maxc meta search orders --scope visible-projects --limit 20 --json"
    ),
    # ── knowledge ──────────────────────────────────────────────────────────
    "knowledge": "maxc knowledge search \"dynamic filter\" --json",
    "knowledge.ask": (
        "maxc knowledge ask \"How do I set a split size hint?\"\n"
        "maxc knowledge ask \"What does ODPS-0123144 mean?\" --max-docs 3 --json"
    ),
    "knowledge.search": (
        "maxc knowledge search \"dynamic filter\" --limit 5 --context-lines 3 --json"
    ),
    # ── mcp ────────────────────────────────────────────────────────────────
    "mcp": 'maxc agent mcp serve   # point an MCP client at {"command": "maxc", "args": ["agent", "mcp", "serve"]}',
    "mcp.serve": (
        'maxc agent mcp serve\n'
        '# MCP client config: {"command": "maxc", "args": ["agent", "mcp", "serve"]}'
    ),
    "meta.search-columns": (
        "maxc meta search-columns user_id\n"
        "maxc meta search-columns dt --project my_proj --json"
    ),
    "meta.partition": "maxc meta partition default.events --project my_proj --partition ds=20260101,region=cn --json",
    "meta.latest-partition": (
        "maxc meta latest-partition default.events\n"
        "maxc meta latest-partition default.events --project my_proj --json"
    ),
    "dataworks.column-lineage": "maxc dataworks column-lineage --column-guid odps.my_proj.events.user_id --direction up --json",
    "dataworks.node.plan": "maxc dataworks node plan --workspace-id 17 --spec-file node.json --json",
    "dataworks.node.save": "maxc dataworks node save --workspace-id 17 --spec-file node.json --plan-id <plan-id> --force --allow-write --json",
    "dataworks.column.lineage": "maxc dataworks column lineage --column-guid odps.my_proj.events.user_id --direction up --json",
    "dataworks.table.outputs": "maxc dataworks table outputs --table-guid odps.my_proj.events --start-date 2026-01-01 --end-date 2026-01-02 --json",
    "dataworks.table.lineage": "maxc dataworks table lineage events --project my_proj --direction up --json",
    "dataworks.table.code": "maxc dataworks table code project_name.events --json",
    "dataworks.task.code": "maxc dataworks task code --task-id 42 --json",
    "dataworks.task.dependencies": "maxc dataworks task dependencies --task-id 42 --direction up --json",
    "dataworks.task.operations": "maxc dataworks task operations --task-id 42 --json",
    "dataworks.instance.code": "maxc dataworks instance code --instance-id 42 --json",
    "dataworks.instance.operations": "maxc dataworks instance operations --instance-id 42 --json",
    "dataworks.node.list": "maxc dataworks node list --workspace-id 17 --json",
    "dataworks.node.dependencies": "maxc dataworks node dependencies --workspace-id 17 --node-id 42 --json",
    "dataworks.node.code": "maxc dataworks node code --workspace-id 17 --node-id 42 --json",
    "dataworks.node.versions": "maxc dataworks node versions --workspace-id 17 --node-id 42 --json",
    "dataworks.node.diff": "maxc dataworks node diff --workspace-id 17 --node-id 42 --from snap1 --to snap2 --json",
    "dataworks.workflow.list": "maxc dataworks workflow list --workspace-id 17 --json",
    "dataworks.workflow.get": "maxc dataworks workflow get --workspace-id 17 --workflow-id 42 --json",
    "dataworks.deployment.list": "maxc dataworks deployment list --workspace-id 17 --json",
    "dataworks.function.list": "maxc dataworks function list --workspace-id 17 --json",
    "dataworks.function.get": "maxc dataworks function get --workspace-id 17 --function-id 42 --json",
    "dataworks.resource.list": "maxc dataworks resource list --workspace-id 17 --json",
    "dataworks.resource.get": "maxc dataworks resource get --workspace-id 17 --resource-id 42 --json",
    "dataworks.datasource.list": "maxc dataworks datasource list --workspace-id 17 --json",
    "dataworks.node.get": "maxc dataworks node get --workspace-id 17 --node-id 42 --json",
    "dataworks.sync.plan": "maxc dataworks sync plan --workspace-id 17 --spec-file sync.json --json",
    "dataworks.sync.create": "maxc dataworks sync create --workspace-id 17 --spec-file sync.json --plan-id <plan-id> --force --allow-write --json",
    "dataworks.deployment.submit": "maxc dataworks deployment submit --workspace-id 17 --node-id 42 --revision <revision> --ack-production --allow-write --json",
    "dataworks.deployment.status": "maxc dataworks deployment status --workspace-id 17 --deployment-id <id> --json",
    "dataworks.deployment.resume": "maxc dataworks deployment resume --workspace-id 17 --deployment-id <id> --stage-code DEV --ack-production --allow-write --json",
    "dataworks.deployment.verify": "maxc dataworks deployment verify --workspace-id 17 --deployment-id <id> --json",
    "dataworks.workspace.list": "maxc dataworks workspace list --tenant --json\nmaxc dataworks workspace list --member-id WB00123 --json",
    "dataworks.workspace.get": "maxc dataworks workspace get --workspace-id 17 --json",
    "dataworks.task.list": "maxc dataworks task list --workspace-id 17 --env Prod --name events --json",
    "dataworks.instance.list": "maxc dataworks instance list --workspace-id 17 --env Prod --biz-date 2026-12-15 --status Failure --json",
    "dataworks.instance.get": "maxc dataworks instance get --instance-id 1001 --json",
    "dataworks.instance.dependencies": "maxc dataworks instance dependencies --instance-id 1001 --direction up --json",
    "dataworks.instance.trace": "maxc dataworks instance trace --instance-id 1001 --json",
    "dataworks.instance.compare": "maxc dataworks instance compare --instance-id 1001 --reference-biz-date 2026-12-14 --json\nmaxc dataworks instance compare --from-job job_id --project my_proj --json\nmaxc dataworks instance compare --current-file current.json --reference-file reference.json --report-dir comparison --json",
    "dataworks.quality.scans": "maxc dataworks quality scans --workspace-id 17 --json",
    "dataworks.quality.runs": "maxc dataworks quality runs --workspace-id 17 --scan-id 5 --json",
    "dataworks.quality.get": "maxc dataworks quality get --run-id 42 --json",
    "meta.lineage": "maxc meta lineage events --project my_proj --direction up --json",
    "meta.outputs": "maxc meta outputs --table-guid odps.my_proj.events --start-date 2026-01-01 --end-date 2026-01-02 --json",
    "meta.freshness": (
        "maxc meta freshness default.events\n"
        "maxc meta freshness default.events --project my_proj --json"
    ),
    "meta.partitions": (
        "maxc meta partitions default.events\n"
        "maxc meta partitions default.events --project my_proj --limit 50 --json"
    ),
    "meta.list-projects": "maxc meta list-projects\nmaxc meta list-projects --json",
    "meta.list-schemas": (
        "maxc meta list-schemas\n"
        "maxc meta list-schemas --project my_proj --json"
    ),
    # ── meta semantic ──────────────────────────────────────────────────────
    "meta.semantic": (
        "maxc semantic annotation set default.orders --desc 'Order facts'\n"
        "maxc semantic annotation get default.orders\n"
        "maxc semantic annotation list-missing\n"
        "maxc semantic annotation clear default.orders"
    ),
    "meta.semantic.set": (
        "maxc semantic annotation set default.orders --desc 'Order facts'\n"
        "maxc semantic annotation set default.orders --use-cases reporting analytics --sample-questions 'top users by revenue'"
    ),
    "meta.semantic.get": (
        "maxc semantic annotation get default.orders\n"
        "maxc semantic annotation get default.orders --json"
    ),
    "meta.semantic.list-missing": (
        "maxc semantic annotation list-missing\n"
        "maxc semantic annotation list-missing --json"
    ),
    "meta.semantic.clear": (
        "maxc semantic annotation clear default.orders --json\n"
        "maxc semantic annotation clear --all --project my_proj --force --json"
    ),
    # ── session ────────────────────────────────────────────────────────────
    "session": (
        "maxc session set --project my_proj\n"
        "maxc session show\n"
        "maxc session unset"
    ),
    "session.set": (
        "maxc session set --project my_proj\n"
        "maxc session set --project my_proj --schema default"
    ),
    "session.show": "maxc session show\nmaxc session show --json",
    "session.unset": "maxc session unset",
    # ── data ───────────────────────────────────────────────────────────────
    "data": (
        "maxc data sample default.orders --rows 10\n"
        "maxc data profile default.orders\n"
        "maxc data download default.orders --output rows.csv"
    ),
    "data.sample": (
        "maxc data sample default.orders --rows 10\n"
        "maxc data sample default.events --partition \"dt='20260101'\" --columns id,name"
    ),
    "data.profile": (
        "maxc data profile default.orders\n"
        "maxc data profile default.events --partition \"dt='20260101'\" --json"
    ),
    "data.upload": (
        "maxc data upload default.orders --file rows.csv --dry-run\n"
        "maxc data upload default.events --file rows.tsv --delimiter $'\\t' --partition \"dt='20260101'\" --create-partition --allow-write"
    ),
    "data.download": (
        "maxc data download default.orders --output rows.csv\n"
        "maxc data download default.orders --output rows.csv --columns id,name --limit 1000"
    ),
    # ── agent ──────────────────────────────────────────────────────────────
    "agent": (
        "maxc agent context\n"
        "maxc agent skill\n"
        "maxc agent skill install claude-code"
    ),
    "agent.context": "maxc agent context\nmaxc agent context --json",
    "agent.doctor": (
        "maxc agent doctor --json\n"
        "maxc agent doctor --online --json"
    ),
    "agent.manifest": "maxc agent manifest --command job.result --json\nmaxc agent manifest --json",
    "agent.skill": "maxc agent skill\nmaxc agent skill --json",
    "agent.skill.install": (
        "maxc agent skill install claude-code\n"
        "maxc agent skill install cursor --invocation aliyun-maxc\n"
        "maxc agent skill install others --dir /path/to/skills"
    ),
    "agent.skill.update": (
        "maxc agent skill update cursor\n"
        "maxc agent skill update --all"
    ),
    "agent.skill.uninstall": "maxc agent skill uninstall cursor --force",
    "agent.skill.list": "maxc agent skill list --json",
    "agent.skill.diff": "maxc agent skill diff cursor --unified",
    "agent.skill.path": "maxc agent skill path cursor\nmaxc agent skill path --source",
    # ── meta cache ─────────────────────────────────────────────────────────
    "meta.cache": (
        "maxc meta cache build --project my_proj\n"
        "maxc meta cache status --project my_proj\n"
        "maxc meta cache clear --project my_proj --dry-run"
    ),
    "meta.cache.build": (
        "maxc meta cache build --project my_proj\n"
        "maxc meta cache build --project my_proj --schema default"
    ),
    "meta.cache.status": (
        "maxc meta cache status --project my_proj --schema default --json\n"
        "maxc meta cache status --project my_proj --build-id --json\n"
        "maxc meta cache status --project my_proj --build-id \"$BUILD_ID\" --json"
    ),
    "meta.cache.clear": (
        "maxc meta cache clear --project my_proj --dry-run\n"
        "maxc meta cache clear --project my_proj --schema default --force"
    ),
}
for operation, public in COMMAND_NAMES.items():
    if operation != public and operation in SAMPLES:
        SAMPLES[public] = SAMPLES[operation].replace(
            "maxc " + operation.replace(".", " "), "maxc " + public.replace(".", " "),
        )
for mode in QUERY_MODES:
    SAMPLES[f"query.{mode}"] = f'maxc query {mode} "SELECT 1"'
