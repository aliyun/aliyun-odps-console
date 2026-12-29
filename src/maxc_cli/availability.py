"""Which backend plane each public command can route to, and which planes a mode reaches.

Help can only hide what it can name, so this module keeps one route table per
command and derives the plane from the same source-selection helpers the runtime
uses, instead of keeping a second copy of the routing rules. Hiding is
presentation-only: every parser stays in its parent's ``choices``, so a hidden
command still runs and still reports its real error.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ODPS = "odps"
TUNNEL = "tunnel"
POP = "pop"
BSS = "bss"
DATAWORKS = "dataworks"
CATALOG = "catalog"
MCP = "mcp"
LOCAL = "local"
# An operation nobody classified yet. Help keeps it visible; the drift test
# fails on it, so the gap is fixed in the table rather than hidden from users.
UNCLASSIFIED = "unclassified"

PLANES = (ODPS, TUNNEL, POP, BSS, DATAWORKS, CATALOG, MCP, LOCAL, UNCLASSIFIED)
# The internal network serves the ODPS front end and Tunnel directly. Signed
# Internal routing for OpenAPI, BSS, DataWorks and the MaxAgent MCP gateway
# needs an operator-selected host. Catalog-backed semantics stay unavailable.
_ALWAYS_REACHABLE = frozenset({ODPS, TUNNEL, LOCAL, UNCLASSIFIED})
_OVERRIDABLE = (POP, BSS, DATAWORKS, MCP)

_POP_ENV = ("MAXCOMPUTE_OPENAPI_ENDPOINT", "MAXC_OPS_MAXCOMPUTE_ENDPOINT")
_BSS_ENV = ("MAXCOMPUTE_BSS_ENDPOINT", "MAXC_OPS_BSS_ENDPOINT")
_MCP_ENV = ("MAXC_MCP_ENDPOINT",)


def _action(name: str) -> tuple[str, ...]:
    return ("action", name)


def _bss(name: str) -> tuple[str, ...]:
    return ("bss", name)


def _detail(operation: str, section: str) -> tuple[str, ...]:
    return ("detail", operation, section)


# Reads the MaxCompute front end through the ODPS client instead of a signed action.
_CLIENT: tuple[str, ...] = ("client",)

# Every Ops read outside `SOURCES`, with every action its reader can issue.
# Naming the actions keeps the plane derived: an action that later joins
# NATIVE_READS reclassifies here without a table edit.
OPS_READ_ROUTES: dict[str, tuple[tuple[str, ...], ...]] = {
    "agent_schedule_get": (_action("GetTimeTask"), _action("ListTimeTask"), _action("ListTimeTaskExecution")),
    "auto_cluster_inventory_list": (_action("ListAutoClusterInfo"), _action("ListAutoClusterInfoByProject")),
    "auto_cluster_recommendations_list": (_action("ListAutoClusterSuggestionByProject"),),
    "billing_actual_query": (_bss("DescribeInstanceBill"), _bss("QuerySettleBill")),
    "billing_charges_query": (_action("SumBills"), _action("SumDailyBillsByItem")),
    "billing_daily_summary": (_action("SumBillsByDate"),),
    "billing_metering_get": (
        _action("SumComputeMetricsByRecord"),
        _action("SumComputeMetricsByUsage"),
        _action("ListComputeMetricsByInstance"),
        _action("ListComputeMetricsBySignature"),
    ),
    "current_principal_grants_get": (_CLIENT,),
    "job_count": (_CLIENT, _action("GetJobCount")),
    "job_execution_evidence_get": (
        _action("GetJobInfo"),
        _action("GetTaskType"),
        _action("GetMatrixByParserTypeAndId"),
        _action("GetOperationHistory"),
        _action("GetSubStatusHistory"),
    ),
    "job_quota_usage": (_action("GetJobAnalyzeQuotaUsage"),),
    "job_compare": (_action("GetJobInfo"),),
    "quota_distribution": (_action("GetJobAnalyzeQuotaDistribution"),),
    "project_snapshot_get": (("pop", "GetProject"),),
    "job_metrics_query": (_action("ListJobMetric"),),
    "job_anomaly_list": (_action("ListAnomalyJobInfos"),),
    "job_snapshot_list": (_action("ListJobSnapshotInfos"),),
    "job_top_list": (_action("ListJobInfos"),),
    "mv_observations_list": (_action("ListMaterializedViews"),),
    "mv_recommendation_utility_get": (_detail("mv_details_get", "recommendation-utility"),),
    "mv_recommendations_list": (_action("ListMvRecommendations"), _action("ListProjectMvRecommendations")),
    "periodic_task_get": (_action("GetPeriodicTask"),),
    "periodic_task_job_list": (_action("ListPeriodicTaskJobs"),),
    "periodic_tasks_list": (_action("ListPeriodicTasks"),),
    "project_acl_get": (_action("GetAclAuthInfo"),),
    "project_audit_read": (
        _action("ListProjectUsers"),
        _action("ListRoles"),
        _action("ListTenantRoles"),
        _action("ListUsersByRole"),
    ),
    "project_role_policy_get": (_action("GetRolePolicy"),),
    "project_user_permissions_get": (_action("ListUserPermissionsByProject"),),
    "project_users_list": (_action("PageQueryProjectUserInfo"),),
    "quota_config_get": (_CLIENT, _action("QueryQuota")),
    "quota_ha_restore_plan": (_action("QueryQuota"), _action("GetEffectivePlan"), _action("ListQuotasPlans"),
                              _action("GetQuotaPlan"), _action("GetQuotaSchedule")),
    "quota_list": (_CLIENT, _action("ListQuotas")),
    "quota_metrics_query": (_action("QueryQuotaMetric"),),
    "sql_ai_tuning_read": (
        _action("GetSqlAiTuningStats"),
        _action("GetMaxAgentQuotaUsageDetailStatistics"),
        _action("GetSqlAiTuningSavingsRanking"),
        _action("ListSqlAiTuningTopJobs"),
    ),
    "storage_recommendations_list": (
        _action("GetStorageSuggestionByProject"),
        _action("GetStorageSuggestionSummaryByProject"),
    ),
    "storage_trend_get": (
        _action("QueryStorageMetric"),
        _action("SumStorageMetricsByDate"),
        _action("SumStorageMetricsByType"),
    ),
    "storage_usage_query": (_action("GetStorageSizeSummary"), _action("ListStorageTablesInfo")),
    "table_grants_get": (_CLIENT,),
    "trusted_projects_list": (_action("GetTrustedProjects"),),
    "tunnel_detail_get": (_action("QueryTunnelMetricDetail"),),
    "tunnel_metrics_query": (_action("QueryTunnelMetric"),),
}

# Commands that do not route through an Ops source and are not plain front-end
# or local work. A command with more than one plane stays visible: only a
# command whose every route is unreachable is hidden.
COMMAND_PLANES: dict[str, frozenset[str]] = {
    "agent.mcp.serve": frozenset({MCP}),
    "catalog.column.lineage": frozenset({DATAWORKS}),
    "dataworks.node.plan": frozenset({DATAWORKS}),
    "dataworks.node.save": frozenset({DATAWORKS}),
    "dataworks.column.lineage": frozenset({DATAWORKS}),
    "dataworks.table.outputs": frozenset({DATAWORKS}),
    "dataworks.table.lineage": frozenset({DATAWORKS}),
    "dataworks.table.code": frozenset({DATAWORKS}),
    "dataworks.task.code": frozenset({DATAWORKS}),
    "dataworks.task.dependencies": frozenset({DATAWORKS}),
    "dataworks.task.operations": frozenset({DATAWORKS}),
    "dataworks.instance.code": frozenset({DATAWORKS}),
    "dataworks.instance.operations": frozenset({DATAWORKS}),
    "dataworks.node.list": frozenset({DATAWORKS}),
    "dataworks.node.dependencies": frozenset({DATAWORKS}),
    "dataworks.node.code": frozenset({DATAWORKS}),
    "dataworks.node.versions": frozenset({DATAWORKS}),
    "dataworks.node.diff": frozenset({DATAWORKS}),
    "dataworks.workflow.list": frozenset({DATAWORKS}),
    "dataworks.workflow.get": frozenset({DATAWORKS}),
    "dataworks.deployment.list": frozenset({DATAWORKS}),
    "dataworks.function.list": frozenset({DATAWORKS}),
    "dataworks.function.get": frozenset({DATAWORKS}),
    "dataworks.resource.list": frozenset({DATAWORKS}),
    "dataworks.resource.get": frozenset({DATAWORKS}),
    "dataworks.datasource.list": frozenset({DATAWORKS}),
    "dataworks.node.get": frozenset({DATAWORKS}),
    "dataworks.sync.plan": frozenset({DATAWORKS}),
    "dataworks.sync.create": frozenset({DATAWORKS}),
    "dataworks.deployment.submit": frozenset({DATAWORKS}),
    "dataworks.deployment.status": frozenset({DATAWORKS}),
    "dataworks.deployment.resume": frozenset({DATAWORKS}),
    "dataworks.deployment.verify": frozenset({DATAWORKS}),
    "dataworks.workspace.list": frozenset({DATAWORKS}),
    "dataworks.workspace.get": frozenset({DATAWORKS}),
    "dataworks.task.list": frozenset({DATAWORKS}),
    "dataworks.instance.list": frozenset({DATAWORKS}),
    "dataworks.instance.get": frozenset({DATAWORKS}),
    "dataworks.instance.dependencies": frozenset({DATAWORKS}),
    "dataworks.instance.trace": frozenset({DATAWORKS}),
    "dataworks.instance.compare": frozenset({DATAWORKS, LOCAL}),
    "dataworks.quality.scans": frozenset({DATAWORKS}),
    "dataworks.quality.runs": frozenset({DATAWORKS}),
    "dataworks.quality.get": frozenset({DATAWORKS}),
    "catalog.table.lineage": frozenset({DATAWORKS}),
    "catalog.table.outputs": frozenset({DATAWORKS}),
    "job.diagnose": frozenset({ODPS, MCP}),
    "job.logview.save": frozenset({POP}),
    "job.rules": frozenset({POP}),
    "knowledge.ask": frozenset({MCP}),
    "knowledge.search": frozenset({MCP}),
    "project.get": frozenset({ODPS, POP}),
    "project.enable-schema": frozenset({ODPS, POP}),
    "quota.analysis.assess": frozenset({POP}),
    "quota.analysis.demand": frozenset({POP}),
    "quota.analysis.recommend": frozenset({POP}),
    "quota.analysis.resume": frozenset({POP}),
    "semantic.context.search": frozenset({CATALOG}),
    "semantic.package.apply": frozenset({CATALOG}),
    "semantic.package.create": frozenset({CATALOG}),
    "semantic.package.delete": frozenset({CATALOG}),
    "semantic.package.diff": frozenset({CATALOG}),
    "semantic.package.export": frozenset({CATALOG}),
    "semantic.package.get": frozenset({CATALOG}),
    "semantic.package.list": frozenset({CATALOG}),
    "semantic.package.publish": frozenset({CATALOG}),
    "semantic.package.revisions": frozenset({CATALOG}),
    "semantic.suggestions.apply": frozenset({CATALOG}),
    "semantic.suggestions.generate": frozenset({CATALOG}),
    "semantic.suggestions.status": frozenset({CATALOG}),
    "tenant.settings.get": frozenset({POP}),
    "tenant.settings.set": frozenset({POP}),
}


@dataclass(frozen=True)
class Availability:
    """The mode the config selects, plus the operator-selected hosts that mode can use."""

    mode: str = "public"
    overrides: Mapping[str, bool] = field(default_factory=dict)

    def reaches(self, plane: str) -> bool:
        if self.mode != "internal" or plane in _ALWAYS_REACHABLE:
            return True
        return bool(self.overrides.get(plane))


def _env_set(names: Iterable[str]) -> bool:
    return any((os.environ.get(name) or "").strip() for name in names)


def peek_availability(argv: Sequence[str], *, cwd: Path | None = None) -> Availability:
    """Read the mode and endpoint overrides help rendering needs, without a backend.

    Help must render even when the configuration is unusable, so a config error
    falls back to the public mode instead of failing the invocation.
    """
    from .commands.registry import _CONFIG_ENV
    from .config import load_config
    from .exceptions import MaxCError

    explicit: Path | None = None
    for index, token in enumerate(argv):
        if token == "--config" and index + 1 < len(argv):
            explicit = Path(argv[index + 1])
        elif token.startswith("--config="):
            explicit = Path(token.split("=", 1)[1])
    if explicit is None and os.environ.get(_CONFIG_ENV):
        explicit = Path(os.environ[_CONFIG_ENV])

    mode = "public"
    mcp_endpoint = None
    try:
        config = load_config(cwd or Path.cwd(), explicit)
    except (MaxCError, OSError, ValueError):
        config = None
    if config is not None:
        mode = config.mode
        mcp_endpoint = config.mcp.endpoint
    return Availability(
        mode=mode,
        overrides={
            POP: _env_set(_POP_ENV),
            BSS: _env_set(_BSS_ENV),
            DATAWORKS: _env_set(("MAXCOMPUTE_DATAWORKS_ENDPOINT",)),
            MCP: bool(mcp_endpoint) or _env_set(_MCP_ENV),
        },
    )


def _action_plane(action: str, path: str = "") -> str:
    from .backends.fe.resources import FE as FE_PROVIDER
    from .backends.tunnel.preview import TUNNEL as TUNNEL_PROVIDER
    from .workflows.operation_sources import OperationSources

    source = OperationSources.native_read_source(action, path)
    if source == TUNNEL_PROVIDER:
        return TUNNEL
    if source == FE_PROVIDER:
        return ODPS
    return POP


def _detail_planes(operation: str, section: str | None) -> frozenset[str]:
    from .workflows.operation_details import SOURCES

    sections = SOURCES.get(operation) or {}
    selected = [section] if isinstance(section, str) and section in sections else sorted(sections)
    return frozenset(_action_plane(sections[name][0], sections[name][1]) for name in selected)


def _route_planes(route: tuple[str, ...]) -> frozenset[str]:
    kind = route[0]
    if kind == "action":
        return frozenset({_action_plane(route[1])})
    if kind == "pop":
        return frozenset({POP})
    if kind == "bss":
        return frozenset({BSS})
    if kind == "client":
        return frozenset({ODPS})
    if kind == "detail":
        return _detail_planes(route[1], route[2])
    raise ValueError(f"Unknown route kind: {kind}")


def ops_read_planes(operation: str | None, section: str | None = None) -> frozenset[str]:
    """Every plane one Ops read can reach, across its default route and its sections."""
    from .workflows.operation_details import SOURCES

    if operation in SOURCES:
        return _detail_planes(operation, section)
    routes = OPS_READ_ROUTES.get(operation or "")
    if routes is None:
        return frozenset({UNCLASSIFIED})
    planes: set[str] = set()
    for route in routes:
        planes |= _route_planes(route)
    return frozenset(planes)


def ops_write_planes(command: str) -> frozenset[str]:
    from .backends.fe.resource_writes import NATIVE_WRITES
    from .contracts.resource_writes import OPS_WRITES

    operation = OPS_WRITES.get(command)
    if operation is None:
        return frozenset({UNCLASSIFIED})
    return frozenset({ODPS if operation.action in NATIVE_WRITES else POP})


def _view_planes(target: argparse.ArgumentParser) -> set[str]:
    planes: set[str] = set()
    for defaults, section in (target.get_default("command_views") or {}).values():
        operation = (defaults or {}).get("operation")
        if operation is not None:
            planes |= ops_read_planes(operation, section)
    return planes


def command_planes(target: argparse.ArgumentParser, command: str) -> frozenset[str]:
    """Every backend plane one mounted command can route to."""
    from .contracts.resource_writes import OPS_WRITES

    resolved = target.get_default("resolved_command")
    if resolved in OPS_WRITES:
        return ops_write_planes(resolved)
    operation = target.get_default("operation")
    if operation is not None:
        planes = set(ops_read_planes(operation, target.get_default("request_section")) | _view_planes(target))
    else:
        from .commands.policy import _LOCAL_ONLY_COMMANDS

        planes = set(COMMAND_PLANES.get(command, ()))
        if command not in COMMAND_PLANES:
            planes.add(LOCAL if resolved in _LOCAL_ONLY_COMMANDS else ODPS)
        planes |= _view_planes(target)
    if target.get_default("command_key_view"):
        # `--key` reads one raw project property through the native front end.
        planes.add(ODPS)
    return frozenset(planes)


def _has_subcommands(parser: argparse.ArgumentParser) -> bool:
    return any(isinstance(action, argparse._SubParsersAction) for action in parser._actions)


def _prune(
    parser: argparse.ArgumentParser,
    availability: Availability,
    path: tuple[str, ...],
    hidden: dict[str, list[str]],
) -> int:
    """Drop unreachable commands from every listing; return the visible leaf count."""
    visible = 0
    for action in parser._actions:
        if not isinstance(action, argparse._SubParsersAction):
            continue
        kept = []
        for pseudo in action._choices_actions:
            child = action.choices.get(pseudo.dest)
            if child is None:
                kept.append(pseudo)
                continue
            child_path = (*path, pseudo.dest)
            if child.get_default("handler") is not None:
                command = ".".join(child_path)
                planes = command_planes(child, command)
                if not any(availability.reaches(plane) for plane in planes):
                    hidden[command] = sorted(planes)
                    continue
                visible += 1
                kept.append(pseudo)
                continue
            child_visible = _prune(child, availability, child_path, hidden)
            if child_visible == 0 and _has_subcommands(child):
                continue
            visible += child_visible
            kept.append(pseudo)
        action._choices_actions = kept
    return visible


def apply_help_visibility(
    parser: argparse.ArgumentParser,
    availability: Availability,
) -> dict[str, Any]:
    """Hide unreachable commands from help listings only; execution is untouched."""
    hidden: dict[str, list[str]] = {}
    _prune(parser, availability, (), hidden)
    summary = {
        "mode": availability.mode,
        "endpoint_overrides": {
            plane: bool(availability.overrides.get(plane)) for plane in _OVERRIDABLE
        },
        "hidden_commands": sorted(hidden),
    }
    parser._maxc_availability = summary  # read by `agent manifest`
    return summary


def manifest_summary(parser: argparse.ArgumentParser) -> dict[str, Any]:
    """Top-level availability for `agent manifest`; the public listing stays minimal."""
    summary = getattr(parser, "_maxc_availability", None)
    if summary is None or summary["mode"] == "public":
        return {"mode": "public"}
    return summary


def manifest_availability(
    parser: argparse.ArgumentParser,
    command: str,
    target: argparse.ArgumentParser,
) -> dict[str, Any] | None:
    """Per-command availability for `agent manifest`, or None when nothing is hidden."""
    summary = getattr(parser, "_maxc_availability", None)
    if summary is None or summary["mode"] == "public":
        return None
    planes = command_planes(target, command)
    availability = Availability(mode=summary["mode"], overrides=summary["endpoint_overrides"])
    return {
        "mode": summary["mode"],
        "planes": sorted(planes),
        "reachable": any(availability.reaches(plane) for plane in planes),
        "listed_in_help": command not in set(summary["hidden_commands"]),
    }
