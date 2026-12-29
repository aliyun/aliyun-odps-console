"""The quota command tree and its resource registrations."""

from ..contracts.resource_writes import OPS_WRITES
from .registry import _add_required_subparsers, _make_parser
from .resource import _add_ops_command, _add_ops_write_leaf

_DETAIL_READS = {
    "quota.plan.list": ("quota_details_get", "plans", "List plans for an exact compute Quota"),
    "quota.plan.get": ("quota_details_get", "plan", "Read a named Quota plan"),
    "quota.effective-plan.get": ("quota_details_get", "effective-plan", "Read the effective Quota plan"),
    "quota.schedule.get": ("quota_details_get", "schedule", "Read the Quota schedule"),
    "quota.routing-rule.list": ("quota_details_get", "routing-rules", "List routing rules for an exact Quota path"),
    "quota.routing-rule.get": ("quota_details_get", "routing-rule", "Read a named Quota routing rule"),
    "quota.active-projects": ("quota_details_get", "active-projects", "List recently active projects for a Quota"),
}


def register(subparsers):
    category = _make_parser(subparsers, "quota", "quota", help="Read quota information")
    children = _add_required_subparsers(category, dest="quota_command")
    for name, operation, summary in (
        ("list", "quota_list", "List caller-visible compute or Tunnel Quotas"),
        ("get", "quota_config_get", "Read the basic configuration of an exact compute Quota"),
    ):
        child = _add_ops_command(children, name, f"quota.{name}", operation, summary)
        child.add_argument("--project", help="MaxCompute project used as the Quota lookup scope")
        if name == "get":
            child.add_argument("--name", help="Exact compute Quota nickname or internal name")
            child.add_argument("--parent", help="Exact parent Quota nickname or internal name")
    _add_ops_command(children, "distribution", "quota.distribution", "quota_distribution",
                     "Read running and waiting jobs by priority at a Quota sample time")
    _add_ops_command(children, "metrics", "quota.metrics", "quota_metrics_query",
             "Read CPU and memory metrics for an exact compute Quota")

    restore = _make_parser(children, "ha-restore", "quota.ha-restore",
                           help="Plan an exact Standard to HA Quota restore")
    restore_commands = _add_required_subparsers(restore, dest="quota_restore_command")
    _add_ops_command(restore_commands, "plan", "quota.ha-restore.plan", "quota_ha_restore_plan",
                     "Compare two exact primary Quotas and return the next reviewed restore step")

    from .quota_analysis import register_analysis

    register_analysis(children)

    effective_plan = _make_parser(children, "effective-plan", "quota.effective-plan",
                                  help="Read the current effective Quota plan")
    resources = {
        "quota": children,
        "quota.effective-plan": _add_required_subparsers(effective_plan, dest="quota_effective_plan_command"),
    }
    for resource in ("plan", "schedule", "routing-rule", "sub-quota"):
        path = f"quota.{resource}"
        parent = _make_parser(children, resource, path, help=f"Manage {resource.replace('-', ' ')} resources")
        resources[path] = _add_required_subparsers(parent, dest="ops_write_operation")
    for command, operation in OPS_WRITES.items():
        if command.startswith("quota."):
            parent, _, verb = command.rpartition(".")
            _add_ops_write_leaf(resources[parent], verb, command, operation)
    for command, (operation, section, summary) in _DETAIL_READS.items():
        parent, _, verb = command.rpartition(".")
        _add_ops_command(resources[parent], verb, command, operation, summary).set_defaults(request_section=section)
