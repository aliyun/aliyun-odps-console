"""Named MaxCompute write commands and their original OpenAPI operations."""

import json
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple


class OpsWrite(NamedTuple):
    contract: str
    action: str
    method: str
    path: str


_PROJECT = "/api/v1/projects/{project_name}"
_QUOTA = "/api/v1/quotas/{quota_nickname}"
_PLANS = _QUOTA + "/plans"
_ROUTING = "/api/v1/quotaRoutingRules"
_REPLICATION = "/api/v1/crossRegionReplications"
_DR = "/api/v1/disasterRecoveries"
_LINKS = "/api/v1/tenants/networklinks"
_TASKS = "/api/v1/maxagent/timeTask"


OPS_WRITES = {
    "meta.project.create": OpsWrite("project_create", "CreateProject", "POST", "/api/v1/projects"),
    "meta.project.update-description": OpsWrite("project_update_description", "UpdateProjectBasicMeta", "PUT", _PROJECT + "/meta"),
    "meta.project.update-properties": OpsWrite("project_update_properties", "UpdateProjectProperties", "PATCH", _PROJECT + "/properties"),
    "meta.project.set-default-quota": OpsWrite("project_update_default_quota", "UpdateProjectDefaultQuota", "PUT", _PROJECT + "/quota"),
    "meta.project.set-status": OpsWrite("project_update_status", "UpdateProjectStatus", "PUT", _PROJECT + "/status"),
    "meta.project.update-security": OpsWrite("project_update_security", "UpdateProjectSecurity", "PUT", _PROJECT + "/security"),
    "meta.project.set-ip-whitelist": OpsWrite("project_update_ip_white_list", "UpdateProjectIpWhiteList", "PUT", _PROJECT + "/ipWhiteList"),
    "meta.project.set-outbound-address": OpsWrite("project_update_outbound_internet_address", "UpdateOutboundInternetAddress", "POST", _PROJECT + "/outboundInternetAddress"),
    "meta.project.set-trusted-projects": OpsWrite("project_update_trusted_projects", "UpdateProjectTrustedProjects", "PUT", _PROJECT + "/trustedProjects"),
    "meta.project.update-tenant-role": OpsWrite("project_update_tenant_role", "UpdateTenantRole", "POST", _PROJECT + "/tenantRoles/{role_name}"),
    "auth.role.create": OpsWrite("project_create_role", "CreateRole", "POST", _PROJECT + "/roles"),
    "auth.role.update": OpsWrite("project_update_role", "UpdateRole", "PUT", _PROJECT + "/roles/{role_name}"),
    "auth.role.update-members": OpsWrite("project_update_users_to_role", "UpdateUsersToRole", "PUT", _PROJECT + "/roles/{role_name}/users"),
    "meta.package.create": OpsWrite("project_create_package", "CreatePackage", "POST", _PROJECT + "/packages"),
    "meta.package.update": OpsWrite("project_update_package", "UpdatePackage", "PUT", _PROJECT + "/packages/{package_name}"),
    "meta.schema.create": OpsWrite("project_create_schema", "CreateSchema", "POST", _PROJECT + "/schemas/{schema_name}"),
    "meta.table.update-lifecycle": OpsWrite("project_update_table_lifecycle", "UpdateTableLifecycle", "PUT", _PROJECT + "/tables/{table_name}/lifecycleConfig"),
    "meta.table.set-storage-tier": OpsWrite("project_set_table_storage_tier", "SetTableStorageTier", "PUT", _PROJECT + "/tables/storageTier"),
    "meta.replication.create": OpsWrite("cross_region_replication_create", "CreateCrossRegionReplication", "POST", _REPLICATION),
    "meta.replication.delete": OpsWrite("cross_region_replication_delete", "DeleteCrossRegionReplication", "DELETE", _REPLICATION + "/{project_name}"),
    "meta.disaster-recovery.create": OpsWrite("disaster_recovery_create", "CreateDisasterRecovery", "POST", _DR),
    "meta.disaster-recovery.delete": OpsWrite("disaster_recovery_delete", "DeleteDisasterRecovery", "DELETE", _DR + "/{project_name}"),
    "meta.network-link.create": OpsWrite("network_link_create", "CreateNetworkLink", "POST", _LINKS),
    "meta.network-link.delete": OpsWrite("network_link_delete", "RemoveNetworkLink", "DELETE", _LINKS + "/{network_link_name}"),
    "quota.plan.create": OpsWrite("quota_plan_create", "CreateQuotaPlan", "POST", _PLANS),
    "quota.plan.update": OpsWrite("quota_plan_update", "UpdateQuotaPlan", "PUT", _PLANS + "/{plan_name}"),
    "quota.plan.delete": OpsWrite("quota_plan_delete", "DeleteQuotaPlan", "DELETE", _PLANS + "/{plan_name}"),
    "quota.schedule.update": OpsWrite("quota_schedule_update", "UpdateQuotaSchedule", "PUT", _QUOTA + "/schedule"),
    "quota.routing-rule.create": OpsWrite("quota_routing_rule_create", "CreateQuotaRoutingRule", "POST", _ROUTING),
    "quota.routing-rule.update": OpsWrite("quota_routing_rule_update", "UpdateQuotaRoutingRule", "PUT", _ROUTING + "/{rule_name}"),
    "quota.routing-rule.delete": OpsWrite("quota_routing_rule_delete", "RemoveQuotaRoutingRule", "DELETE", _ROUTING + "/{rule_name}"),
    "quota.sub-quota.batch-update": OpsWrite("quota_sub_quotas_update", "UpdateSubQuotas", "PUT", _QUOTA + "/subquotas"),
    "schedule.create": OpsWrite("maxagent_time_task_create", "CreateTimeTask", "POST", _TASKS),
    "schedule.update": OpsWrite("maxagent_time_task_update", "UpdateTimeTask", "PUT", _TASKS),
    "schedule.trigger": OpsWrite("maxagent_time_task_trigger", "TriggerTimeTask", "POST", "/api/v1/ai/time-tasks/trigger"),
    "schedule.delete": OpsWrite("maxagent_time_task_delete", "DeleteTimeTask", "DELETE", _TASKS),
}


@lru_cache(maxsize=1)
def ops_write_schemas():
    path = Path(__file__).with_name("ops_write_schemas.json")
    schemas = json.loads(path.read_text(encoding="utf-8"))
    if schemas.keys() != {operation.contract for operation in OPS_WRITES.values()}:
        raise RuntimeError("The Ops write schemas must cover exactly the named commands")
    return schemas
