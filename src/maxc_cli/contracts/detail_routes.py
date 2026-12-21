"""Shared read routes for CLI arguments and source validation."""

import re


def route_fields(route):
    """Return URL keys, query keys, required keys and paging style in source order."""
    _, template, spec = route
    path_keys = re.findall(r"{([a-zA-Z]+)}", template)
    tokens = spec.split()
    query_keys = [token.rstrip("*") for token in tokens if not token.startswith("@")]
    required = [*path_keys, *(token[:-1] for token in tokens if token.endswith("*"))]
    paging = next((token for token in tokens if token.startswith("@")), None)
    return path_keys, query_keys, required, paging


# Each branch selects a fixed, read-only API. Parameter names in the right
# column are the service's query parameters, with a trailing * when required.
SOURCES = {
    "quota_details_get": {
        "plans": ("ListQuotasPlans", "/api/v1/quotas/{nickname}/plans", ""),
        "plan": ("GetQuotaPlan", "/api/v1/quotas/{nickname}/plans/{planName}", ""),
        "effective-plan": ("GetEffectivePlan", "/api/v1/quotas/{nickname}/effectivePlan/", ""),
        "schedule": ("GetQuotaSchedule", "/api/v1/quotas/{nickname}/schedule", "displayTimezone"),
        "routing-rules": ("ListQuotaRoutingRules", "/api/v1/quotaRoutingRules", "quotaPath* pathType"),
        "routing-rule": ("GetQuotaRoutingRule", "/api/v1/quotaRoutingRules/{ruleName}", "quotaPath* pathType"),
        "active-projects": ("ListQuotaRecentlyActiveProjects", "/api/v1/quotas/{nickname}/recentlyActiveProjects", ""),
    },
    "storage_details_get": {
        "amount": ("GetStorageAmountSummary", "/api/v1/observations/analysis/storage/amount", "date*"),
        "compare": ("GetStorageSummaryCompared", "/api/v1/observations/analysis/storage/{type}/compared", "beginDate* endDate*"),
        "projects": ("ListStorageProjectsInfo", "/api/v1/observations/analysis/storage/projectsInfo", "date* projectPrefix recentDays @number"),
        "partitions": ("ListStoragePartitionsInfo", "/api/v1/observations/analysis/storage/projects/{project}/tables/{table}/partitionsInfo", "date* schema partitionPrefix @number"),
        "partition": ("ListStoragePartitionsInfo", "/api/v1/observations/analysis/storage/projects/{project}/tables/{table}/partitionsInfo", "date* schema partitionName* @number"),
        "suggestion": ("GetStorageSuggestionByProject", "/api/v1/observations/analysis/storage/cost/{project}/info", "schema table* partition type suggestType @number"),
        "tenant-suggestion-summary": ("GetStorageSuggestionSummary", "/api/v1/observations/analysis/storage/cost/summary", ""),
        "tenant-suggestion-projects": ("GetStorageSuggestion", "/api/v1/observations/analysis/storage/cost/info", "projectPrefix orderColumn ascOrder @number"),
        "estimate": ("GetStorageSuggestionEstimateInfo", "/api/v1/observations/analysis/storage/cost/{project}/estimateInfo", "schema table* partition type suggestType dayToLowFrequency* dayToLongTerm* @number"),
        "estimate-summary": ("GetStorageSuggestionEstimateSummary", "/api/v1/observations/analysis/storage/cost/{project}/estimateSummary", "dayToLowFrequency* dayToLongTerm*"),
    },
    "auto_cluster_details_get": {
        "table": ("GetAutoClusterInfo", "/api/v1/projects/{project}/tables/{table}/autoCluster/info", "schema sinceCreated"),
        "suggestion": ("GetAutoClusterSuggestion", "/api/v1/projects/{project}/tables/{table}/autoCluster/suggestion", "schema date"),
        "tenant-recommendations": ("ListAutoClusterSuggestion", "/api/v1/projects/autoCluster/suggestion", "date @number"),
        "utility": ("GetAutoClusterUtilityByProject", "/api/v1/projects/{project}/autoCluster/utility", "sinceCreated table"),
        "estimated-utility": ("GetAutoClusterEstimatedUtilityByProject", "/api/v1/projects/{project}/autoCluster/estimatedUtility", "table date"),
        "tenant-utility": ("GetAutoClusterUtility", "/api/v1/projects/autoCluster/utility", "sinceCreated"),
        "tenant-estimated-utility": ("GetAutoClusterEstimatedUtility", "/api/v1/projects/autoCluster/estimatedUtility", "date"),
        "jobs": ("ListAutoClusterJobInfo", "/api/v1/projects/{project}/tables/{table}/autoCluster/jobInfo", "schema sinceCreated @number"),
        "suggestion-jobs": ("ListAutoClusterSuggestionJobInfo", "/api/v1/projects/{project}/tables/{table}/autoCluster/suggestion/jobInfo", "schema date @number"),
    },
    "mv_details_get": {
        "view": ("GetMaterializedView", "/api/v2/projects/{project}/materializedViews/{name}", "schema"),
        "status": ("GetMaterializedViewStatus", "/api/v2/projects/{project}/materializedViews/{name}/status", "schema instanceId"),
        "utility": ("GetMaterializedViewsUtilityByProject", "/api/v2/projects/{project}/materializedViewsUtility", "sinceCreated*"),
        "tenant-utility": ("GetMaterializedViewsUtility", "/api/v2/projects/materializedViewsUtility", "sinceCreated*"),
        "auto-views": ("ListAutoMvByProject", "/api/v2/projects/{project}/autoMv/info", "from* to* @number"),
        "tenant-auto-views": ("ListAutoMv", "/api/v2/projects/autoMv/info", "from* to* @number"),
        "auto-projects": ("ListAutoMvProjects", "/api/v2/projects/autoMv/properties", "prefix @marker"),
        "auto-view": ("GetAutoMvDetail", "/api/v2/projects/{project}/autoMv/{name}/detail", "schema"),
        "auto-trend": ("GetAutoMvUtilityTrendByProject", "/api/v2/projects/{project}/autoMv/trend", "from* to* type* isAccumulate*"),
        "auto-utility": ("GetAutoMvUtilityByProject", "/api/v2/projects/{project}/autoMv/utility", "from* to*"),
        "tenant-auto-utility": ("GetAutoMvUtility", "/api/v2/projects/autoMv/utility", "from* to*"),
        "recommendation": ("GetMvRecommendationByProject", "/api/v2/mvRecommendations/{id}/projects/{project}", "createDate*"),
        "project-recommendation": ("GetProjectMvRecommendation", "/api/v2/projects/{project}/mvRecommendations/{id}", "createDate*"),
        "recommendation-utility": ("GetMvRecommendationsUtilityByProject", "/api/v2/projects/{project}/mvRecommendationsUtility", ""),
        "tenant-recommendation-utility": ("GetMvRecommendationsUtility", "/api/v2/projects/mvRecommendationsUtility", ""),
        "recommendation-projects": ("GetMvRecommendation", "/api/v2/mvRecommendations/{id}/projects", "@number"),
        "jobs": ("ListMaterializedViewJobInfo", "/api/v2/projects/{project}/materializedViews/{name}/jobs", "from @number"),
        "recommendation-jobs": ("ListMvRecommendationJobInfo", "/api/v2/projects/{project}/mvRecommendations/{id}/jobs", "from @number"),
    },
    "audit_details_get": {
        "tenant-settings": ("GetTenantSetting", "/api/v1/tenants/settings", ""),
        "tenant-info": ("GetTenant", "/api/v1/tenants", ""),
        "registered-users": ("ListUsers", "/api/v1/users", "@number"),
        "tenant-users": ("ListTenantUsers", "/api/v1/tenants/users", ""),
        "tenant-user": ("GetTenantUser", "/api/v1/tenants/user", "accountId*"),
        "tenant-role-inventory": ("ListAllTenantRoles", "/api/v1/tenants/roles", ""),
        "tenant-roles": ("ListTenantRoles", "/api/v1/projects/{project}/tenantRoles", ""),
        "tenant-role-policy": ("GetTenantRolePolicy", "/api/v1/tenants/roles/{roleName}/policy", ""),
        "role-acl": ("GetRoleAcl", "/api/v1/projects/{project}/roles/{roleName}/roleAcl", ""),
        "role-object-acl": ("GetRoleAclOnObject", "/api/v1/projects/{project}/roles/{roleName}/acl", "objectName* objectType* schema"),
        "role-members": ("ListUsersByRole", "/api/v1/projects/{project}/roles/{roleName}/users", ""),
    },
    "catalog_details_get": {
        "table-metadata": ("GetTableInfo", "/api/v1/projects/{project}/tables/{table}", "schemaName*"),
        "table-preview": ("PreviewTable", "/api/v1/projects/{project}/tables/{table}/rows", "schemaName* maxItem*"),
        "resources": ("ListResources", "/api/v1/projects/{project}/resources", "schema name @marker"),
        "resource": ("GetResourceInfo", "/api/v1/projects/{project}/resources/{resourceName}", "schemaName"),
        "packages": ("ListPackages", "/api/v1/projects/{project}/packages", ""),
        "package": ("GetPackage", "/api/v1/projects/{project}/packages/{packageName}", "sourceProject"),
    },
    "project_controls_get": {
        "project-inventory": ("ListProjects", "/api/v1/projects", "prefix quotaNickName @marker"),
        "properties": ("GetProjectProperties", "/api/v1/projects/{project}/properties", ""),
        "status": ("GetProject", "/api/v1/projects/{project}", ""),
        "quota-binding": ("GetProject", "/api/v1/projects/{project}", ""),
        "multi-az": ("GetIfSupportMultiAz", "/api/v1/projects/multiAz/support", ""),
        "user": ("GetUserInfoByProject", "/api/v1/projects/{project}/usersInfo/{userId}", ""),
        "egress": ("ListOutboundInternetAddress", "/api/v1/projects/{project}/outboundInternetAddress", ""),
        "external-projects": ("ListExternalProject", "/api/v1/externalProjects", "projectLike @marker"),
        "external-project": ("GetExternalProject", "/api/v1/externalProjects/{project}", ""),
    },
    "resilience_get": {
        "replication-regions": ("ListAvailableReplicationRegions", "/api/v1/crossRegionReplications/{project}/availableReplicationRegions", ""),
        "replications": ("ListCrossRegionReplications", "/api/v1/crossRegionReplications", "project* @number"),
        "replication": ("GetCrossRegionReplication", "/api/v1/crossRegionReplications/{project}", "backupRegion"),
        "replication-trends": ("GetCrossRegionReplicationTrends", "/api/v1/crossRegionReplications/{project}/repTrends", "backupRegion* startDate* endDate*"),
        "replication-tables": ("ListCrossRegionRepTables", "/api/v1/crossRegionReplications/{project}/tables", "backupRegion* schema table @number"),
        "replication-partitions": ("ListCrossRegionRepPartitions", "/api/v1/crossRegionReplications/{project}/{table}/partitions", "backupRegion* schema partitionName @number"),
        "disaster-recoveries": ("ListDisasterRecoveries", "/api/v1/disasterRecoveries", "project* @number"),
        "disaster-zones": ("ListDisasterRecoveryAz", "/api/v1/disasterRecoveries/{project}/az", ""),
        "disaster-recovery": ("GetDisasterRecovery", "/api/v1/disasterRecoveries/{project}", ""),
        "disaster-tables": ("ListDisasterRecoveryTables", "/api/v1/disasterRecoveries/{project}/tables", "schema table @number"),
        "disaster-partitions": ("ListDisasterRecoveryPartitions", "/api/v1/disasterRecoveries/{project}/tables/{table}/partitions", "schema partitionName @number"),
        "disaster-progress": ("ListProjectDrProgress", "/api/v1/disasterRecoveriesProgress", "project* @number"),
    },
    "tenant_binding_get": {
        "object": ("ListTenantObjectBindings", "/api/v1/tenants/objectBindings", "name* type* @marker"),
        "project": ("ListTenantObjectBindings", "/api/v1/tenants/objectBindings", "name* type* @marker"),
    },
    "environment_get": {
        "network-links": ("ListNetworkLinks", "/api/v1/tenants/networklinks", ""),
        "network-link": ("GetNetworkLink", "/api/v1/tenants/networklinks/{networkLinkName}", ""),
        "endpoints": ("ListEndpointByRegion", "/api/v1/endpoints", ""),
        "images": ("ListImages", "/api/v1/images", "prefix type @marker"),
        "builtin-images": ("ListBuiltinImages", "/api/v1/builtinImages", "prefix @marker"),
    },
}
