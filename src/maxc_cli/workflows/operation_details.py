"""Scoped reads for the additional Ops views supplied by TopConsole."""

import json
import os
import re
from datetime import date
from urllib.parse import quote

from ..contracts.pagination import collection_cursor, source_cursor, source_token
from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    NotFoundError,
    PermissionDeniedError,
    ValidationError,
)
from .operation_sources import OperationSources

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


def _query_value(key, value, *, compact_date=False):
    if key == "maxItem":
        if type(value) is not int or not 1 <= value <= 100:
            raise ValidationError("Use a preview limit from 1 to 100 rows.")
        return value
    from .operations import path_id, short_name, source_id

    if key in {"project", "sourceProject", "table", "schema"}:
        return short_name(value)
    if key in {"partitionName", "partitionPrefix"}:
        return source_id(value)
    if key in {"startDate", "endDate"} and not compact_date:
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValidationError("Use a calendar day in yyyy-MM-dd format.")
        try:
            date.fromisoformat(value)
        except ValueError as error:
            raise ValidationError("Use a valid calendar day.") from error
        return value
    if key == "backupRegion":
        if not isinstance(value, str) or not re.fullmatch(r"[a-z][a-z0-9-]{1,62}", value):
            raise ValidationError("Use the exact source backup region ID.")
        return value
    if key in {"sinceCreated", "isAccumulate", "ascOrder"}:
        if type(value) is not bool:
            raise ValidationError(f"{key} must be a boolean.")
    elif key in {"recentDays", "dayToLowFrequency", "dayToLongTerm"}:
        if type(value) is not int or not 1 <= value <= 3650:
            raise ValidationError(f"{key} must be from 1 to 3650.")
    elif key in {"date", "beginDate", "endDate", "from", "to", "createDate"}:
        try:
            if not isinstance(value, str) or not re.fullmatch(r"\d{4}-?\d{2}-?\d{2}", value):
                raise ValueError()
            parsed = date.fromisoformat(value if "-" in value else f"{value[:4]}-{value[4:6]}-{value[6:]}")
        except ValueError as exc:
            raise ValidationError(f"{key} must be a valid source date.") from exc
        if compact_date or key in {"from", "to", "createDate"}:
            return parsed.strftime("%Y%m%d")
    else:
        path_id(value) if key != "quotaPath" else _quota_path(value)
    return value


def _quota_path(value):
    from .operations import path_id

    if not isinstance(value, str) or value.count("#") != 1:
        raise ValidationError("Use the exact parent#child Quota nickname path.")
    for nickname in value.split("#"):
        path_id(nickname)
    return value


def _source_result(api, action, path, target, query, *, method="GET", body=None, binding=None, paging=None,
                   allow_missing_data=False):
    envelope = api.read(action, path, method=method, query=query, body=body)
    data = envelope.get("data")
    provenance = api.provenance(action, envelope.get("requestId"), service=envelope.get("_provider", "MaxCompute"))
    error_context = {"action": action, "requestId": provenance.get("requestId")}
    if data is None and not allow_missing_data:
        raise NotFoundError("The source did not return the requested object.",
                            context=error_context)
    multi_az = action == "GetIfSupportMultiAz" and type(data) is bool
    missing_data = data is None and allow_missing_data
    if (not (multi_az or missing_data) and not isinstance(data, (dict, list, str))
            or len(json.dumps(data, ensure_ascii=False).encode()) > 1024 * 1024):
        raise BackendConnectionError("The source returned unsupported or oversized evidence.", context=error_context)
    cursor = None
    if action in {"ListExternalProject", "ListImages", "ListBuiltinImages"}:
        from .operations import response_list

        if not isinstance(data, dict):
            raise BackendConnectionError("The source returned an invalid catalog page.")
        rows = response_list(data, "dataList", query["maxItem"])
        if any(not isinstance(row.get("name"), str) or not row["name"] for row in rows):
            raise BackendConnectionError("The catalog source omitted an object name.")
    if paging == "@marker" and isinstance(data, dict):
        marker = data.get("marker")
        if marker is not None and not isinstance(marker, str):
            raise BackendConnectionError("The source returned an invalid continuation marker.")
        cursor = source_cursor(marker, binding) if marker else None
        if marker and marker == query.get("marker"):
            raise BackendConnectionError("The source did not advance its continuation marker.")
    if paging == "@number" and isinstance(data, dict):
        page_request = query if "pageNumber" in query else body
        number, limit = page_request["pageNumber"], page_request["pageSize"]
        total = data.get("totalCount")
        if type(total) is int and number * limit < total:
            cursor = collection_cursor(number + 1, binding)
    return {
        "target": target, "value": data, "nextCursor": cursor,
        "coverage": {"complete": False},
        "provenance": provenance,
    }



RESILIENCE_ROWS = {
    "replications": "crossRegionReplications",
    "replication-trends": "crossRegionReplicationTrends",
    "replication-tables": "crossRegionRepTables",
    "replication-partitions": "crossRegionRepPartitions",
    "disaster-recoveries": "disasterRecoveries",
    "disaster-zones": "disasterRecoveriesAvailableZones",
    "disaster-tables": "disasterRecoveriesTables",
    "disaster-partitions": "disasterRecoveriesPartitions",
    "disaster-progress": "disasterRecoveriesProgress",
}


def _same_city_detail_zone_status(api, target, zone_list):
    action, path, _ = SOURCES["resilience_get"]["disaster-recovery"]
    path = path.format(project=quote(target["project"], safe=""))
    try:
        detail = _source_result(api, action, path, target, {}, allow_missing_data=True)
    except (BackendConnectionError, FeatureUnavailableError, NotFoundError, PermissionDeniedError):
        return zone_list
    value = detail["value"]
    statuses = value.get("azStatusDetail") if isinstance(value, dict) else None
    if statuses is None or statuses == {}:
        return zone_list
    if (not isinstance(statuses, dict) or value.get("projectName") != target["project"]
            or value.get("region") not in (None, api.region)):
        raise BackendConnectionError("The recovery detail did not identify the requested zone scope.",
                                     context=detail["provenance"])
    rows = []
    for zone, item in statuses.items():
        if not isinstance(item, dict):
            raise BackendConnectionError("The recovery detail returned invalid zone status.",
                                         context=detail["provenance"])
        status = {key: item[key] for key in ("storageAzStatus", "computeAzStatus") if item.get(key) is not None}
        if (not isinstance(zone, str) or not re.fullmatch(re.escape(api.region) + r"-[a-z0-9-]+", zone)
                or not status or any(not isinstance(state, str) or not state.strip() for state in status.values())):
            raise BackendConnectionError("The recovery detail returned invalid zone status.",
                                         context=detail["provenance"])
        rows.append({"projectName": target["project"], "region": api.region, "availableZone": zone, "status": status})
    return {
        **zone_list,
        "value": {**(zone_list["value"] or {}), RESILIENCE_ROWS["disaster-zones"]: rows},
        "coverage": {**zone_list["coverage"], "statusOnly": True},
        "zoneListProvenance": zone_list["provenance"],
        "provenance": detail["provenance"],
    }


def _read_resilience(api, section, action, route, target, query, binding, paging, limit):
    if section == "replication-trends" and query["startDate"] > query["endDate"]:
        raise ValidationError("The start day must not follow the end day.")
    for key in ("project", "schema", "table"):
        if key in query:
            query[f"{key}Name"] = query.pop(key)
    if section.startswith("disaster-") and section != "disaster-recovery":
        query["region"] = api.region
    collection_key = RESILIENCE_ROWS.get(section)
    receipt = _source_result(api, action, route, target, query, binding=binding, paging=paging,
                             allow_missing_data=collection_key is not None)
    value = receipt["value"]
    if collection_key and (value is None or isinstance(value, dict) and value.get(collection_key) is None):
        receipt["coverage"]["sourceFieldPresent"] = False
        receipt["nextCursor"] = None
        if section == "disaster-zones":
            return _same_city_detail_zone_status(api, target, receipt)
        return receipt
    if section == "replication-regions":
        valid = isinstance(value, list) and all(isinstance(region, str) and region for region in value)
    else:
        fuzzy_project = section in {"disaster-recoveries", "disaster-progress"}
        expected = {} if fuzzy_project else {"projectName": target["project"]}
        for key in ("schema", "table", "partitionName"):
            if key in target:
                expected[key if key == "partitionName" else f"{key}Name"] = target[key]
        if section in {"replication", "replications"}:
            expected["region"] = api.region
        if section == "replication" and "backupRegion" in target:
            expected["backupRegion"] = target["backupRegion"]
        rows = [value]
        if collection_key:
            rows = value.get(collection_key) if isinstance(value, dict) else None
            receipt["coverage"]["sourceFieldPresent"] = isinstance(rows, list)
        # Same-city rows can omit region on the regional endpoint, but an explicit conflict is invalid.
        region_may_be_missing = section.startswith("disaster-")
        valid = isinstance(rows, list) and (limit is None or len(rows) <= limit) and all(
            isinstance(row, dict)
            and isinstance(row.get("projectName"), str)
            and all(row.get(field) == expected_value for field, expected_value in expected.items())
            and (not region_may_be_missing or row.get("region") in (None, api.region))
            for row in rows
        )
        if valid and fuzzy_project:
            exact_rows = [row for row in rows if row["projectName"] == target["project"]]
            receipt["value"] = {**value, collection_key: exact_rows}
    if not valid:
        raise BackendConnectionError("The source returned invalid replication or recovery evidence.", context={"action": action})
    return receipt

def read_details(api, operation, request):
    from .operations import fields, next_page, numbered_page, page, path_id, response_list

    section = request.get("section") if isinstance(request, dict) else None
    name = SOURCES[operation].get(section) if isinstance(section, str) else None
    if name is None:
        raise ValidationError("Select a supported section for this command.")
    action, template, flags = name
    path_keys = re.findall(r"{([a-zA-Z]+)}", template)
    allowed = flags.split()
    paging = next((key for key in allowed if key.startswith("@")), None)
    query_keys = [key.rstrip("*") for key in allowed if not key.startswith("@")]
    fields(request, ["section", *path_keys, *query_keys, *(["page"] if paging else [])])
    for key in [*path_keys, *(value[:-1] for value in allowed if value.endswith("*"))]:
        if key not in request:
            raise ValidationError(f"Supply {key} for this section.")
    if section == "compare" and request["type"] not in ("size", "amount"):
        raise ValidationError("Compare storage size or amount.")
    if operation == "mv_details_get" and section == "auto-trend" and request["type"] not in (
        "count", "savedCu", "savedCalculation", "savedTime", "costStorage", "savedBill"
    ):
        raise ValidationError(
            "Select an AutoMV trend metric: count, savedCu, savedCalculation, savedTime, costStorage, or savedBill."
        )
    parts = {key: quote(_query_value(key, request[key]) if key in {"project", "table"} else path_id(request[key]), safe="")
             for key in path_keys}
    query = {
        key: _query_value(key, request[key], compact_date=section == "compare" and key in {"beginDate", "endDate"})
        for key in query_keys if key in request
    }
    target = {key: value for key, value in request.items() if key != "page"}
    binding = [operation, api.region, target]
    route = template.format(**parts)
    if action == "ListResources" and OperationSources.native_read_source(action, route):
        binding.append("fe-resources-v1")
    if paging == "@number":
        number, limit, binding = numbered_page(request.get("page"), binding)
        query.update(pageNumber=number, pageSize=limit)
    elif paging == "@marker":
        limit, token = page(request.get("page"))
        binding.append(limit)
        query.update(maxItem=limit, marker=source_token(token, binding) if token else None)
    if action == "PreviewTable":
        receipt = _source_result(api, action, route, target, query, method="POST")
        data = receipt["value"]
        if not isinstance(data, dict) or data.get("name") != target["table"]:
            raise BackendConnectionError("The preview returned a different table.", context=receipt["provenance"])
        rows = response_list(data, "rows", query["maxItem"])
        columns = data.get("tableColumnInfo")
        if not isinstance(columns, list) or not columns or any(
            not isinstance(column, dict) or not isinstance(column.get("name"), str) or not column["name"]
            for column in columns
        ) or any(not isinstance(row.get("values"), list) or len(row["values"]) != len(columns) for row in rows):
            raise BackendConnectionError("The source returned an invalid table preview.", context=receipt["provenance"])
        receipt["returnedRows"] = len(rows)
        return receipt
    if operation == "storage_details_get" and section == "partition":
        partition = query.pop("partitionName")
        query["partitionPrefix"] = partition
        query["date"] = query["date"].replace("-", "")
        receipt = _source_result(api, action, route, target, query, allow_missing_data=True)
        data = receipt["value"]
        rows = data.get("storagePartitionInfoList") if isinstance(data, dict) else None
        source_date = data.get("date") if isinstance(data, dict) else None
        if source_date is not None and (
            not isinstance(source_date, str) or source_date.replace("-", "") != query["date"]
        ):
            raise BackendConnectionError("The partition storage source returned a different snapshot date.")
        if rows is not None and (
            not isinstance(rows, list) or len(rows) > limit or
            any(not isinstance(row, dict) or not isinstance(row.get("partition"), str) for row in rows)
        ):
            raise BackendConnectionError("The source returned invalid partition storage evidence.")
        complete = False
        matches = []
        if rows is not None:
            if data.get("pageNumber") != number or data.get("pageSize") != limit:
                raise BackendConnectionError("The partition storage source returned a different page.")
            matches = [row for row in rows if row["partition"] == partition]
            total = data.get("totalCount")
            if type(total) is int:
                receipt["nextCursor"] = next_page(data, rows, number, limit, binding)
                complete = source_date is not None and number == 1 and total == len(rows)
        if len(matches) > 1:
            raise BackendConnectionError("The source returned multiple metrics for the exact partition.")
        receipt["coverage"] = {"complete": complete, "sourceFieldPresent": rows is not None}
        status = "not_found" if complete else "unknown"
        if matches and source_date is not None:
            status = "found"
        receipt["value"] = {"status": status, "partition": matches[0] if status == "found" else None,
                            "sourceDate": source_date}
        return receipt
    if action in {"GetStorageSuggestionEstimateInfo", "GetStorageSuggestionEstimateSummary"}:
        if os.environ.get("MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED") != "1":
            raise FeatureUnavailableError("The deployed source has not enabled read-only storage estimate lookups.")
        query["lookupOnly"] = True
    if operation == "mv_details_get" and section == "project-recommendation":
        receipt = _source_result(api, action, route, target, query, allow_missing_data=True)
        data = receipt["value"]
        if data is None:
            receipt["status"] = "not_returned"
            return receipt
        if not isinstance(data, dict) or data.get("id") != target["id"] or (
            data.get("projectLocated") is not None and data["projectLocated"] != target["project"]
        ):
            raise BackendConnectionError("The materialized view recommendation source returned a different target.",
                                         context=receipt["provenance"])
        receipt["status"] = "found"
        return receipt
    if action == "GetRoleAclOnObject":
        if query["objectType"] not in {"table", "resource", "function", "package", "instance", "project"}:
            raise ValidationError("Use a supported role ACL object type.")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", request["roleName"]) or not re.fullmatch(
            r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+){0,2}", query["objectName"],
        ):
            raise ValidationError("Use a simple role name and an exact object identifier.")
        if "schema" in query:
            if query["objectType"] != "table" or "." in query["objectName"]:
                raise ValidationError("For a Schema-scoped ACL, supply an unqualified table name.")
            table = read_details(api, "catalog_details_get", {
                "section": "table-metadata", "project": target["project"],
                "schemaName": query["schema"], "table": query["objectName"],
            })
            receipt = _source_result(api, "GetRoleAcl", route.removesuffix("/acl") + "/roleAcl", target, {})
            data = receipt["value"]
            rows = data.get("table") if isinstance(data, dict) else None
            if not isinstance(rows, list) or any(
                not isinstance(row, dict) or not isinstance(row.get("name"), str)
                or row.get("schemaName") is not None and not isinstance(row["schemaName"], str)
                or not isinstance(row.get("actions"), list)
                or any(not isinstance(item, str) for item in row["actions"])
                for row in rows
            ):
                raise BackendConnectionError("The role source returned invalid table ACL evidence.",
                                             context=receipt["provenance"])
            actions = list(dict.fromkeys(
                item for row in rows if row.get("schemaName") == query["schema"] and row["name"] == query["objectName"]
                for item in row["actions"]
            ))
            receipt.update(value={"actions": actions}, tableProvenance=table["provenance"],
                           coverage={"complete": True, "directAclOnly": True})
            return receipt
    if action == "GetExternalProject":
        query["verbose"] = True
    if action == "ListEndpointByRegion":
        query["region"] = api.region
    if operation == "resilience_get":
        return _read_resilience(api, section, action, route, target, query, binding, paging, limit if paging else None)
    if operation == "tenant_binding_get":
        if query["type"] not in {"networklink", "server", "image", "quota", "external"}:
            raise ValidationError("Select a supported tenant object type.")
        if section == "project":
            _query_value("project", query["name"])
        query["key"] = "project" if section == "project" else "tenant"
        receipt = _source_result(api, action, route, target, query, binding=binding, paging=paging)
        data = receipt["value"]
        rows = data.get("values") if isinstance(data, dict) else None
        if not isinstance(rows, list) or len(rows) > limit or any(
            not isinstance(row, dict)
            or (section == "object" and row.get("name") != query["name"])
            or not isinstance(row.get("name"), str)
            or not row["name"]
            or not isinstance(row.get("project"), str)
            or not row["project"]
            or (section == "project" and row["project"] != query["name"])
            for row in rows
        ):
            raise BackendConnectionError("The source returned invalid tenant binding evidence.", context={"action": action})
        return receipt
    if operation == "environment_get":
        receipt = _source_result(api, action, route, target, query, binding=binding, paging=paging)
        data = receipt["value"]
        if section == "network-links":
            links = data.get("networkLinkInfoList") if isinstance(data, dict) else None
            valid = isinstance(links, list) and all(
                isinstance(row, dict) and isinstance(row.get("name"), str) and row["name"] for row in links
            )
        elif section == "network-link":
            valid = isinstance(data, dict) and data.get("name") == target["networkLinkName"]
        elif section == "endpoints":
            valid = isinstance(data, dict) and data.get("region") == api.region
        else:
            valid = True  # The image page has already been verified.
        if not valid:
            raise BackendConnectionError("The source returned invalid environment evidence.", context={"action": action})
        return receipt
    if operation == "project_controls_get":
        receipt = _source_result(api, action, route, target, query, binding=binding, paging=paging)
        data = receipt["value"]
        if section == "project-inventory":
            if not isinstance(data, dict):
                raise BackendConnectionError("The source returned an invalid project inventory page.", context=receipt["provenance"])
            rows = response_list(data, "projects", limit)
            prefix = query.get("prefix", "")
            valid = all(isinstance(row.get("name"), str) and row["name"] and row["name"].startswith(prefix) for row in rows)
            if valid:
                keys = ("name", "status", "defaultQuota", "owner", "type", "comment", "createdTime",
                        "costStorage", "regionId", "saleTag", "threeTierModel")
                receipt["value"] = {"projects": [{key: row[key] for key in keys if key in row} for row in rows]}
        elif section == "properties":
            valid = isinstance(data, dict) and all(isinstance(value, str) for value in data.values())
        elif section == "status":
            status = data.get("status") if isinstance(data, dict) else None
            valid = isinstance(status, str) and bool(status.strip()) and data.get("name") == target["project"]
            if valid:
                receipt["value"] = {"project": target["project"], "status": status}
        elif section == "quota-binding":
            valid = (isinstance(data, dict) and data.get("name") == target["project"]
                     and (data.get("defaultQuota") is None or isinstance(data["defaultQuota"], str)))
            if valid:
                receipt["value"] = {
                    "project": target["project"],
                    "defaultQuota": data.get("defaultQuota"),
                    "defaultQuotaPresent": "defaultQuota" in data,
                }
        elif section == "multi-az":
            valid = type(data) is bool
        elif section == "egress":
            valid = isinstance(data, list) and all(isinstance(value, str) for value in data)
        elif section == "user":
            valid = isinstance(data, dict) and data.get("id") == target["userId"]
        elif section == "external-project":
            valid = isinstance(data, dict) and data.get("externalProjectName") == target["project"]
            if valid:
                safe_details = (
                    "externalProjectName", "catalogName", "foreignServerName", "defaultQuota",
                    "status", "regionId", "comment", "createdTime", "securityProperties",
                )
                receipt["value"] = {key: data[key] for key in safe_details if key in data}
        else:
            valid = True  # Page metadata and rows have already been verified.
        if not valid:
            raise BackendConnectionError("The source returned invalid project control evidence.", context={"action": action})
        return receipt
    if action in ("GetTenant", "ListUsers"):
        receipt = _source_result(api, action, route, target, query, binding=binding, paging=paging)
        data = receipt["value"]
        if not isinstance(data, dict):
            raise BackendConnectionError("The source returned an invalid tenant inventory.", context=receipt["provenance"])
        if action == "GetTenant":
            settings = data.get("settings")
            if (not isinstance(data.get("tenantId"), str) or not data["tenantId"] or
                    settings is not None and (not isinstance(settings, dict) or any(type(value) is not bool for value in settings.values()))):
                raise BackendConnectionError("The source returned invalid tenant settings.", context=receipt["provenance"])
            receipt["value"] = {"tenantId": data["tenantId"], "settings": settings}
            receipt["coverage"]["settingsPresent"] = settings is not None
        else:
            from .operations import source_page

            rows, receipt["nextCursor"] = source_page(data, "users", number, limit, binding)
            keys = ("accountId", "accountName", "displayName", "accountType", "tenantId")
            receipt["value"] = {"users": [{key: row[key] for key in keys if key in row} for row in rows],
                                "totalCount": data["totalCount"]}
        return receipt
    if action == "ListQuotaRecentlyActiveProjects":
        return _source_result(api, action, route, target, query, method="POST", body={})
    recommendation_utility = action in {"GetMvRecommendationsUtility", "GetMvRecommendationsUtilityByProject"}
    current_utility = action in {
        "GetAutoClusterUtilityByProject", "GetAutoClusterUtility",
        "GetAutoMvUtilityByProject", "GetAutoMvUtility",
    }
    recommendation_jobs = action == "ListMvRecommendationJobInfo"
    tenant_suggestion_collection = {
        "GetStorageSuggestionSummary": "storageCostInfoList",
        "GetStorageSuggestion": "storageSuggestionInfoList",
    }.get(action)
    receipt = _source_result(api, action, route, target, query, binding=binding, paging=paging,
                             allow_missing_data=current_utility or recommendation_utility or recommendation_jobs
                             or tenant_suggestion_collection is not None)
    data = receipt["value"]
    if current_utility:
        if data is not None and not isinstance(data, dict):
            raise BackendConnectionError("The current utility source returned invalid evidence.",
                                         context=receipt["provenance"])
        receipt["status"] = "available" if isinstance(data, dict) else "not_returned"
        receipt["coverage"]["sourceFieldPresent"] = isinstance(data, dict)
    if recommendation_jobs:
        collection = data.get("mvRecommendationJobInfoList") if isinstance(data, dict) else None
        receipt["coverage"]["sourceFieldPresent"] = collection is not None
        if collection is None:
            receipt["nextCursor"] = None
        elif not isinstance(collection, list) or len(collection) > limit or any(
            not isinstance(row, dict) for row in collection
        ):
            raise BackendConnectionError("The recommendation source returned an invalid job list.",
                                         context=receipt["provenance"])
        else:
            total = data.get("totalCount")
            receipt["coverage"]["complete"] = number == 1 and type(total) is int and total == len(collection)
    if tenant_suggestion_collection:
        rows = data.get(tenant_suggestion_collection) if isinstance(data, dict) else None
        receipt["coverage"]["sourceFieldPresent"] = isinstance(rows, list)
        if rows is None:
            receipt["nextCursor"] = None
        elif not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise BackendConnectionError("The source returned invalid storage suggestions.", context={"action": action})
    if action == "GetMaterializedViewStatus":
        receipt["statusKind"] = "creation"
    if recommendation_utility:
        receipt["coverage"]["sourceFieldPresent"] = isinstance(data, dict) and bool(data)
    if action == "GetTableInfo":
        if not isinstance(data, dict) or any(data.get(key) != expected for key, expected in (
            ("projectName", target["project"]), ("schema", query["schemaName"]), ("name", target["table"]),
        )):
            raise BackendConnectionError("The source did not return the requested table and Schema.",
                                         context=receipt["provenance"])
        columns = data.get("partitionColumns", [])
        if not isinstance(columns, list) or any(
            not isinstance(column, dict) or not isinstance(column.get("name"), str) or not column["name"]
            for column in columns
        ):
            raise BackendConnectionError("The source returned invalid partition columns.", context=receipt["provenance"])
        receipt["value"] = {
            **{key: data[key] for key in ("projectName", "schema", "name", "type", "lastModifiedTime") if key in data},
            "partitionColumns": [column["name"] for column in columns],
        }
        observed_time = data.get("lastModifiedTime")
        if observed_time is not None and (type(observed_time) is not int or observed_time < 0):
            raise BackendConnectionError("The source returned an invalid table modification time.",
                                         context=receipt["provenance"])
        receipt["coverage"]["lastDataModifiedTimePresent"] = type(observed_time) is int and observed_time > 0
        receipt["timeUnit"] = "epoch_milliseconds"
    if action == "GetResourceInfo" and (
        not isinstance(data, dict) or data.get("name") != target["resourceName"]
        or "schemaName" in query and data.get("schema") != query["schemaName"]
    ):
        raise BackendConnectionError("The source did not return the requested resource and Schema.", context={"action": action})
    if action == "GetTenantSetting":
        if not isinstance(data, dict) or any(type(value) is not bool for value in data.values()):
            raise BackendConnectionError("The tenant settings source did not return boolean settings.")
    elif action == "GetTenantUser":
        if not isinstance(data, dict) or data.get("accountId") != query["accountId"]:
            raise BackendConnectionError("The tenant user source did not return the requested account.")
    elif action == "ListAllTenantRoles":
        roles = data.get("roles") if isinstance(data, dict) else None
        if not isinstance(roles, list) or any(
            not isinstance(role, dict) or not isinstance(role.get("name"), str) or not role["name"]
            for role in roles
        ):
            raise BackendConnectionError("The tenant roles source did not return a role inventory.")
    return receipt


def read_tunnel_detail(api, request):
    from .operations import fields, page, quota_ref, short_name, time_window

    fields(request, ("metric", "window", "quota", "project", "page"))
    metric = request.get("metric")
    if metric not in ("slot_usage_detail", "request_detail", "request_error_detail",
                      "throughput_summary", "throughput_detail"):
        raise ValidationError("Use a supported Tunnel detail metric.")
    project = short_name(request["project"]) if "project" in request else None
    quota = quota_ref(request["quota"]) if "quota" in request else None
    if project is None and quota is None or quota and quota["name"] == "default" and not project:
        raise ValidationError("Supply the original project or explicit Tunnel Quota.")
    start, end = time_window(request.get("window"), max_days=1)
    if start % 60 or end % 60:
        raise ValidationError("Use a whole-minute Tunnel window.")
    limit, token = page(request.get("page"))
    if token:
        raise ValidationError("The Tunnel detail source does not return a continuation cursor.")
    body = {"groupList": ["project" if project else "quota"], "limit": limit}
    if quota:
        body["quotaNickname"] = (
            _quota_path(f"{quota['parent']['name']}#{quota['name']}") if "parent" in quota else quota["name"]
        )
    if project:
        body["project"] = project
    return _source_result(
        api, "QueryTunnelMetricDetail", f"/api/v1/observations/tunnel/{metric}/detail", request,
        {"startTime": start, "endTime": end}, method="POST", body=body,
    )


def read_tunnel_quotas(api, request):
    from .operations import fields, page

    fields(request, ("kind", "page"))
    limit, token = page(request.get("page"))
    binding = ["tunnel-quota-list", api.region, limit]
    query = {"productId": "Tunnel", "billingType": "ALL", "maxItem": limit}
    if token:
        query["marker"] = source_token(token, binding)
    result = _source_result(api, "ListQuotas", "/api/v1/quotas", {"kind": "tunnel"}, query,
                            binding=binding, paging="@marker")
    data = result.pop("value")
    quotas = data.get("quotaInfoList", []) if isinstance(data, dict) else None
    if not isinstance(quotas, list) or len(quotas) > limit or not all(isinstance(row, dict) for row in quotas):
        raise BackendConnectionError("The source returned an invalid Tunnel Quota page.")
    return {**result, "kind": "tunnel", "quotas": quotas}


def read_storage_trend(api, request):
    from .operations import fields, short_name, time_window

    fields(request, ("project", "metric", "window", "types", "aggregation", "statsType"))
    metric = request.get("metric")
    if metric != "size":
        raise ValidationError("Select size for storage trends, or read the separate storage amount summary.")
    project = short_name(request.get("project"))
    start, end = time_window(request.get("window"), max_days=31)
    if "aggregation" in request or "statsType" in request:
        aggregation = request.get("aggregation")
        stats_type = request.get("statsType", "STORAGE_TYPE")
        if aggregation not in ("date", "type") or stats_type not in ("PROJECT", "STORAGE_TYPE") or "types" in request:
            raise ValidationError("Select date or type aggregation with PROJECT or STORAGE_TYPE statsType and omit types.")
        if aggregation == "date":
            action, path = "SumStorageMetricsByDate", "/api/v1/storageMetrics/sumByDate"
        else:
            action, path = "SumStorageMetricsByType", "/api/v1/storageMetrics/sumByType"
        receipt = _source_result(
            api, action, path, request, {}, method="POST",
            body={"projectNames": [project], "startDate": start * 1000, "endDate": end * 1000,
                  "statsType": stats_type},
        )
        if not isinstance(receipt["value"], list) or any(not isinstance(row, dict) for row in receipt["value"]):
            raise BackendConnectionError("The storage aggregate source did not return a list of metrics.")
        return receipt
    types = request.get("types", [])
    supported = {"totalStorage", "standardStorage", "longTermStorage", "lowFreqStorage", "recycleBinStorage"}
    if not isinstance(types, list) or len(types) > len(supported) or any(
        not isinstance(item, str) or item not in supported for item in types
    ) or len(types) != len(set(types)):
        raise ValidationError("Use distinct supported source storage types.")
    return _source_result(
        api, "QueryStorageMetric", "/api/v1/observations/storage/summary", request,
        {"startTime": start, "endTime": end}, method="POST",
        body={"projectList": [project], **({"typeList": types} if types else {})},
    )



def read_sql_ai_tuning(api, request):
    from .operations import fields, snapshot_date

    sources = {
        "stats": ("GetSqlAiTuningStats", "sqlAiTuningStats"),
        "savings-ranking": ("GetSqlAiTuningSavingsRanking", "sqlAiTuningSavingsRanking"),
        "top-jobs": ("ListSqlAiTuningTopJobs", "sqlAiTuningTopJobs"),
    }
    fields(request, ("section", "bizDate", "includeDailySummary", "limit"))
    section = request.get("section")
    if not isinstance(section, str) or section not in sources:
        raise ValidationError("Select stats, savings-ranking or top-jobs.")
    biz_date = snapshot_date(request.get("bizDate"))
    query = {"bizDate": biz_date}
    if section == "stats":
        fields(request, ("section", "bizDate", "includeDailySummary"))
        if "includeDailySummary" in request:
            if type(request["includeDailySummary"]) is not bool:
                raise ValidationError("includeDailySummary must be a boolean.")
            query["includeDailySummary"] = request["includeDailySummary"]
    else:
        fields(request, ("section", "bizDate", "limit"))
        if "limit" in request:
            limit = request["limit"]
            if type(limit) is not int or not 1 <= limit <= 1000:
                raise ValidationError("Limit must be an integer from 1 to 1000.")
            query["limit"] = limit

    action, route = sources[section]
    response = api.read(action, f"/api/v1/maxagent/{route}", query=query)
    provenance = api.provenance(action, response.get("requestId"), service="MaxCompute")
    if response.get("errorCode") or (
        isinstance(response.get("httpCode"), int) and response["httpCode"] >= 400
    ):
        raise BackendConnectionError("The SQL AI Tuning source rejected the read.", context=provenance)

    metric_fields = ("aiTuningAppliedJobCount", "aiTuningSavedCuTotal", "appliedJobMissingSavedValueCount")
    visible_fields = {
        "stats": ("projectName", "totalSqlJobCount", *metric_fields),
        "savings-ranking": ("rank", "projectName", *metric_fields),
        "top-jobs": ("rank", "projectName", "instanceId", "aiTuningSavedCuTotal", "hasMissingSavedValue"),
    }

    def projection(field, keys):
        rows = response.get(field)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise BackendConnectionError("The SQL AI Tuning source did not return the requested list.", context=provenance)
        return [{key: row[key] for key in keys if key in row} for row in rows]

    result = {
        "section": section, "scope": "caller-account", "bizDate": biz_date,
        "rows": projection("data", visible_fields[section]), "provenance": provenance,
    }
    if query.get("includeDailySummary"):
        result["dailySummary"] = projection("dailySummary", ("bizDate", "totalSqlJobCount", *metric_fields))
    return result


def read_agent_schedule(api, request):
    from .operations import fields, path_id

    section = request.get("section") if isinstance(request, dict) else None
    if section not in ("list", "detail", "executions"):
        raise ValidationError("Select list, detail or executions for MaxAgent schedules.")
    section_fields = {
        "list": ["section", "limit"],
        "detail": ["section", "taskId"],
        "executions": ["section", "taskId", "limit"],
    }
    fields(request, section_fields[section])
    if section == "detail":
        task_id = path_id(request.get("taskId"))
        receipt = _source_result(api, "GetTimeTask", "/api/v1/maxagent/timeTask", request, {"taskId": task_id})
        row = receipt["value"]
        if not isinstance(row, dict) or row.get("taskId") != task_id:
            raise BackendConnectionError("The source did not return the exact scheduled task.")
        receipt["value"] = _schedule_summary(row)
        if isinstance(row.get("taskContent"), str):
            receipt["value"]["taskContent"] = row["taskContent"]
        return receipt
    limit = request.get("limit", 20)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValidationError("Limit must be an integer from 1 to 100.")
    if section == "executions":
        task_id = path_id(request.get("taskId"))
        receipt = _source_result(
            api, "ListTimeTaskExecution", "/api/v1/maxagent/timeTaskExecution/list",
            request, {"taskId": task_id},
        )
        rows = receipt["value"]
        if not isinstance(rows, list) or any(
            not isinstance(row, dict) or row.get("taskId") != task_id
            or not isinstance(row.get("executionId"), str) or not row["executionId"]
            for row in rows
        ):
            raise BackendConnectionError("The source returned invalid execution history for the exact task.")
        fields_to_keep = ("taskId", "executionId", "triggerType", "executionStatus",
                          "requestedAt", "finishedAt", "errorCode")
        receipt["value"] = {
            "executions": [{key: row[key] for key in fields_to_keep if key in row} for row in rows[:limit]],
            "sourceCount": len(rows),
        }
        receipt["coverage"]["truncated"] = len(rows) > limit
        return receipt
    # The unfiltered route is read-only. Specific system task filters can initialize a scheduled report.
    receipt = _source_result(api, "ListTimeTask", "/api/v1/maxagent/timeTask/list", request, {})
    rows = receipt["value"]
    if not isinstance(rows, list) or any(
        not isinstance(row, dict) or not isinstance(row.get("taskId"), str) or not row["taskId"]
        for row in rows
    ):
        raise BackendConnectionError("The schedule source returned an invalid list.")
    receipt["value"] = {"tasks": [_schedule_summary(row) for row in rows[:limit]], "sourceCount": len(rows)}
    receipt["coverage"]["truncated"] = len(rows) > limit
    return receipt


def _schedule_summary(row):
    return {key: row[key] for key in ("taskId", "taskType", "agentType", "status", "taskName", "triggerTime") if key in row}

METERING = {
    "records": ("SumComputeMetricsByRecord", "sumByRecord"),
    "usage": ("SumComputeMetricsByUsage", "sumByUsage"),
    "instances": ("ListComputeMetricsByInstance", "listByInstance"),
    "signatures": ("ListComputeMetricsBySignature", "listBySignature"),
}


def read_metering(api, request):
    from .operations import (
        fields,
        numbered_page,
        path_id,
        short_name,
        time_window,
        window_uses_timezone_default,
    )

    section = request.get("section") if isinstance(request, dict) else None
    if not isinstance(section, str) or section not in METERING:
        raise ValidationError("Select records, usage, instances or signatures.")
    paged = section in ("instances", "signatures")
    fields(request, ["section", "project", "window",
                     *(["page"] if paged else ["usageType"] if section == "usage" else []),
                     *(["instanceId"] if section == "instances" else [])])
    project = short_name(request.get("project"))
    start, end = time_window(request.get("window"), max_days=31)
    action, path = METERING[section]
    body = {"startDate": start * 1000, "endDate": end * 1000 - 1, "projectNames": [project]}
    target = {key: value for key, value in request.items() if key != "page"}
    binding = ["billing-metering", api.region, target]
    if paged and window_uses_timezone_default(request["window"]):
        binding.extend((start, end))
    query = {}
    if section == "usage":
        body["usageType"] = path_id(request.get("usageType"))
    if paged:
        number, limit, binding = numbered_page(request.get("page"), binding)
        body.update(pageNumber=number, pageSize=limit)
    instance_id = path_id(request["instanceId"]) if "instanceId" in request else None
    if instance_id is not None:
        body["instanceId"] = instance_id
    result = _source_result(
        api, action, f"/api/v1/computeMetrics/{path}", target, query, method="POST", body=body,
        binding=binding, paging="@number" if paged else None,
    )
    if instance_id is not None:
        data = result["value"]
        rows = data.get("instanceComputeMetrics") if isinstance(data, dict) else None
        if not isinstance(rows, list) or any(
            not isinstance(row, dict) or row.get("instanceId") != instance_id or row.get("projectName") != project
            for row in rows
        ):
            raise BackendConnectionError(
                "The metering source returned rows outside the requested instance scope.",
                context={"action": action, "requestId": result["provenance"]["requestId"]},
            )
    return result
