"""Prepare the approved arguments for the original MaxCompute OpenAPI."""

from __future__ import annotations

import ipaddress
import json
import re
from functools import lru_cache
from string import Formatter
from urllib.parse import quote

from jsonschema import Draft202012Validator

from ..contracts.resource_writes import OPS_WRITES, ops_write_schemas
from ..exceptions import BackendConnectionError, ValidationError
from .operation_sources import OperationSources


@lru_cache(maxsize=1)
def _validators():
    return {name: Draft202012Validator(schema) for name, schema in ops_write_schemas().items()}


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _fields(data, mapping):
    return {wire: data[key] for key, wire in mapping.items() if data.get(key) is not None}


def _camel(key):
    first, *rest = key.split("_")
    return first + "".join(word.capitalize() for word in rest)


def _camel_fields(data, overrides=None):
    overrides = overrides or {}
    return _fields(data, {key: overrides.get(key, _camel(key)) for key in data})


def _project_properties(data):
    return _camel_fields(data, {"enable_decimal_2": "enableDecimal2"})


def _quota(data, *, parent=False):
    if data.get("sub_quotas") and not parent:
        raise ValidationError("A leaf Quota cannot contain child Quotas.")
    result = _fields(data, {
        "nick_name": "nickName", "type": "type", "name": "name", "id": "id",
        "status": "status", "version": "version", "parent_id": "parentId", "cluster": "cluster",
    })
    if data.get("parameter"):
        for low, high in (("min_cu", "max_cu"), ("elastic_min_cu", "elastic_max_cu")):
            lower, upper = data["parameter"].get(low), data["parameter"].get(high)
            if lower is not None and upper is not None and lower > upper:
                raise ValidationError("Minimum CU must not exceed maximum CU.")
        result["parameter"] = _camel_fields(data["parameter"], {
            "min_cu": "minCU", "max_cu": "maxCU", "adhoc_cu": "adhocCU", "elastic_min_cu": "elasticMinCU",
            "elastic_max_cu": "elasticMaxCU", "elastic_reserved_cu": "elasticReservedCU",
            "single_job_cu_limit": "singleJobCULimit", "auto_scale_cpu_limit": "autoScaleCPULimit",
        })
    if data.get("billing_policy"):
        result["billingPolicy"] = _camel_fields(data["billing_policy"])
    if data.get("sale_tag"):
        result["saleTag"] = _camel_fields(data["sale_tag"])
    if parent:
        result["subQuotaInfoList"] = [_quota(item) for item in data.get("sub_quotas") or []]
    return result


def _acl(data, *, role=False):
    kinds = ("table", "resource", "function")
    if role:
        kinds += ("package", "project", "instance")
    return {
        kind: [_camel_fields(item) for item in data.get(kind, [])]
        for kind in kinds
    }


def _package_change(data):
    result = {}
    if data.get("resource_list") is not None:
        result["resourceList"] = _acl(data["resource_list"])
    if data.get("allowed_project_list"):
        result["allowedProjectList"] = [
            _fields(item, {"project_name": "project", "label": "label"})
            for item in data["allowed_project_list"]
        ]
    return result


def _require_any(data, keys):
    if all(data.get(key) is None for key in keys):
        raise ValidationError("Provide at least one field to change.")


def _require_exact_confirmation(data):
    for key, confirmation in data.items():
        if key.startswith("confirm_") and confirmation != data.get(key[len("confirm_"):]):
            raise ValidationError("Confirm the exact original object name.")


def _require_distinct(add, remove):
    if not add and not remove:
        raise ValidationError("Supply at least one addition or removal.")
    if len(set(add)) != len(add) or len(set(remove)) != len(remove) or set(add) & set(remove):
        raise ValidationError("Specify each target once and in only one operation.")


def _project_body(contract, data):
    if contract == "project_create":
        body = _fields(data, {
            "project_name": "name", "default_quota": "defaultQuota", "comment": "comment",
            "product_type": "productType",
        })
        if data.get("properties") is not None:
            body["properties"] = _project_properties(data["properties"])
        if data.get("status") is not None:
            body["status"] = data["status"].upper()
        if not body:
            raise ValidationError("Provide at least one project field to change.")
        return body
    if contract == "project_update_security":
        body = _camel_fields({
            key: value for key, value in data.items()
            if key != "project_name" and not key.startswith("project_protection_")
        }, {"enable_ram_resource_access_control": "enableRAMResourceAccessControl"})
        protection = _fields(data, {
            "project_protection_enabled": "protected",
            "project_protection_exception_policy": "exceptionPolicy",
        })
        if protection:
            body["projectProtection"] = protection
        if not body:
            raise ValidationError("Provide at least one project security field.")
        return body
    if contract == "project_update_ip_white_list":
        lists = _fields(data, {"ip_list": "ipList", "vpc_ip_list": "vpcIpList"})
        if not lists:
            raise ValidationError("Provide at least one IP allowlist.")
        for name, addresses in lists.items():
            entries = [address.strip() for address in addresses]
            if len(set(entries)) != len(entries):
                raise ValidationError("List each IP address or CIDR only once.")
            for entry in entries:
                try:
                    network = ipaddress.ip_network(entry, strict=True) if "/" in entry else ipaddress.ip_address(entry)
                except ValueError as error:
                    raise ValidationError("Use an exact IP address or CIDR.") from error
                prefix = getattr(network, "prefixlen", None)
                if prefix == 0:
                    raise ValidationError("An all-address CIDR is prohibited.")
                if prefix is not None and not network.is_private and prefix <= 16 and not data.get("acknowledge_wide_public_cidr_risk"):
                    raise ValidationError("Explicitly acknowledge a public CIDR with prefix /16 or wider.")
            lists[name] = entries
        return {"ipWhiteList": {name: ",".join(addresses) for name, addresses in lists.items()}}
    if contract == "project_update_trusted_projects":
        add, remove = data.get("add_project_names", []), data.get("remove_project_names", [])
        _require_distinct(add, remove)
        return {"add": add, "remove": remove}
    if contract == "project_update_outbound_internet_address":
        return _fields(data, {"old_address_list": "oldAddressList", "new_address_list": "newAddressList"})
    if contract == "project_update_tenant_role":
        return {"action": data["action"]}
    if contract == "project_update_status":
        return {"status": data["status"].upper()}
    return {"quota": data["quota_nickname"]}


def _role_body(contract, data):
    if contract == "project_update_users_to_role":
        add, remove = data.get("add_user_names", []), data.get("remove_user_names", [])
        _require_distinct(add, remove)
        return {"add": add, "remove": remove}
    body = {}
    if contract == "project_create_role":
        body = _fields(data, {"role_name": "name", "role_type": "type"})
        if data.get("acl") is not None:
            body["acl"] = _acl(data["acl"], role=True)
    else:
        if data.get("clear_policy") and data.get("policy") is not None:
            raise ValidationError("Choose policy replacement or explicit clearing.")
        acl = {
            label: _acl(data[key], role=True) for key, label in (("grant_acl", "grant"), ("revoke_acl", "revoke"))
            if data.get(key)
        }
        if acl:
            body["acl"] = acl
    if data.get("clear_policy"):
        body["policy"] = ""
    elif data.get("policy") is not None:
        body["policy"] = _json(data["policy"])
    if not body:
        raise ValidationError("Provide the exact role change.")
    return body


def _request_parts(operation, data, region):
    """Return the query and body with the same serialization as the owning SDK."""
    contract = operation.contract
    if contract == "project_update_description":
        return {}, {"comment": data["comment"]}
    if contract in {
        "project_create", "project_update_security",
        "project_update_ip_white_list", "project_update_trusted_projects",
        "project_update_outbound_internet_address", "project_update_tenant_role",
        "project_update_status", "project_update_default_quota",
    }:
        body = _project_body(contract, data)
        if contract not in {"project_update_status", "project_update_default_quota"}:
            body = _json(body)
        return {}, body
    if contract == "project_update_properties":
        if "settings" in data:
            settings = _project_properties(data["settings"])
            if not settings:
                raise ValidationError("Supply at least one project setting value.")
            return {}, {"properties": settings}
        return {}, {"properties": _json(data["properties"])}
    if contract in {"project_create_role", "project_update_role", "project_update_users_to_role"}:
        body = _role_body(contract, data)
        return {}, body if contract == "project_update_users_to_role" else _json(body)
    if contract == "project_create_package":
        if data.get("is_install") and data.get("resource_list") is not None:
            raise ValidationError("Installing a Package takes its source identity and no resources.")
        body = {"name": data["package_name"]}
        if data.get("resource_list") is not None:
            body["resourceList"] = _acl(data["resource_list"])
        return {"isInstall": str(data.get("is_install", False))}, _json(body)
    if contract == "project_update_package":
        _require_any(data, {"add", "remove"})
        return {}, _json({key: _package_change(data[key]) for key in ("add", "remove") if data.get(key) is not None})
    if contract == "project_create_schema":
        return _fields(data, {"comment": "comment"}), None
    if contract == "project_update_table_lifecycle":
        levels = _fields(data, {"tier_to_longterm": "TierToLongterm", "tier_to_low_frequency": "TierToLowFrequency"})
        if not levels:
            raise ValidationError("Provide at least one storage lifecycle rule.")
        return _fields(data, {"schema_name": "schemaName"}), {
            key: {wire[0].upper() + wire[1:]: value for wire, value in _camel_fields(level).items()}
            for key, level in levels.items()
        }
    if contract == "project_set_table_storage_tier":
        return {}, [_camel_fields(item) for item in data["items"]]
    if contract in {"cross_region_replication_create", "disaster_recovery_create"}:
        if not any(value is True for key, value in data.items() if key.startswith("acknowledge_")):
            raise ValidationError("Acknowledge the resource and cost impact.")
        return {"region": region}, _fields(data, {"project_name": "projectName", "backup_region": "backupRegion"})
    if contract == "network_link_create":
        return {}, _json({
            "name": data["network_link_name"], "type": data.get("type", "PASSTHROUGH"),
            "vpcId": data["vpc_id"], "region": region,
            "passthroughProperties": {"vSwitchId": data["vswitch_id"], "securityGroup": data["security_group_id"]},
        })
    if contract in {"quota_plan_create", "quota_plan_update"}:
        plan = data["plan"]
        if data.get("plan_name", plan["name"]) != plan["name"]:
            raise ValidationError("The request body and Quota plan target must match.")
        if plan["quota"]["nick_name"] != data["quota_nickname"]:
            raise ValidationError("The request body and parent Quota target must match.")
        return {}, _json({"name": plan["name"], "quota": _quota(plan["quota"], parent=True)})
    if contract == "quota_sub_quotas_update":
        names = [item["quota"]["nick_name"] for item in data["actions"]]
        if len(names) != len(set(names)):
            raise ValidationError("Each child Quota can appear only once.")
        for item in data["actions"]:
            if item["action"] != "delete" and (
                not item["quota"].get("type") or item["quota"].get("parameter") is None
            ):
                raise ValidationError("Create and update require a Quota type and parameters.")
        return {}, _json([{"action": item["action"], "quota": _quota(item["quota"])} for item in data["actions"]])
    if contract == "quota_schedule_update":
        schedules = []
        triggers = set()
        for item in data["schedules"]:
            schedule = {key: value for key, value in item.items() if value is not None}
            if item["type"] == "daily":
                at = (item.get("condition") or {}).get("at")
                timezone = item.get("timezone")
                if not at or not timezone:
                    raise ValidationError("A daily schedule requires condition.at and timezone.")
                trigger = (at, timezone)
                if not schedule.get("id"):
                    schedule["id"] = "daily_" + at.replace(":", "_")
            else:
                trigger = ("once",)
            if trigger in triggers:
                raise ValidationError("Each trigger may appear only once in a Quota schedule.")
            triggers.add(trigger)
            schedules.append(schedule)
        return {}, _json(schedules)
    if contract.startswith("quota_routing_rule_"):
        query = {"quotaPath": data["quota_nickname"], "pathType": "nickname"}
        if operation.method == "DELETE":
            return query, None
        if data.get("rule_name", data["rule"]["name"]) != data["rule"]["name"]:
            raise ValidationError("The request body and routing rule target must match.")
        return query, _json(_camel_fields(data["rule"], {"project_names": "projectList"}))
    if contract in {"maxagent_time_task_create", "maxagent_time_task_update"}:
        _require_any(data, {"task_name", "trigger_time", "task_content", "status", "template_id", "push_type", "push_config", "ext_info"})
        for field, limit in (("task_name", 256), ("trigger_time", 256), ("task_content", 65536)):
            value = data.get(field)
            if value is not None and (not value.strip() or len(value.encode()) > limit):
                raise ValidationError(f"Use nonempty {field} up to {limit} UTF-8 bytes.")
        body = _camel_fields(data)
        if data.get("push_config") is not None:
            body["pushConfig"] = _json(data["push_config"])
        if contract == "maxagent_time_task_create":
            body["agentType"] = "MaxAgent-Ops"
        return {}, _json(body)
    if contract == "maxagent_time_task_trigger":
        return {}, {"taskId": data["task_id"]}
    if contract == "maxagent_time_task_delete":
        return {"taskId": data["task_id"]}, None
    if contract in {
        "cross_region_replication_delete", "disaster_recovery_delete", "network_link_delete", "quota_plan_delete",
    }:
        return {}, None
    raise RuntimeError(f"No request serialization for {contract}")


def _validate_write(operation, request):
    error = next(_validators()[operation.contract].iter_errors(request), None)
    if error is not None:
        location = ".".join(map(str, error.absolute_path))
        raise ValidationError(f"The request does not match the {operation.action} arguments." + (
            f" Check field {location}." if location else ""
        ))
    _require_exact_confirmation(request)


def complete_quota_plan(backend, command, request):
    """Resolve named allocation edits against the exact plan before replacing it."""
    from .quota_ha_restore import ID_FIELDS, PARAMETERS

    operation = OPS_WRITES[command]
    _validate_write(operation, request)
    api = OperationSources(backend)
    _request_parts(operation, request, api.region)  # Reject conflicting bounds and selectors before reading.
    nickname = request["quota_nickname"]
    base = request.get("plan_name", "Default")
    path = f"/api/v1/quotas/{quote(nickname, safe='')}/plans/{quote(base, safe='')}"
    snapshot, source = api.maxcompute("GetQuotaPlan", path)
    root = snapshot.get("quota")
    if (snapshot.get("name") != base or not isinstance(root, dict) or root.get("nickName") != nickname
            or root.get("parentId") or not isinstance(root.get("subQuotaInfoList"), list)):
        raise BackendConnectionError("The source did not identify the exact parent Quota and plan.", context=source)

    def allocation(record, changes):
        params = record.get("parameter")
        billing = record.get("billingPolicy")
        if (any(not isinstance(record.get(k), str) or not record[k] for k in ("id", "name", "type", "version"))
                or record.get("regionId") not in (None, api.region)
                or not isinstance(params, dict) or any(type(params.get(k)) is not int for k in ("minCU", "maxCU"))
                or not isinstance(billing, dict)):
            raise BackendConnectionError("The plan returned an incomplete Quota allocation.", context=source)
        for field in ("id", "version", "type"):
            if field in changes and changes[field] != record[field]:
                raise ValidationError(f"The supplied Quota {field} differs from the current plan.")
        return {
            **_fields(record, ID_FIELDS),
            "parameter": {**_fields(params, PARAMETERS), **changes.get("parameter", {})},
            "billing_policy": _fields(billing, {"odpsSpecCode": "odps_spec_code", "billingMethod": "billing_method"}),
        }

    plan = request["plan"]
    edits = plan["quota"]
    parent = allocation(root, edits)
    children = edits.get("sub_quotas", [])
    remaining = {child["nick_name"]: child for child in children}
    if len(remaining) != len(children):
        raise ValidationError("Specify each --child nickname once.")
    parent["sub_quotas"] = []
    names, ids = set(), {parent["id"]}
    for child in root["subQuotaInfoList"]:
        if (not isinstance(child, dict) or not isinstance(child.get("nickName"), str) or not child["nickName"]
                or child["nickName"] in names or child.get("parentId") != parent["id"] or child.get("subQuotaInfoList")):
            raise BackendConnectionError("The plan returned an invalid or duplicate child Quota.", context=source)
        name = child["nickName"]
        item = allocation(child, remaining.pop(name, {}))
        if item["id"] in ids:
            raise BackendConnectionError("The plan returned a duplicate Quota ID.", context=source)
        names.add(name)
        ids.add(item["id"])
        parent["sub_quotas"].append(item)
    if remaining:
        raise ValidationError("Use --child only for existing child Quota nicknames in the selected plan.")
    return {**request, "plan": {"name": plan["name"], "quota": parent}}


def run_ops_write(backend, command, request):
    if command == "storage.estimate":
        from .operation_details import read_details

        return read_details(OperationSources(backend), "storage_details_get", request, start_if_missing=True)
    operation = OPS_WRITES[command]
    _validate_write(operation, request)
    api = OperationSources(backend)
    schedule = command.startswith("schedule.")
    if schedule and "task_id" in request:
        from .operations import path_id

        task_id = path_id(request["task_id"])
        detail = api.read("GetTimeTask", OPS_WRITES["schedule.update"].path,
                          query={"taskId": task_id}).get("data")
        if (not isinstance(detail, dict) or detail.get("taskId") != task_id
                or detail.get("agentType") != "MaxAgent-Ops"):
            raise ValidationError("Select a MaxAgent schedule managed by this command.")
    query, body = _request_parts(operation, request, api.region)
    if command == "meta.project.update-properties" and "settings" in request:
        operation = OPS_WRITES["meta.project.update-description"]
    from ..backends.fe.resource_writes import NATIVE_WRITES, native_write
    from ..backends.fe.resources import FE

    # A Tunnel Quota setting uses the gateway operator identity. Keep the whole request together.
    operator_update = command == "meta.project.update-properties" and bool(request.get("settings", {}).get("tunnel_quota"))
    if operation.action in NATIVE_WRITES and not operator_update:
        outcome, request_id = native_write(backend, operation.action, request, body)
        return {"action": operation.action, "result": outcome,
                "source": api.provenance(operation.action, request_id, service=FE),
                "verification": "read_back_required"}
    identifiers = {
        key: quote(request[key], safe="")
        for _, key, _, _ in Formatter().parse(operation.path) if key is not None
    }
    if operation.contract == "quota_sub_quotas_update":
        body = _complete_child_quota_actions(api, identifiers["quota_nickname"], request["quota_nickname"], body)
    result = api._request(
        operation.action, operation.path.format(**identifiers), method=operation.method, query=query, body=body,
        write=True, request_body_type="formData" if operation.action == "UpdateProjectProperties" else "json",
    )
    origin = api.provenance(operation.action, result.get("requestId"), service="MaxCompute")
    outcome = result.get("data")
    if schedule:
        _verify_schedule_outcome(command, request, outcome, origin)
    return {
        "action": operation.action,
        "result": outcome,
        "source": origin,
        "verification": "read_back_required",
    }


def _complete_child_quota_actions(api, path_nickname, nickname, body):
    actions = json.loads(body)
    if all(item["action"] == "update" for item in actions):
        return body
    parent, source = api.maxcompute("GetQuota", f"/api/v1/quotas/{path_nickname}")
    if parent.get("nickName") != nickname or parent.get("regionId") != api.region:
        raise BackendConnectionError("Could not confirm the exact parent Quota before writing.", context=source)
    child_records = parent.get("subQuotaInfoList", [])
    if not isinstance(child_records, list) or any(
        not isinstance(record, dict) or not isinstance(record.get("nickName"), str) for record in child_records
    ):
        raise BackendConnectionError("The parent Quota returned invalid child metadata.", context=source)
    children = {item["nickName"]: item for item in child_records}
    if len(children) != len(child_records):
        raise BackendConnectionError("The parent Quota returned duplicate child names.", context=source)
    for item in actions:
        quota = item["quota"]
        name = quota["nickName"]
        if item["action"] == "create":
            if name in children:
                raise ValidationError("The child Quota already exists.")
            billing = parent.get("billingPolicy") or {}
            if (not all(parent.get(field) for field in ("creatorId", "cluster", "id"))
                    or not billing.get("billingMethod") or not billing.get("odpsSpecCode")):
                raise BackendConnectionError("The parent Quota did not return its creation defaults.", context=source)
            quota.setdefault("cluster", parent["cluster"])
            quota.setdefault("parentId", parent["id"])
            quota.setdefault("billingPolicy", {})
            for field in ("billingMethod", "odpsSpecCode"):
                quota["billingPolicy"].setdefault(field, billing[field])
            quota["creatorId"] = parent["creatorId"]
            quota.setdefault("parameter", {}).setdefault("adhocCU", 0)
        if item["action"] == "delete":
            existing = children.get(name)
            if existing is None:
                raise ValidationError("The child Quota was not found under the specified parent.")
            if quota.get("id", existing.get("id")) != existing.get("id"):
                raise ValidationError("The supplied child Quota ID no longer matches its nickname.")
            if not existing.get("id") or not existing.get("parameter"):
                raise BackendConnectionError("The child Quota did not return its deletion metadata.", context=source)
            item["quota"] = _fields(existing, {field: field for field in (
                "nickName", "id", "name", "cluster", "creatorId", "parentId", "type", "status",
                "billingPolicy", "parameter", "version",
            )})
    return _json(actions)


def _verify_schedule_outcome(command, request, outcome, origin):
    if command in {"schedule.update", "schedule.delete"} and outcome == "success":
        return
    if command != "schedule.delete" and isinstance(outcome, dict):
        task_id = outcome.get("taskId")
        execution_id = outcome.get("executionId")
        if (isinstance(task_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", task_id)
                and request.get("task_id", task_id) == task_id
                and (command != "schedule.trigger" or
                     isinstance(execution_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", execution_id))):
            return
    raise BackendConnectionError("The schedule change outcome is unverified. Read back the original task.",
                                 context=origin)
