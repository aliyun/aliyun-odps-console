"""Read-only Standard CU to HA restore planning on compatible Quota snapshots."""

import re
from urllib.parse import quote

from ..exceptions import BackendConnectionError, ValidationError

NAME = re.compile(r"[A-Za-z0-9_-]{1,128}")
PARAMETERS = {
    "minCU": "min_cu", "maxCU": "max_cu", "adhocCU": "adhoc_cu",
    "elasticMinCU": "elastic_min_cu", "elasticMaxCU": "elastic_max_cu", "elasticReservedCU": "elastic_reserved_cu",
    "forceReservedMin": "force_reserved_min", "enablePriority": "enable_priority", "singleJobCULimit": "single_job_cu_limit",
    "schedulerType": "scheduler_type", "autoScaleCPULimit": "auto_scale_cpu_limit",
}
CONSERVED = ("min_cu", "adhoc_cu", "elastic_max_cu")
ID_FIELDS = {"nickName": "nick_name", "type": "type", "id": "id", "name": "name",
             "version": "version", "parentId": "parent_id", "cluster": "cluster", "status": "status"}


def _parameter(resource):
    params = resource.get("parameter")
    if not isinstance(params, dict) or any(type(params.get(k)) is not int for k in ("minCU", "maxCU")):
        raise ValidationError("Quota snapshot is missing the minimum or maximum CU.")
    unsupported = sorted(key for key, value in params.items()
                         if key not in PARAMETERS and value not in (None, False, 0, "", [], {}))
    if unsupported:
        raise ValidationError(f"Restore cannot carry Quota fields: {', '.join(unsupported)}.")
    return {dest: params[key] for key, dest in PARAMETERS.items() if key in params and params[key] is not None}


def _children(plan, root):
    quota = plan.get("quota")
    if not isinstance(quota, dict) or quota.get("id") != root["id"] or quota.get("nickName") != root["nickName"]:
        raise BackendConnectionError("A plan did not identify the selected Quota.")
    children = quota.get("subQuotaInfoList")
    if not isinstance(children, list) or not children or any(not isinstance(item, dict) for item in children):
        raise BackendConnectionError("A plan did not return its child Quotas.")
    names, order = {}, []
    for item in children:
        name, source_id, created = item.get("nickName"), str(item.get("id", "")), item.get("createTime")
        if (not isinstance(name, str) or not NAME.fullmatch(name) or name in names or
                not re.fullmatch(r"[0-9]+", source_id) or type(created) is not int or
                item.get("parentId") != root["id"] or item.get("type") != "FUXI_OFFLINE" or
                item.get("strategy") not in (None, "NoPreempt") or item.get("affinity") or item.get("affinityRules")):
            raise ValidationError("A child Quota identity or configuration is incompatible with restore.")
        names[name] = item
        order.append((created, int(source_id), name))
    order.sort()
    if len({item[1] for item in order}) != len(order):
        raise ValidationError("A child Quota ID occurs more than once in the plan.")
    return names, order[0][2]


def _restore_nick(source, target_id):
    suffix = f"_ha_{source['id']}_{target_id}"
    if len(suffix) >= 32:
        raise ValidationError("The generated child nickname cannot retain both source and target IDs.")
    return source["nickName"][:32 - len(suffix)] + suffix


def _write_quota(snapshot, parameter, *, new_name=None):
    if new_name is not None:
        return {"nick_name": new_name, "type": "FUXI_OFFLINE", "parameter": parameter}
    if any(snapshot.get(key) is None for key in ("id", "name", "version")):
        raise BackendConnectionError("The target snapshot lacks an ID, internal name or version.")
    return {**{dest: snapshot[key] for key, dest in ID_FIELDS.items() if snapshot.get(key) is not None},
            "parameter": parameter}


def _schedules(value, timezone, *, source, active):
    if value == {}:
        return {}
    if isinstance(value, dict):
        value = value.get("schedules", [value])
    if not isinstance(value, list):
        raise BackendConnectionError("The schedule source did not return verified rules.")
    schedules = {}
    for rule in value:
        if not isinstance(rule, dict):
            raise ValidationError("Quota schedule contains a malformed rule.")
        if rule.get("type") == "once":
            if source or rule.get("plan") == active and not rule.get("condition"):
                continue
            raise ValidationError("Wait for the existing one-time plan switch to settle before restoring.")
        condition = rule.get("condition")
        at = condition.get("at") if isinstance(condition, dict) else None
        plan = rule.get("plan")
        if (rule.get("type") != "daily" or not isinstance(condition, dict) or set(condition) != {"at"} or
                rule.get("timezone") != timezone or not isinstance(at, str) or
                not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", at) or
                not isinstance(plan, str) or not NAME.fullmatch(plan) or at in schedules):
            raise ValidationError("Quota schedule has an incompatible rule, timezone or duplicate time.")
        schedules[at] = {key: rule[key] for key in ("id", "type", "plan", "condition", "timezone") if rule.get(key) is not None}
    return schedules


def _snapshot(api, name, timezone, *, source):
    route = "/api/v1/quotas/" + quote(name, safe="")
    root, origin = api.maxcompute("QueryQuota", route + "/query")
    if (root.get("nickName") != name or root.get("regionId") != api.region or root.get("status") != "ON"
            or root.get("parentId") is not None or not re.fullmatch(r"[0-9]+", str(root.get("id", "")))
            or not root.get("tenantId") or root.get("type") != "FUXI_OFFLINE"):
        raise ValidationError("Select an enabled offline primary Quota in the current region.")
    effective, effective_origin = api.maxcompute("GetEffectivePlan", route + "/effectivePlan/")
    listed, plans_origin = api.maxcompute("ListQuotasPlans", route + "/plans")
    raw_schedules, schedule_origin = api.maxcompute("GetQuotaSchedule", route + "/schedule",
                                                  query={"displayTimezone": timezone})
    plans = {}
    rows = listed.get("planList")
    if not isinstance(rows, list) or not rows or len(rows) > 100 or listed.get("marker") or listed.get("nextPageToken"):
        raise BackendConnectionError("The source did not return a complete bounded Quota plan list.")
    sources = [origin, effective_origin, plans_origin, schedule_origin]
    if any(not item.get("requestId") for item in sources):
        raise BackendConnectionError("The Quota snapshot has an unverified source receipt.")
    for item in rows:
        plan = item.get("name") if isinstance(item, dict) else None
        if not isinstance(plan, str) or not NAME.fullmatch(plan) or plan in plans:
            raise BackendConnectionError("The source returned an ambiguous Quota plan.")
        if not isinstance(item.get("quota"), dict):
            item, receipt = api.maxcompute("GetQuotaPlan", route + "/plans/" + quote(plan, safe=""))
            if item.get("name") != plan or not receipt.get("requestId"):
                raise BackendConnectionError("The plan details did not verify the selected plan.")
            sources.append(receipt)
        _children(item, root)
        plans[plan] = item
    active = effective.get("name")
    if active not in plans or "Default" not in plans:
        raise ValidationError("The current and Default Quota plans must both be visible.")
    _children(effective, root)
    return root, effective, plans, _schedules(raw_schedules, timezone, source=source, active=active), sources


def plan_quota_ha_restore(api, request):
    if set(request) - {"source", "target", "timezone"}:
        raise ValidationError("Select exact source and target Quota nicknames and the schedule timezone.")
    source, target = request.get("source"), request.get("target")
    timezone = request.get("timezone", "UTC+8")
    if (any(not isinstance(name, str) or not NAME.fullmatch(name) for name in (source, target)) or
            source == target or not isinstance(timezone, str) or not re.fullmatch(r"UTC[+-](?:[0-9]|1[0-2])", timezone)):
        raise ValidationError("Supply distinct source and target nicknames and a UTC-offset display timezone.")
    src, active_src, src_plans, src_schedule, src_origins = _snapshot(api, source, timezone, source=True)
    dst, active_dst, dst_plans, dst_schedule, dst_origins = _snapshot(api, target, timezone, source=False)
    for root, specification in ((src, "OdpsPlusStandard"), (dst, "OdpsPlusHa")):
        billing = root.get("billingPolicy") or {}
        if billing.get("odpsSpecCode") != specification or billing.get("billingMethod") != "subscription":
            raise ValidationError("Restore requires a Standard prepaid source and an HA prepaid target.")
    if src["id"] == dst["id"] or src["tenantId"] != dst["tenantId"] or any(
        _parameter(src)[key] != _parameter(dst)[key] for key in ("min_cu", "max_cu")
    ):
        raise ValidationError("Source and target must have the same tenant and primary minimum and maximum CU.")
    src_children, src_default = _children(active_src, src)
    dst_children, dst_default = _children(active_dst, dst)
    mapping = {name: dst_default if name == src_default else _restore_nick(child, dst["id"])
               for name, child in src_children.items()}
    if len(set(mapping.values())) != len(mapping) or set(dst_children) - set(mapping.values()):
        raise ValidationError("The target contains unmatched or conflicting child Quotas.")
    if set(dst_plans) - set(src_plans):
        raise ValidationError("The target has saved plans outside the source scope.")
    def schedule_identity(rule):
        return {key: value for key, value in rule.items() if key != "id"}
    for at, rule in dst_schedule.items():
        if at not in src_schedule or schedule_identity(rule) != schedule_identity(src_schedule[at]):
            raise ValidationError("The target has a conflicting daily schedule.")
    if any(rule["plan"] not in src_plans for rule in src_schedule.values()):
        raise ValidationError("A source schedule references an unverified plan.")

    def expected_parameters(src_plan):
        items, default = _children(src_plan, src)
        if set(items) != set(mapping) or default != src_default:
            raise ValidationError("Source plans disagree about the child Quota inventory.")
        return {mapping[name]: _parameter(child) for name, child in items.items()}

    def matches(plan, expected):
        items, _ = _children(plan, dst)
        return set(items) == set(expected) and all(_parameter(items[name]) == value for name, value in expected.items())

    desired = expected_parameters(active_src)
    target_current = {name: _parameter(child) for name, child in dst_children.items()}
    for key in CONSERVED:
        if sum(value.get(key, 0) for value in desired.values()) != sum(value.get(key, 0) for value in target_current.values()):
            raise ValidationError(f"Source and target do not conserve the same {key} in the effective plans.")
    next_step = None
    for name, parameters in desired.items():
        if name != dst_default and name in target_current and target_current[name] != parameters:
            # A target already on another known plan is handled by a verified
            # plan switch, never by overwriting a possibly intentional allocation.
            if active_dst["name"] == active_src["name"] or active_dst["name"] == "Default":
                raise ValidationError("An existing restored child has a conflicting allocation.")
    missing = [name for name in desired if name not in target_current]
    if missing:
        default = target_current[dst_default]
        adjusted = dict(default)
        for key in CONSERVED:
            remaining = default.get(key, 0) - sum(desired[name].get(key, 0) for name in missing)
            if remaining < 0:
                raise ValidationError(f"The target default Quota has insufficient {key}.")
            if key in default or remaining != 0:
                adjusted[key] = remaining
        actions = [{"action": "create", "quota": _write_quota(None, desired[name], new_name=name)} for name in missing]
        actions.append({"action": "update", "quota": _write_quota(dst_children[dst_default], adjusted)})
        next_step = {"command": "quota.sub-quota.batch-update", "request": {"quota_nickname": target, "actions": actions}}
    for name in sorted(src_plans, key=lambda name: (name == "Default", name)):
        expected = expected_parameters(src_plans[name])
        existing = dst_plans.get(name)
        if existing and matches(existing, expected) and _parameter(existing["quota"]) == _parameter(src_plans[name]["quota"]):
            continue
        if existing and name != "Default":
            raise ValidationError("A target plan has the source name but a different allocation.")
        if next_step is not None:
            continue
        if name == "Default" and active_dst["name"] == "Default" and active_src["name"] != "Default":
            active_name = active_src["name"]
            named = dst_plans.get(active_name)
            if not named or not matches(named, desired):
                raise ValidationError("Verify a matching named plan before changing the active Default plan.")
            rules = [*dst_schedule.values(), {"type": "once", "plan": active_name}]
            next_step = {"command": "quota.schedule.update", "request": {"quota_nickname": target, "schedules": rules}}
            continue
        template = existing["quota"] if existing else active_dst["quota"]
        target_plan_children = _children(existing, dst)[0] if existing else dst_children
        if set(target_plan_children) - set(expected):
            raise ValidationError("The target plan has an unmatched child Quota.")
        root = _write_quota(template, _parameter(src_plans[name]["quota"]))
        root["sub_quotas"] = [_write_quota(target_plan_children.get(child) or dst_children[child], value)
                              for child, value in expected.items()]
        body = {"quota_nickname": target, "plan": {"name": name, "quota": root}}
        if existing:
            body["plan_name"] = name
        next_step = {"command": "quota.plan.update" if existing else "quota.plan.create", "request": body}
    if next_step is None and not matches(active_dst, desired):
        target_active = dst_plans.get(active_src["name"])
        if not target_active or not matches(target_active, desired):
            raise ValidationError("The source effective allocation cannot be verified on the target.")
        rules = [*dst_schedule.values(), {"type": "once", "plan": active_src["name"]}]
        next_step = {"command": "quota.schedule.update", "request": {"quota_nickname": target, "schedules": rules}}
    if next_step is None and set(dst_schedule) != set(src_schedule):
        schedules = [dst_schedule.get(at, {key: value for key, value in rule.items() if key != "id"})
                     for at, rule in sorted(src_schedule.items())]
        next_step = {"command": "quota.schedule.update", "request": {"quota_nickname": target, "schedules": schedules}}
    return {"source": source, "target": target, "childMapping": mapping, "desiredAllocation": desired,
            "plans": sorted(src_plans), "dailySchedule": list(src_schedule.values()), "timezone": timezone,
            "provenance": {"source": src_origins, "target": dst_origins}, "nextStep": next_step,
            "status": "ready_for_review" if next_step else "verified"}
