"""Run and resume a scoped TopConsole Quota analysis."""

import os
import re
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from shlex import quote as shell_quote
from time import monotonic, sleep
from urllib.parse import quote
from uuid import uuid4

from ..contracts.timezones import configured_timezone
from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    MaxCError,
    NotFoundError,
    ValidationError,
)
from ..models import AgentHints, Envelope, SuggestedAction
from ..runtime.managed_shell import MANAGED_SHELL_STATE
from ..state.jobs import JobStore
from ..state.permissions import (
    close_private_directory,
    lock_file_descriptor,
    open_private_directory,
    open_private_file_at,
)

_STAGES = {
    "demand": ("QuotaHistoryRequestAnalysis", "historyRequestAnalysis"),
    "assess": ("QuotaScheduleEffectAnalysis", "scheduleEffectAnalysis"),
    "recommend": ("QuotaScheduleSuggestion", "scheduleSuggestion"),
}
_ANALYSIS_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_RECEIPT_ID = re.compile(r"[a-f0-9]{32}")
_CLOCK = re.compile(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]")
_QUOTA = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}")
_PROJECT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")
_NO_EXISTING_QUOTA = "COST_OPTI_FAKE_NICK_NAME_MAXC"


def analysis_request(mode, *, quota, projects, target_quota, start, end, baselines, targets):
    project_list = sorted(item.strip() for item in projects.split(",")) if projects is not None else []
    if quota is not None and (project_list or target_quota is not None):
        raise ValidationError("Use --quota alone or --projects with an optional --target-quota.")
    if projects is not None and (
        not 1 <= len(project_list) <= 50 or len(set(project_list)) != len(project_list)
        or any(not _PROJECT.fullmatch(name) for name in project_list)
    ):
        raise ValidationError("Supply 1 to 50 distinct, exact project names.")
    if project_list and mode == "assess" and target_quota is None:
        raise ValidationError("Project assessment needs --target-quota with an existing prepaid Quota.")
    nickname = quota if quota is not None else target_quota
    if nickname is not None and (not _QUOTA.fullmatch(nickname) or nickname == _NO_EXISTING_QUOTA):
        raise ValidationError("Supply an exact compute Quota nickname.")
    if nickname is None and not project_list:
        raise ValidationError("Supply --quota or --projects.")
    if any(value is not None and not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value)
           for value in (start, end)):
        raise ValidationError("Use calendar dates in YYYY-MM-DD format.")
    try:
        if end:
            last = date.fromisoformat(end)
        else:
            last = datetime.now(configured_timezone()).date() - timedelta(days=1)
        first = date.fromisoformat(start) if start else last - timedelta(days=29)
    except ValueError as exc:
        raise ValidationError("Use calendar dates in YYYY-MM-DD format.") from exc
    if not 0 <= (last - first).days <= 31:
        raise ValidationError("Use an ordered date range with at most 31 days between endpoints.")
    baseline_times = list(baselines or ())
    expectations = []
    for target in targets or ():
        match = re.fullmatch(r"([0-9]{2}:[0-9]{2})=([0-9]{1,4})m", target)
        if not match or int(match[2]) >= 1440:
            raise ValidationError("Use --target HH:MM=Nm with a delay from 0 to 1439 minutes.")
        baseline_times.append(match[1])
        expectations.append({"baselineTime": match[1], "delayTime": int(match[2])})
    if (
        len(baseline_times) > 24
        or len(set(baseline_times)) != len(baseline_times)
        or any(not _CLOCK.fullmatch(time) for time in baseline_times)
    ):
        raise ValidationError("Supply up to 24 distinct baseline times in HH:MM format.")
    if mode != "demand" and not baseline_times:
        raise ValidationError("Supply --baseline for assessment or --target for recommendations.")
    return {
        "mode": mode,
        "quota": nickname,
        "projects": project_list,
        "beginDate": first.strftime("%Y%m%d"),
        "endDate": last.strftime("%Y%m%d"),
        "baselineTimes": sorted(baseline_times),
        "baselineExpectation": sorted(expectations, key=lambda row: row["baselineTime"]),
    }


def _analysis_call(api, request, stage, analyze_id=None):
    action, segment = _STAGES[stage]
    if request["projects"]:
        action += "WithProjects"
        segment += "WithProjects"
    nickname = request["quota"] or _NO_EXISTING_QUOTA
    path = "/api/v1/quotas/" + quote(nickname, safe="") + "/" + segment
    if analyze_id:
        action = "Get" + action
        reply = api._request(action, path + "/" + quote(analyze_id, safe=""))
    else:
        action = "Create" + action
        body = {key: request[key] for key in ("beginDate", "endDate")}
        if request["projects"]:
            body["projectList"] = request["projects"]
        if stage != "demand":
            body["baselineTimes"] = request["baselineTimes"]
        if stage == "recommend":
            body["baselineExpectation"] = request["baselineExpectation"]
        reply = api._request(action, path, method="POST", body=body, write=True)
    origin = api.provenance(action, reply.get("requestId"), service="MaxCompute")
    if reply.get("errorCode") or str(reply.get("httpCode") or "200") not in {"200", "201", "202"}:
        raise BackendConnectionError("The source rejected this analysis request.", context=origin)
    return reply.get("data"), origin


@contextmanager
def _analysis_lock(state_dir, analysis_ref):
    directory = open_private_directory(state_dir)
    try:
        name = f"quota-analysis-{analysis_ref}.lock"
        descriptor = open_private_file_at(
            directory, name, os.O_RDWR, create=True, display_path=state_dir / name,
        )
        try:
            with lock_file_descriptor(descriptor, exclusive=True):
                yield
        finally:
            os.close(descriptor)
    finally:
        close_private_directory(directory)


def _validate_result(stage, data, request, analyze_id, origin):
    if not isinstance(data, dict):
        raise BackendConnectionError("The analysis source returned an invalid result.", context=origin)
    if (
        data.get("analyzeId") != analyze_id
        or data.get("nickname") != (request["quota"] or _NO_EXISTING_QUOTA)
        or str(data.get("beginDate")) != request["beginDate"] or str(data.get("endDate")) != request["endDate"]
        or data.get("region") != origin["region"]
        or (request["projects"] and data.get("projectList") != request["projects"])
    ):
        raise BackendConnectionError("The source returned a result for a different analysis.", context=origin)
    status = data.get("status")
    if status == "pending":
        return None
    if status != "ok":
        raise FeatureUnavailableError("The source did not complete this Quota analysis.", context=origin)
    if stage == "demand":
        result = data.get("quotaUsageProfileResultDTO", data)
        if request["projects"]:
            required = ["projectsUsage"] + (["quotaUsage"] if request["quota"] else [])
            fields = ("projectsUsage", "projectsValidDateNum", "quotaUsage", "quotaValidDateNum", "projectsCostPerDay")
        else:
            required = ["quotaUsage"]
            fields = ("quotaUsage", "validDateNum")
        if not isinstance(result, dict) or any(
            not isinstance(result.get(field), list) or len(result[field]) != 1440
            or any(not isinstance(point, dict) or type(point.get("normal")) is not int for point in result[field])
            for field in required
        ):
            raise FeatureUnavailableError(
                "The history did not yield a usable daily CU demand profile.", context=origin,
            )
        return {field: result[field] for field in fields if field in result}
    result = data.get("quotaPlanSimulationResultDTO", data)
    if (
        not isinstance(result, dict) or not isinstance(result.get("quotaPlan"), dict)
        or not isinstance(result.get("baselineEffect"), list)
        or any(not isinstance(row, dict) for row in result["baselineEffect"])
        or sorted(str(row.get("baselineTime")) for row in result["baselineEffect"]) != request["baselineTimes"]
    ):
        raise BackendConnectionError("The source omitted the simulated plan or baseline results.", context=origin)
    return {field: result[field] for field in ("quotaPlan", "quotaUsage", "baselineEffect", "costPerDay", "projectsCostPerDay")
            if field in result}


def _summarized_stages(stages):
    output = {}
    for stage, receipt in stages.items():
        output[stage] = dict(receipt)
        if "result" not in receipt:
            continue
        result = dict(receipt["result"])
        output[stage]["result"] = result
        for name in ("quotaUsage", "projectsUsage"):
            points = result.pop(name, None)
            if points and stage == "demand":
                result[name + "HourlyPeakCU"] = [
                    max(point["normal"] for point in points[offset:offset + 60])
                    for offset in range(0, len(points), 60)
                ]
    return output


def _envelope(command, analysis_ref, context, *, pending=False, needs_write=False, user_agent=None, summary=False):
    stages = _summarized_stages(context["stages"]) if summary else context["stages"]
    data = {"analysisRef": analysis_ref, "request": context["request"], "stages": stages}
    hints = None
    if stages.get("demand", {}).get("status") == "no_data":
        request = context["request"]
        scope = "the selected Quota"
        if request["projects"]:
            scope = (
                "the selected projects or the target Quota's prepaid baseline"
                if request["quota"] else "the selected projects"
            )
        data.update(
            analysisStatus="no_data",
            reason="insufficient_history",
            message=f"No analysis task was created. Historical CU demand for {scope} "
                    "may be unavailable or cover fewer than three valid days. "
                    "The service did not return a specific cause or a valid-day count.",
            suggestion=f"Choose a completed date range with at least three days of CU demand history for {scope}.",
        )
    if pending:
        followup = f"maxc quota analysis resume {analysis_ref}"
        if user_agent:
            followup = f"maxc --user-agent {shell_quote(user_agent)} quota analysis resume {analysis_ref}"
        if summary:
            followup += " --summary"
        if needs_write:
            followup += " --allow-write"
        hints = AgentHints(actions=[SuggestedAction(
            "quota.analysis.resume", "Continue the same Quota analysis", followup + " --json",
            effect="write" if needs_write else "read", confirmation_required=needs_write,
        )])
    return Envelope(
        command=command, status="pending" if pending else "success", data=data,
        metadata={"backend": "topconsole", "region": context["region"]}, agent_hints=hints,
    )


def run_analysis(app, api, mode, *, request=None, analysis_ref=None, wait, allow_write, user_agent=None, summary=False):
    if not app.remote_jobs:
        raise FeatureUnavailableError("Quota analysis requires a MaxCompute connection.")
    if not 0 <= wait <= 600:
        raise ValidationError("Use --wait from 0 to 600 seconds.")
    if not api.region:
        raise FeatureUnavailableError("Configure the original MaxCompute region for Quota analysis.")
    command = "quota.analysis." + mode
    if request is not None:
        analysis_ref = uuid4().hex
    if not isinstance(analysis_ref, str) or not _RECEIPT_ID.fullmatch(analysis_ref):
        raise ValidationError("Supply the analysisRef returned by MaxC.")
    managed_state = os.environ.get(MANAGED_SHELL_STATE)
    state_dir = Path(managed_state) if managed_state else app.config.state_dir
    if managed_state is not None and not Path(managed_state).is_absolute():
        raise FeatureUnavailableError("The managed Quota analysis state is unavailable.")
    store = JobStore(state_dir) if managed_state else app._ensure_job_store()
    key = "quota-analysis:" + analysis_ref
    deadline = monotonic() + wait
    with _analysis_lock(state_dir, analysis_ref):
        if request is not None:
            context = {"region": api.region, "request": request, "stages": {}}
        else:
            context = store.get_remote_job_context(key)
            if context is None:
                raise NotFoundError("This MaxC state directory does not contain that Quota analysis.")
            if context["region"] != api.region:
                raise ValidationError("Select the original MaxCompute region to resume this analysis.")
        try:
            return _advance(
                api, command, context, analysis_ref, store, key, deadline=deadline, wait=wait,
                allow_write=allow_write, user_agent=user_agent, summary=summary,
            )
        except MaxCError as error:
            error.context = {**(error.context or {}), "analysisRef": analysis_ref}
            raise


def _advance(api, command, context, analysis_ref, store, key, *, deadline, wait, allow_write, user_agent, summary):
    request = context["request"]
    stages = context["stages"]
    ordered = tuple(_STAGES)
    stages_to_run = ordered[:ordered.index(request["mode"]) + 1]
    if request["quota"] is None:
        stages_to_run = tuple(stage for stage in stages_to_run if stage != "assess")
    for index, stage in enumerate(stages_to_run):
        receipt = stages.get(stage)
        if receipt is None:
            if not allow_write:
                return _envelope(command, analysis_ref, context, pending=True, needs_write=True, user_agent=user_agent, summary=summary)
            # Persist intent before sending a non-idempotent POST. If the response
            # is lost, resume cannot safely infer that the POST was never received.
            receipt = stages[stage] = {"status": "submitting"}
            store.save_remote_job_context(key, context)
            try:
                body, origin = _analysis_call(api, request, stage)
            except MaxCError as error:
                error.recoverable = False
                raise
            analyze_id = body.get("analyzeId") if isinstance(body, dict) else None
            if stage == "demand" and (
                body is None or body == {}
                or (isinstance(body, dict) and "analyzeId" in body and analyze_id in ("", None))
            ):
                receipt.update(status="no_data", submitSource=origin)
                store.save_remote_job_context(key, context)
            elif isinstance(analyze_id, str) and _ANALYSIS_ID.fullmatch(analyze_id):
                receipt.update(status="pending", analyzeId=analyze_id, submitSource=origin)
                store.save_remote_job_context(key, context)
                if wait == 0 or monotonic() >= deadline:
                    return _envelope(command, analysis_ref, context, pending=True, user_agent=user_agent, summary=summary)
            else:
                raise BackendConnectionError("The source returned no valid analysis ID.", recoverable=False, context=origin)
        if receipt["status"] == "submitting":
            raise BackendConnectionError(
                "The submission has no verified analysis ID. Its outcome cannot be resumed safely.",
                recoverable=False,
            )
        if receipt["status"] == "no_data":
            return _envelope(command, analysis_ref, context, summary=summary)
        while receipt["status"] == "pending":
            response, origin = _analysis_call(api, request, stage, receipt["analyzeId"])
            result = _validate_result(stage, response, request, receipt["analyzeId"], origin)
            if result is not None:
                receipt.update(status="ok", result=result, source=origin)
                store.save_remote_job_context(key, context)
                break
            remaining = deadline - monotonic()
            if remaining <= 0:
                return _envelope(command, analysis_ref, context, pending=True, user_agent=user_agent, summary=summary)
            sleep(min(2, remaining))
        if index + 1 < len(stages_to_run) and stages_to_run[index + 1] not in stages and monotonic() >= deadline:
            return _envelope(command, analysis_ref, context, pending=True, needs_write=True, user_agent=user_agent, summary=summary)
    return _envelope(command, analysis_ref, context, summary=summary)
