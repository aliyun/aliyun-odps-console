"""Trigger, recover and poll a native SQL diagnosis."""

import json
import re
from time import monotonic, sleep

from ..backends.pop.diagnosis import read_sql_job_diagnosis
from ..exceptions import BackendConnectionError, ErrorPayload, MaxCError, ValidationError
from ..models import Envelope
from ..runtime.managed_shell import (
    claim_diagnosis_attempt,
    load_native_diagnosis_receipt,
    save_native_diagnosis_receipt,
)

_RECEIPT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_POLL_BUDGET_SECONDS = 25
_POLL_INTERVAL_SECONDS = 4


def normalize_scene_results(rows, target, source, *, max_bytes=128 * 1024):
    if not isinstance(rows, list) or len(rows) > 32 or any(not isinstance(row, dict) for row in rows):
        raise BackendConnectionError("The source did not return a bounded diagnostic rule list.", context=source)
    rules = []
    # Different stages can trigger the same sceneTag. Preserve each source row.
    for row in rows:
        code, severity = row.get("sceneTag"), row.get("type")
        summary, description, params = (row.get(key) for key in ("summary", "description", "params"))
        if (not isinstance(code, str) or not code.strip() or len(code) > 256 or "\0" in code
                or severity not in ("ERROR", "FATAL", "WARNING", "INFO")
                or summary is not None and (not isinstance(summary, str) or len(summary) > 4000)
                or description is not None and (not isinstance(description, str) or len(description) > 8000)
                or params is not None and (not isinstance(params, dict) or len(params) > 32 or
                    not all(isinstance(key, str) and len(key) <= 256 and isinstance(value, str) and len(value) <= 4000
                            for key, value in params.items()))):
            raise BackendConnectionError("A diagnostic rule result was malformed.", context=source)
        message = next((value for value in (summary, description) if value and value.strip()), None)
        if not message:
            raise BackendConnectionError("A diagnostic rule result had no source message.", context=source)
        scene = row.get("scene")
        if scene is not None and not isinstance(scene, str):
            raise BackendConnectionError("The diagnostic scene was malformed.", context=source)
        rules.append({
            "code": code, "severity": severity, "message": message, "evidenceRefs": [],
            **({"scene": scene} if scene is not None else {}),
            **({"summary": summary} if summary is not None else {}),
            **({"description": description} if description is not None else {}),
            **({"parameters": params} if params is not None else {}),
            "sourceEvidence": {"action": "GetSQLJobDiagnosis", "requestId": source.get("requestId"),
                               "sceneTag": code, "target": target},
        })
    if len(json.dumps(rules, ensure_ascii=False).encode("utf-8")) > max_bytes:
        raise BackendConnectionError("The diagnostic rules exceeded the source evidence budget.", context=source)
    return rules


def _native_dispatch_receipt(api, target):
    receipt = load_native_diagnosis_receipt()
    if receipt is not None:
        if (not isinstance(receipt, dict) or receipt.get("target") != target
                or not isinstance(receipt.get("diagnosisId"), str) or not _RECEIPT_ID.fullmatch(receipt["diagnosisId"])):
            raise ValidationError("Use the original project and instance of this turn's native diagnostic request.")
        return receipt
    claim_diagnosis_attempt()
    try:
        result, origin = api.trigger_sql_diagnosis(target["project"], target["instanceId"])
    except MaxCError as exc:
        # The trigger has no idempotency key. The source may have received it.
        exc.recoverable = False
        raise
    diagnosis_id = result.get("jobInsightId") if isinstance(result, dict) else None
    if not isinstance(diagnosis_id, str) or not _RECEIPT_ID.fullmatch(diagnosis_id):
        raise BackendConnectionError("TopConsole returned no verified diagnostic ID.", recoverable=False, context=origin)
    receipt = {"target": target, "diagnosisId": diagnosis_id, "triggerProvenance": origin}
    try:
        save_native_diagnosis_receipt(receipt)
    except (MaxCError, OSError) as exc:
        raise BackendConnectionError("The diagnostic ID could not be saved for safe continuation.", recoverable=False,
                                     context={**origin, **receipt}) from exc
    return receipt


def run_native_job_diagnosis(api, target, *, diagnosis_id=None, on_progress=None, command="job.diagnose"):
    if diagnosis_id is None:
        receipt = _native_dispatch_receipt(api, target)
        diagnosis_id = receipt["diagnosisId"]
    else:
        if not isinstance(diagnosis_id, str) or not _RECEIPT_ID.fullmatch(diagnosis_id):
            raise ValidationError("Supply the exact diagnosisId returned by the native diagnosis.")
        receipt = {"target": target, "diagnosisId": diagnosis_id}
    if on_progress is not None:
        on_progress({"message": "Reading the original TopConsole diagnostic task",
                     "_meta": {"phase": "poll", "run_id": diagnosis_id}})
    deadline = monotonic() + _POLL_BUDGET_SECONDS
    while True:
        try:
            result, source = read_sql_job_diagnosis(api, target, diagnosis_id)
        except MaxCError as exc:
            # Preserve the accepted ID when its read-back is unavailable.
            exc.context = {**(exc.context or {}), **receipt}
            raise
        status = result.get("status")
        scene_results = result.get("sceneResults")
        # Legacy exact-ID reads signal completion with a list, even when status is absent.
        if status is None and isinstance(scene_results, list):
            status = "Success"
        metadata = {"backend": "topconsole", "request_id": source.get("requestId"),
                    "project": target["project"], "job_id": target["instanceId"]}
        data = {**receipt, "provenance": source}
        if status == "Success":
            try:
                rules = normalize_scene_results(scene_results, target, source, max_bytes=80 * 1024)
            except MaxCError as exc:
                # Parsing a response must not lose a diagnostic task already accepted.
                exc.context = {**source, **receipt}
                raise
            data.update(sourceStatus=status, rules=rules, ruleListComplete=True, exhaustiveRuleCoverageProven=False)
            return Envelope(command=command, status="success", data=data, metadata=metadata)
        if status == "Failed":
            data["sourceStatus"] = status
            return Envelope(command=command, status="failure", data=data, metadata=metadata,
                            error=ErrorPayload(code="NATIVE_DIAGNOSIS_FAILED", message="The native diagnosis failed.",
                                               suggestion=None, recoverable=False))
        # The first exact-ID read can contain only the task identity while it initializes.
        if status != "InProgress" and (status is not None or scene_results is not None):
            raise BackendConnectionError("TopConsole returned an unknown diagnostic status.", recoverable=False,
                                         context={**source, **receipt})
        remaining = deadline - monotonic()
        if remaining <= 0:
            data["sourceStatus"] = status
            return Envelope(command=command, status="pending", data=data, metadata=metadata)
        sleep(min(_POLL_INTERVAL_SECONDS, remaining))
