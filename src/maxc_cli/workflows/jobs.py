"""Jobs operations."""

import re
from time import monotonic
from typing import Any, Callable

from ..backends.fe.errors import translate_odps_error
from ..backends.fe.job_details import build_task_summary, classify_failure_reason
from ..contracts.mcp_inputs import JOB, SNAPSHOT, validate
from ..contracts.pagination import decode_cursor, encode_cursor
from ..contracts.values import now_utc_iso
from ..exceptions import (
    BackendConnectionError,
    ErrorPayload,
    FeatureUnavailableError,
    JobTimeoutError,
    MaxCError,
    PermissionDeniedError,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    JobInfo,
    QueryResult,
    action,
    build_safety_block,
)
from ..runtime.managed_shell import claim_diagnosis_attempt
from ..sql.statements import enforce_read_only_sql
from .job_context import _ResolvedExternalJobId


def submit_job(
    self,
    *,
    sql: 'str',
    project: 'str | None' = None,
    max_rows: 'int' = 100,
    cost_check: 'float | None' = None,
    idempotency_key: 'str | None' = None,
    force: 'bool' = False,
    dry_run: 'bool' = False,
    mcqa: 'bool | None' = None,
    maxqa: 'bool' = False,
    no_mcqa: 'bool' = False,
    mcqa_version: 'str | None' = None,
    quota: 'str | None' = None,
    mcqa_fallback: 'bool | None' = None,
) -> 'Envelope':
    enforce_read_only_sql(sql, force=force)
    if not self.remote_jobs:
        return self.query(
            command="job.submit",
            sql=sql,
            project=project,
            max_rows=max_rows,
            wait=0,
            cost_check=cost_check,
            idempotency_key=idempotency_key,
            force=force,
            dry_run=dry_run,
            mcqa=mcqa,
            maxqa=maxqa,
            no_mcqa=no_mcqa,
            mcqa_version=mcqa_version,
            quota=quota,
            mcqa_fallback=mcqa_fallback,
        )

    execution_settings = self._resolve_mcqa_settings(
        command="job.submit",
        mcqa=mcqa,
        maxqa=maxqa,
        no_mcqa=no_mcqa,
        mcqa_version=mcqa_version,
        quota=quota,
        mcqa_fallback=mcqa_fallback,
    )
    target_project = project or self.config.default_project
    if dry_run:
        return self.query(
            command="job.submit",
            sql=sql,
            project=project,
            max_rows=max_rows,
            wait=0,
            cost_check=cost_check,
            idempotency_key=idempotency_key,
            force=force,
            dry_run=dry_run,
            mcqa=mcqa,
            maxqa=maxqa,
            no_mcqa=no_mcqa,
            mcqa_version=mcqa_version,
            quota=quota,
            mcqa_fallback=mcqa_fallback,
        )

    if cost_check is not None:
        self._enforce_cost_check(sql=sql, project=target_project, cost_check=cost_check, force=force)

    job = self._submit_remote_job(
        sql=sql,
        project=target_project,
        cost_check=None,
        idempotency_key=idempotency_key,
        force=force,
        execution_settings=execution_settings,
    )
    envelope = Envelope(
        command="job.submit",
        status="pending",
        data={
            "job_id": job.job_id,
            "safety": build_safety_block(
                force=force,
                sql=sql,
                effective_hints=job.effective_hints,
            ),
        },
        metadata={
            "job_id": job.job_id,
            "project": job.project,
            "submitted_at": job.submitted_at,
            "logview": job.logview,
            "sql_executed": sql,
            "execution_requested": execution_settings.requested_mode,
            "execution_mode": execution_settings.requested_mode,
            "mcqa_fallback_enabled": execution_settings.fallback,
            "mcqa_fallback_used": False,
            "mcqa_quota_name": execution_settings.quota_name,
        },
        agent_hints=AgentHints(
            actions=[
                action("job.wait", data={"job_id": job.job_id}, metadata={"job_id": job.job_id, "project": job.project, "sql_executed": sql}),
                action("job.status", data={"job_id": job.job_id}, metadata={"job_id": job.job_id, "project": job.project}),
            ],
            warnings=job.warnings or [],
        ),
    )
    if idempotency_key:
        envelope.metadata["idempotency_key"] = idempotency_key
    self.log("job.submit", envelope.status, envelope.metadata)
    return envelope


def job_status(self, job_id: 'str', *, project: 'str | None' = None) -> 'Envelope':
    if self.remote_jobs:
        resolved = self._resolve_remote_job_id(job_id, project=project)
        info = self.backend.get_job(
            resolved.instance_id,
            project=resolved.project,
            session_context=resolved.session_context,
        )
        envelope = self._job_info_envelope(
            "job.status",
            info,
            external_job_id=resolved.external_job_id,
        )
        self.log("job.status", envelope.status, envelope.metadata)
        return envelope

    jobs = self._ensure_job_store()
    job = jobs.get_job(job_id)
    if project and project != job["project"]:
        raise ValidationError(
            f"Job `{job_id}` belongs to project `{job['project']}`, not `{project}`."
        )
    info = self._local_job_info(job)
    envelope = self._job_info_envelope("job.status", info)
    self.log("job.status", envelope.status, envelope.metadata)
    return envelope


def job_wait(
    self,
    job_id: 'str',
    *,
    timeout: 'int | None' = None,
    project: 'str | None' = None,
) -> 'tuple[Envelope, list[dict[str, Any]]]':
    effective_timeout = timeout if timeout is not None else 300
    if self.remote_jobs:
        resolved = self._resolve_remote_job_id(job_id, project=project)
        from ..backends.fe.request import _request_options

        deadline = monotonic() + effective_timeout
        before = JobInfo(job_id=resolved.instance_id, project=resolved.project, status="pending", progress=0)
        try:
            if effective_timeout <= 0:
                raise JobTimeoutError(f"Job {resolved.external_job_id} wait budget expired")
            with _request_options(timeout=effective_timeout):
                before = self.backend.get_job(
                    resolved.instance_id,
                    project=resolved.project,
                    session_context=resolved.session_context,
                )
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise JobTimeoutError(f"Job {resolved.external_job_id} wait budget expired")
            after = self.backend.wait_job(
                resolved.instance_id,
                project=resolved.project,
                timeout=remaining,
                session_context=resolved.session_context,
            )
        except JobTimeoutError:
            envelope = Envelope(
                command="job.wait",
                status="pending",
                data={"job_id": resolved.external_job_id},
                metadata={
                    "job_id": resolved.external_job_id,
                    "project": resolved.project,
                    "submitted_at": before.submitted_at,
                    "logview": before.logview,
                    "wait_seconds": effective_timeout,
                },
                agent_hints=AgentHints(
                    actions=[
                        action("job.wait", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project}),
                        action("job.status", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project}),
                    ],
                    insights=[f"Job still running after {effective_timeout}s."],
                ),
            )
            self.log("job.wait", envelope.status, envelope.metadata)
            return envelope, []
        except MaxCError as exc:
            error_payload = exc.to_payload()
            error_payload.instance_id = resolved.external_job_id
            envelope = Envelope(
                command="job.wait",
                status="failure",
                data=None,
                error=error_payload,
                metadata={
                    "job_id": resolved.external_job_id,
                    "project": resolved.project,
                },
                agent_hints=AgentHints(
                    actions=[
                        action("job.status", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project}),
                    ],
                    warnings=[f"Could not read status while waiting for job {resolved.external_job_id}."],
                ),
            )
            self.log("job.wait", envelope.status, envelope.metadata)
            return envelope, []
        if after.status != "success":
            envelope = self._job_info_envelope(
                "job.wait",
                after,
                external_job_id=resolved.external_job_id,
            )
            normalized_after = str(after.status or "").lower()
            if normalized_after == "cancelled":
                terminal_type = "cancelled"
            elif normalized_after in {"failure", "failed"}:
                terminal_type = "failed"
            else:
                terminal_type = "unknown"
            terminal_payload = envelope.to_dict()
            events = [
                {"type": "started", "ts": before.submitted_at or now_utc_iso(), "job_id": resolved.external_job_id},
                {
                    "type": terminal_type,
                    "ts": after.completed_at or now_utc_iso(),
                    "status": envelope.status,
                    "job_id": resolved.external_job_id,
                    "data": terminal_payload.get("data"),
                    "metadata": terminal_payload.get("metadata"),
                    "error": terminal_payload.get("error"),
                    "agent_hints": terminal_payload.get("agent_hints"),
                },
            ]
            self.log("job.wait", envelope.status, envelope.metadata)
            return envelope, events
        try:
            result = self.backend.fetch_job_result(
                resolved.instance_id,
                project=resolved.project,
                max_rows=100,
                session_context=resolved.session_context,
            )
        except Exception as exc:
            error = exc if isinstance(exc, MaxCError) else translate_odps_error(exc)
            envelope = self._job_result_fetch_failure(
                "job.wait", resolved, after, error.to_payload(), max_rows=100,
            )
            self.log("job.wait", envelope.status, envelope.metadata)
            return envelope, []
        envelope = self._build_query_envelope(
            command="job.wait",
            result=result,
            dry_run=False,
            external_job_id=resolved.external_job_id,
        )
        envelope.metadata.update(
            {
                "job_id": resolved.external_job_id,
                "submitted_at": after.submitted_at or envelope.metadata.get("submitted_at") or before.submitted_at,
                "completed_at": after.completed_at or envelope.metadata.get("completed_at"),
                "logview": after.logview or envelope.metadata.get("logview") or before.logview,
                "stage": after.stage,
                "retryable": after.retryable,
                "failure_reason": after.failure_reason,
                "task_summary": after.task_summary,
            }
        )
        events = self._remote_job_events(
            before,
            after,
            result,
            external_job_id=resolved.external_job_id,
        )
        self.log("job.wait", envelope.status, envelope.metadata)
        return envelope, events

    jobs = self._ensure_job_store()
    job = jobs.get_job(job_id)
    if project and project != job["project"]:
        raise ValidationError(
            f"Job `{job_id}` belongs to project `{job['project']}`, not `{project}`."
        )
    events = self._job_events(job)
    final_job = jobs.update_job(
        job_id,
        status="success",
        progress=100,
        started_at=job.get("started_at") or now_utc_iso(),
        completed_at=now_utc_iso(),
    )
    stored = final_job["result"]
    info = self._local_job_info(final_job)
    envelope = Envelope(
        command="job.wait",
        status="success",
        data=stored["data"],
        metadata={
            **stored["metadata"],
            "job_id": job_id,
            "submitted_at": final_job["submitted_at"],
            "completed_at": final_job["completed_at"],
            "stage": info.stage,
            "retryable": info.retryable,
            "failure_reason": info.failure_reason,
            "logview": info.logview,
            "task_summary": info.task_summary,
        },
        agent_hints=AgentHints(
            actions=[
                action("job.result", data={"job_id": job_id}, metadata={"job_id": job_id, "project": info.project}),
                action("meta.describe", data=stored["data"], metadata=stored["metadata"]),
            ],
            warnings=stored.get("agent_hints", {}).get("warnings", []),
        ),
    )
    self.log("job.wait", envelope.status, envelope.metadata)
    return envelope, events


def job_result(
    self,
    job_id: 'str',
    *,
    max_rows: 'int' = 100,
    cursor: 'str | None' = None,
    project: 'str | None' = None,
) -> 'Envelope':
    if self.remote_jobs:
        resolved = self._resolve_remote_job_id(job_id, project=project)
        offset, cursor_session_id = self._bound_job_result_cursor(
            cursor,
            job_id=resolved.external_job_id,
            project=resolved.project,
        )
        info = self.backend.get_job(
            resolved.instance_id,
            project=resolved.project,
            session_context=resolved.session_context,
        )
        if info.status != "success":
            envelope = self._job_info_envelope(
                "job.result",
                info,
                external_job_id=resolved.external_job_id,
            )
            self.log("job.result", envelope.status, envelope.metadata)
            return envelope
        try:
            result = self.backend.fetch_job_result(
                resolved.instance_id,
                project=resolved.project,
                max_rows=max_rows,
                offset=offset,
                session_context=resolved.session_context,
            )
        except Exception as exc:
            error = exc if isinstance(exc, MaxCError) else translate_odps_error(exc)
            envelope = self._job_result_fetch_failure(
                "job.result", resolved, info, error.to_payload(),
                max_rows=max_rows, cursor=cursor,
            )
            self.log("job.result", envelope.status, envelope.metadata)
            return envelope
        envelope = self._build_query_envelope(
            command="job.result",
            result=result,
            dry_run=False,
            session_id=cursor_session_id,
            external_job_id=resolved.external_job_id,
        )
        envelope.metadata.update(
            {
                "job_id": resolved.external_job_id,
                "submitted_at": info.submitted_at,
                "completed_at": info.completed_at,
                "logview": info.logview,
            }
        )
        self.log("job.result", envelope.status, envelope.metadata)
        return envelope

    jobs = self._ensure_job_store()
    job = jobs.get_job(job_id)
    if project and project != job["project"]:
        raise ValidationError(
            f"Job `{job_id}` belongs to project `{job['project']}`, not `{project}`."
        )
    if job["status"] != "success":
        info = self._local_job_info(job)
        envelope = self._job_info_envelope("job.result", info)
        self.log("job.result", envelope.status, envelope.metadata)
        return envelope

    stored = job["result"]
    info = self._local_job_info(job)
    stored_result = stored["data"]
    all_rows = stored_result.get("rows", [])
    schema = stored_result.get("schema", [])
    total_rows = stored_result.get("total_rows", len(all_rows))

    offset, cursor_session_id = self._bound_job_result_cursor(
        cursor,
        job_id=job_id,
        project=job["project"],
    )
    page_rows = all_rows[offset:offset + max_rows]
    returned_rows = len(page_rows)
    has_more = (offset + returned_rows) < total_rows
    # Sensitive field masking
    local_warnings = list(stored.get("agent_hints", {}).get("warnings", []))
    next_cursor = None
    if has_more and returned_rows > 0:
        if cursor_session_id is None:
            try:
                cursor_session_id = self.cache.create_session(
                    job_id=job_id,
                    project=job["project"],
                    sql=job.get("sql"),
                )
            except Exception:
                local_warnings.append(
                    "The result succeeded, but a job-bound pagination cursor could not be saved. "
                    "Retry `job result` with a larger --max-rows value instead of reusing an old cursor."
                )
        if cursor_session_id is not None:
            next_cursor = encode_cursor(
                offset + returned_rows,
                session_id=cursor_session_id,
            )
    page_rows, masked_columns = self._mask_sensitive_rows(page_rows, schema)
    if masked_columns:
        local_warnings.append(f"Sensitive columns masked: {', '.join(masked_columns)}")

    envelope = Envelope(
        command="job.result",
        status="success",
        data={
            "rows": page_rows,
            "schema": schema,
            "total_rows": total_rows,
            "returned_rows": returned_rows,
            "has_more": has_more,
            "next_cursor": next_cursor,
            **({"raw_result": stored_result["raw_result"]} if "raw_result" in stored_result else {}),
        },
        metadata={
            **stored["metadata"],
            "job_id": job_id,
            "submitted_at": job["submitted_at"],
            "completed_at": job.get("completed_at", job["updated_at"]),
            "stage": info.stage,
            "retryable": info.retryable,
            "failure_reason": info.failure_reason,
            "logview": info.logview,
            "task_summary": info.task_summary,
        },
        agent_hints=AgentHints(
            actions=[
                action("meta.describe", data={"table_name": None}, metadata=stored["metadata"]),
            ],
            warnings=local_warnings,
        ),
    )
    self.log("job.result", envelope.status, envelope.metadata)
    return envelope


def _job_result_fetch_failure(
    self,
    command: 'str',
    resolved: '_ResolvedExternalJobId',
    info: 'JobInfo | None',
    error: 'ErrorPayload',
    *,
    max_rows: 'int',
    cursor: 'str | None' = None,
    metadata: 'dict[str, Any] | None' = None,
    warnings: 'list[str] | None' = None,
) -> 'Envelope':
    """Keep the existing job and page observable when reading fails."""
    scope = {
        "job_id": resolved.external_job_id,
        "project": resolved.project,
        "logview": info.logview if info else error.logview,
        **({
            "job_status": info.status,
            "submitted_at": info.submitted_at,
            "completed_at": info.completed_at,
        } if info else {}),
        **(metadata or {}),
    }
    retry = action("job.result", data={"max_rows": max_rows, "cursor": cursor}, metadata=scope)
    error.instance_id = resolved.external_job_id
    error.logview = scope["logview"]
    error.recovery_steps = [
        "Retry reading the existing job result: " + retry.command,
        "Do not resubmit the SQL to recover a result-reader failure.",
    ]
    return Envelope(
        command=command,
        status="failure",
        error=error,
        metadata=scope,
        agent_hints=AgentHints(
            actions=[retry, action("job.diagnose", metadata=scope)],
            warnings=warnings or [],
        ),
    )


def _bound_job_result_cursor(
    self,
    cursor: 'str | None',
    *,
    job_id: 'str',
    project: 'str',
) -> 'tuple[int, int | None]':
    offset, session_id = decode_cursor(cursor)
    if cursor is None:
        return offset, session_id
    if session_id is None:
        raise ValidationError(
            "The job-result cursor is not bound to a job.",
            suggestion="Use the next_cursor returned by the latest `job result` response.",
        )
    try:
        session = self._read_only_cache().get_session(session_id)
    except Exception as exc:
        raise ValidationError(
            "The job-result pagination context could not be read locally.",
            suggestion="Start from `job result <job_id>` without --cursor.",
        ) from exc
    if not session:
        raise ValidationError(
            "The job-result pagination context no longer exists.",
            suggestion="Start from `job result <job_id>` without --cursor.",
        )
    if str(session.get("job_id") or "") != job_id:
        raise ValidationError(
            "The pagination cursor belongs to a different job.",
            suggestion=f"Use a cursor returned for job `{job_id}`, or omit --cursor.",
        )
    if str(session.get("project") or "") != project:
        raise ValidationError(
            "The pagination cursor belongs to a different project.",
            suggestion=f"Use a cursor returned for project `{project}`, or omit --cursor.",
        )
    return offset, session_id


def cancel_job(self, job_id: 'str', *, project: 'str | None' = None) -> 'Envelope':
    if self.remote_jobs:
        resolved = self._resolve_remote_job_id(job_id, project=project)
        if resolved.subquery_id is not None:
            raise ValidationError(
                "Composite MCQA cancellation is not yet supported; refusing to cancel the outer session instance."
            )
        info = self.backend.cancel_job(resolved.instance_id, project=resolved.project)
        cancel_requested = info.stage == "cancel_requested"
        already_terminal = (
            not cancel_requested
            and info.status in {"success", "failure", "cancelled", "completed", "failed"}
        )
        cancelled = info.status == "cancelled" or (
            bool(info.failure_reason)
            and "cancel" in info.failure_reason.lower()
            and not cancel_requested
        )
        if cancelled:
            outcome = "cancelled"
        elif cancel_requested:
            outcome = "cancel_requested"
        elif already_terminal:
            outcome = "already_terminal"
        else:
            outcome = "state_observed"
        observed_job_status = "running" if cancel_requested else info.status
        envelope = Envelope(
            command="job.cancel",
            status="success",
            data={
                "job_id": resolved.external_job_id,
                "cancelled": cancelled,
                "cancel_requested": cancel_requested,
                "already_terminal": already_terminal,
                "outcome": outcome,
                "job_status": observed_job_status,
            },
            metadata={
                "job_id": resolved.external_job_id,
                "project": info.project,
                "updated_at": info.updated_at,
                "logview": info.logview,
            },
            agent_hints=AgentHints(
                actions=[
                    action("job.status", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": info.project}),
                ],
                warnings=info.warnings,
            ),
        )
        self.log("job.cancel", envelope.status, envelope.metadata)
        return envelope

    jobs = self._ensure_job_store()
    job = jobs.get_job(job_id)
    if project and project != job["project"]:
        raise ValidationError(
            f"Job `{job_id}` belongs to project `{job['project']}`, not `{project}`."
        )
    if job["status"] == "success":
        raise ValidationError("The job is already complete and cannot be cancelled.")
    if job.get("cancelled"):
        envelope = Envelope(
            command="job.cancel",
            status="success",
            data={
                "job_id": job_id,
                "cancelled": True,
                "cancel_requested": False,
                "already_terminal": True,
                "outcome": "already_cancelled",
                "job_status": job["status"],
            },
            metadata={"project": job["project"], "updated_at": job["updated_at"]},
            agent_hints=AgentHints(
                actions=[
                    action(
                        "job.status",
                        data={"job_id": job_id},
                        metadata={"project": job["project"]},
                    ),
                ],
                warnings=["The job was already cancelled; no new cancellation was sent."],
            ),
        )
        self.log("job.cancel", envelope.status, envelope.metadata)
        return envelope
    updated = jobs.update_job(job_id, status="cancelled", progress=0, cancelled=True)
    envelope = Envelope(
        command="job.cancel",
        status="success",
        data={
            "job_id": job_id,
            "cancelled": True,
            "cancel_requested": False,
            "already_terminal": False,
            "outcome": "cancelled",
            "job_status": updated["status"],
        },
        metadata={"project": updated["project"], "updated_at": updated["updated_at"]},
        agent_hints=AgentHints(
            actions=[
                action("job.status", data={"job_id": job_id}, metadata={"project": updated["project"]}),
            ],
        ),
    )
    self.log("job.cancel", envelope.status, envelope.metadata)
    return envelope


def job_inspect(
    self, job_id: 'str', *, section: 'str', project: 'str | None' = None,
    task_name: 'str | None' = None, log_id: 'str | None' = None,
    log_type: 'str' = "stdout", size: 'int' = 1048576,
    summary: 'bool' = False,
    first_worker: 'bool' = False,
) -> 'Envelope':
    if not self.remote_jobs:
        raise FeatureUnavailableError("Task diagnostics require a MaxCompute backend.")
    resolved = self._resolve_remote_job_id(job_id, project=project)
    payload = self.backend.inspect_job(
        resolved.instance_id, section=section, project=resolved.project,
        session_context=resolved.session_context, task_name=task_name,
        log_id=log_id, log_type=log_type, size=size,
        **({"summary": True} if summary else {}),
        **({"first_worker": True} if first_worker else {}),
    )
    envelope = Envelope(
        command=f"job.{section}", status="success",
        data={"job_id": resolved.external_job_id, **payload},
        metadata={"project": resolved.project, "job_id": resolved.external_job_id},
        agent_hints=AgentHints(warnings=[
            "The service may return only part of the log; requested_size does not prove completeness."
        ] if section == "worker-log" else []),
    )
    self.log(envelope.command, envelope.status, envelope.metadata)
    return envelope


def job_diagnose(self, job_id: 'str', *, project: 'str | None' = None) -> 'Envelope':
    if self.remote_jobs:
        claim_diagnosis_attempt()
        resolved = self._resolve_remote_job_id(job_id, project=project)
        payload = self.backend.diagnose_job(
            resolved.instance_id,
            project=resolved.project,
            session_context=resolved.session_context,
        )
        payload = dict(payload)
        payload["job_id"] = resolved.external_job_id
        envelope = Envelope(
            command="job.diagnose",
            status="success",
            data=payload,
            metadata={"project": resolved.project, "job_id": resolved.external_job_id},
            agent_hints=AgentHints(
                actions=[
                    action("job.status", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project}),
                    action("job.result", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project}),
                ],
            ),
        )
        self.log("job.diagnose", envelope.status, envelope.metadata)
        return envelope

    jobs = self._ensure_job_store()
    job = jobs.get_job(job_id)
    if project and project != job["project"]:
        raise ValidationError(
            f"Job `{job_id}` belongs to project `{job['project']}`, not `{project}`."
        )
    info = self._local_job_info(job)
    diagnosis = classify_failure_reason(info.failure_reason)
    envelope = Envelope(
        command="job.diagnose",
        status="success",
        data={
            "job_id": info.job_id,
            "status": info.status,
            "stage": info.stage,
            "retryable": info.retryable,
            "failure_reason": info.failure_reason,
            "diagnosis_category": diagnosis["category"],
            "diagnosis_summary": diagnosis["summary"],
            "logview": info.logview,
            "task_summary": info.task_summary,
            "task_statuses": [],
            "task_results": {},
        },
        metadata={"project": info.project},
        agent_hints=AgentHints(
            actions=[
                action("job.status", data={"job_id": info.job_id}, metadata={"project": info.project}),
                action("job.result", data={"job_id": info.job_id}, metadata={"project": info.project}),
            ],
        ),
    )
    self.log("job.diagnose", envelope.status, envelope.metadata)
    return envelope


def job_diagnose_stream(
    self,
    job_id: 'str',
    *,
    project: 'str | None' = None,
    on_progress: 'Callable[[dict[str, Any]], None]',
    options=None, input_schema=None,
) -> 'Envelope':
    """Run Gateway diagnosis for the resolved instance and forward its progress."""
    resolved = self._resolve_remote_job_id(job_id, project=project)
    if not resolved.project:
        raise ValidationError("Specify the project that owns the job with --project.")
    arguments = {"instance_id": resolved.instance_id, "project": resolved.project}
    if self.config.default_region:
        arguments["region"] = self.config.default_region
    session = resolved.session_context or {}
    subquery_id = resolved.subquery_id
    if subquery_id is None:
        subquery_id = session.get("session_subquery_id")
    if subquery_id is not None:
        arguments["subquery_id"] = str(subquery_id)
        task_name = session.get("session_task_name")
        if task_name:
            arguments["task_name"] = task_name
    schema = input_schema or SNAPSHOT[JOB]
    for key in ("instance_id", "project", "task_name", "subquery_id"):
        if key in arguments and key in (options or {}) and arguments[key] != options[key]:
            raise ValidationError(f"Conflicting {key} for the resolved job.")
    arguments.update(options or {})
    if "region" not in schema["properties"]:
        arguments.pop("region", None)
    validate(schema, arguments, allow_write=True)
    return self._gateway_job_diagnosis(arguments, resolved.external_job_id, on_progress=on_progress)


def job_rules(self, request, *, diagnosis_id=None, on_progress=None, command="job.rules"):
    """Run or resume one TopConsole rule check without Gateway routing."""
    from ..workflows.job_diagnosis import run_native_job_diagnosis
    from ..workflows.operation_sources import OperationSources
    from ..workflows.operations import fields, path_id, short_name

    fields(request, ("project", "instance_id", "region", "source"))
    project = short_name(request.get("project"))
    instance = path_id(request.get("instance_id"))
    if self.backend is None:
        raise FeatureUnavailableError("Configure MaxCompute before requesting a native diagnosis.")
    api = OperationSources(self.backend)
    if request.get("region", api.region) != api.region:
        raise ValidationError("The native diagnosis region must match the configured OpenAPI region.")
    target = {"project": project, "instanceId": instance, "region": api.region}
    try:
        envelope = run_native_job_diagnosis(api, target, diagnosis_id=diagnosis_id, on_progress=on_progress,
                                            command=command)
    except MaxCError as exc:
        context = exc.context or {}
        request_id = context.get("requestId")
        accepted_id = context.get("diagnosisId")
        if not accepted_id and (exc.recoverable or not isinstance(request_id, str) or not request_id):
            raise
        envelope = Envelope(
            command=command, status="failure", error=exc.to_payload(),
            data=({key: context[key] for key in ("diagnosisId", "target", "triggerProvenance")
                   if key in context} if accepted_id else {}),
            metadata={"backend": "topconsole", "project": project, "job_id": instance, "request_id": request_id},
        )
    self.log(envelope.command, envelope.status, envelope.metadata,
             error={"code": envelope.error.code} if envelope.error else None)
    return envelope


def job_diagnose_request(self, request, *, diagnosis_id=None, on_progress=None, input_schema=None):
    """Preserve the caller's question and exact job references for Gateway diagnosis."""
    from ..workflows.operations import fields, short_name, source_id

    if isinstance(request, dict) and request.get("source") == "native_rules":
        return job_rules(self, request, diagnosis_id=diagnosis_id, on_progress=on_progress, command="job.diagnose")

    reference_keys = ("instance_id", "logview_url", "project", "schema", "region", "task_name", "subquery_id")
    schema = input_schema or SNAPSHOT[JOB]
    fields(request, tuple(schema["properties"]))
    arguments = dict(request)
    if self.config.default_region and "region" in schema["properties"]:
        arguments.setdefault("region", self.config.default_region)
    validate(schema, arguments, allow_write=True)

    def check_reference(value):
        fields(value, reference_keys)
        if ("instance_id" in value) == ("logview_url" in value):
            raise ValidationError("Use exactly one instance ID or Logview URL per reference.")
        if "project" in value or "instance_id" in value:
            short_name(value.get("project"))
        for key in ("instance_id", "task_name", "subquery_id"):
            if key in value:
                source_id(value[key])
        if "schema" in value:
            short_name(value["schema"])
        if "logview_url" in value:
            url = value["logview_url"]
            if not isinstance(url, str) or not url.startswith("https://") or len(url) > 8192:
                raise ValidationError("Use the original HTTPS Logview URL.")
        if "region" in value and (not isinstance(value["region"], str)
                or not re.fullmatch(r"[a-z][a-z0-9-]{1,62}", value["region"])):
            raise ValidationError("Use an exact MaxCompute region.")

    check_reference({key: request[key] for key in reference_keys if key in request})
    if "reference_job" in request:
        check_reference(request["reference_job"])
    related = request.get("related_jobs", [])
    if not isinstance(related, list) or len(related) > 3:
        raise ValidationError("Supply at most three exact related job references.")
    for job in related:
        check_reference(job)
    if "question" in request and not str(request["question"]).strip():
        raise ValidationError("Supply a nonempty diagnosis question.")
    return self._gateway_job_diagnosis(arguments, request.get("instance_id"), on_progress=on_progress)


def _gateway_job_diagnosis(self, arguments, job_id, *, on_progress):
    from ..backends.maxagent_mcp import McpError, McpRequestError

    managed_attempt = claim_diagnosis_attempt()
    client = self._mcp_client(require_enabled=False)
    try:
        response = client.call_tool(
            "maxcompute_diagnose_job", arguments, on_progress=on_progress,
            retry_unauthorized=not managed_attempt,
        )
    except McpRequestError as exc:
        if exc.status in {401, 403}:
            raise PermissionDeniedError(
                f"The MCP Gateway rejected the current identity (HTTP {exc.status}).",
            ) from exc
        message = f"The MCP Gateway returned HTTP {exc.status}." if exc.status else str(exc)
        raise BackendConnectionError(message, recoverable=False) from exc
    except McpError as exc:
        raise BackendConnectionError(str(exc), recoverable=not managed_attempt) from exc

    gateway = response.get("structuredContent")
    if not isinstance(gateway, dict) or not isinstance(gateway.get("ok"), bool):
        if response.get("isError"):
            raise MaxCError("The MCP Gateway rejected the diagnosis tool call.", recoverable=False)
        raise BackendConnectionError(
            "The MCP Gateway returned an invalid diagnosis response.", recoverable=False,
        )

    metadata = {"backend": "mcp"}
    if "project" in arguments:
        metadata["project"] = arguments["project"]
    if job_id:
        metadata["job_id"] = job_id
    if gateway.get("request_id"):
        metadata["request_id"] = gateway["request_id"]
    data: dict[str, Any] = {"job_id": job_id} if job_id else {}
    error_payload = None
    if response.get("isError") or not gateway["ok"]:
        error = gateway.get("error")
        error = error if isinstance(error, dict) else {}
        error_payload = ErrorPayload(
            code=str(error.get("code") or "EXECUTION_FAILED"),
            message=str(error.get("message") or "The MCP Gateway diagnosis failed."),
            suggestion=None,
            recoverable=not managed_attempt and error.get("retryable") is True,
            context=error.get("details") if isinstance(error.get("details"), dict) else None,
        )
    else:
        diagnosis = gateway.get("data")
        if not isinstance(diagnosis, dict):
            raise BackendConnectionError(
                "The MCP Gateway returned no diagnosis data.", recoverable=False,
            )
        data = {**diagnosis, **data}
        if gateway.get("citations"):
            data["citations"] = gateway["citations"]
    warnings = gateway.get("warnings")
    envelope = Envelope(
        command="job.diagnose",
        status="failure" if error_payload else "success",
        data=data,
        metadata=dict(metadata),
        error=error_payload,
        agent_hints=AgentHints(warnings=(
            [item for item in warnings if isinstance(item, str)] if isinstance(warnings, list) else []
        )),
    )
    if isinstance(gateway.get("metadata"), dict):
        envelope.metadata["gateway"] = gateway["metadata"]
    self.log(
        envelope.command, envelope.status, metadata,
        error={"code": error_payload.code} if error_payload else None,
    )
    return envelope


def list_jobs(
    self,
    *,
    limit: 'int' = 20,
    project: 'str | None' = None,
) -> 'Envelope':
    if self.remote_jobs:
        target_project = project or self.config.default_project
        jobs, has_more = self.backend.list_jobs(
            project=target_project, limit=limit
        )
        rows = [
            {
                "job_id": item.job_id,
                "status": item.status,
                "progress": item.progress,
                "project": item.project,
                "submitted_at": item.submitted_at,
            }
            for item in jobs
        ]
        envelope = Envelope(
            command="job.list",
            status="success",
            data={"jobs": rows, "total": len(rows), "has_more": has_more},
            metadata={"backend": "odps", "project": target_project},
            agent_hints=AgentHints(
                actions=[
                    action("job.status", data={}, metadata={"project": target_project}),
                    action("job.wait", data={}, metadata={"project": target_project}),
                ],
            ),
        )
        self.log("job.list", envelope.status, envelope.metadata)
        return envelope

    jobs = self._ensure_job_store()
    all_stored_jobs = jobs.list_jobs()
    stored_jobs = all_stored_jobs[:limit]
    has_more = len(all_stored_jobs) > limit
    rows = [
        {
            "job_id": item["job_id"],
            "status": item["status"],
            "progress": item["progress"],
            "project": item["project"],
            "submitted_at": item["submitted_at"],
        }
        for item in stored_jobs
    ]
    envelope = Envelope(
        command="job.list",
        status="success",
        data={"jobs": rows, "total": len(rows), "has_more": has_more},
        metadata={"state_file": str(jobs.path)},
        agent_hints=AgentHints(
            actions=[
                action("job.status", data={}, metadata={"state_file": str(jobs.path)}),
                action("job.wait", data={}, metadata={"state_file": str(jobs.path)}),
            ],
        ),
    )
    self.log("job.list", envelope.status, envelope.metadata)
    return envelope


def job_logview_attachment(self, project: str, instance: str):
    if not self.remote_jobs:
        raise FeatureUnavailableError("LogView attachments require a MaxCompute backend.")
    return self.backend.save_logview(project, instance)


def job_logview_detail_attachment(self, project: str, instance: str, kind: str):
    if not self.remote_jobs:
        raise FeatureUnavailableError("LogView attachments require a MaxCompute backend.")
    return self.backend.save_logview_detail(project, instance, kind)


def _job_info_envelope(
    self,
    command: 'str',
    info: 'JobInfo',
    *,
    external_job_id: 'str | None' = None,
) -> 'Envelope':
    display_job_id = external_job_id or info.job_id
    ji_data = {
            "job_id": display_job_id,
            "status": info.status,
            "progress": info.progress,
            "stage": info.stage,
            "retryable": info.retryable,
            "failure_reason": info.failure_reason,
            "logview": info.logview,
            "task_summary": info.task_summary,
            "sql": info.sql,
        }
    ji_metadata = {
            "job_id": display_job_id,
            "project": info.project,
            "submitted_at": info.submitted_at,
            "updated_at": info.updated_at,
            "completed_at": info.completed_at,
            "logview": info.logview,
            "error_message": info.error_message,
        }
    normalized_status = str(info.status or "").lower()
    warnings = list(info.warnings or [])
    if normalized_status in {"pending", "queued", "running", "suspended", "cancel_requested"}:
        ji_actions = [
            action("job.wait", data=ji_data, metadata=ji_metadata),
            action("job.status", data=ji_data, metadata=ji_metadata),
        ]
    elif normalized_status in {"failure", "failed"}:
        ji_actions = [
            action("job.diagnose", data=ji_data, metadata=ji_metadata),
            action("job.status", data=ji_data, metadata=ji_metadata),
        ]
    elif normalized_status in {"success", "completed"}:
        ji_actions = [
            action("job.result", data=ji_data, metadata=ji_metadata),
        ]
    elif normalized_status == "cancelled":
        ji_actions = [action("job.status", data=ji_data, metadata=ji_metadata)]
    else:
        ji_actions = [
            action("job.status", data=ji_data, metadata=ji_metadata),
            action("job.wait", data=ji_data, metadata=ji_metadata),
        ]
        warnings.append(
            f"Backend returned an unknown job status `{info.status}`; the CLI "
            "did not treat it as successful."
        )
    envelope_status = {
        "pending": "pending",
        "queued": "pending",
        "running": "pending",
        "suspended": "pending",
        "cancel_requested": "pending",
        "success": "success",
        "completed": "success",
        "cancelled": "success",
        "failure": "failure",
        "failed": "failure",
    }.get(normalized_status, "pending")
    error_payload = None
    if envelope_status == "failure":
        error_payload = self._query_job_failure_payload(
            info.failure_reason or info.error_message or "Job failed"
        )
        error_payload.instance_id = display_job_id
        error_payload.logview = info.logview
        error_payload.context = {
            "job_id": display_job_id,
            "project": info.project,
            "job_status": info.status,
        }
        if info.retryable is not None:
            error_payload.recoverable = bool(info.retryable)
    return Envelope(
        command=command,
        status=envelope_status,
        data=ji_data,
        metadata=ji_metadata,
        error=error_payload,
        agent_hints=AgentHints(
            actions=ji_actions,
            warnings=warnings,
        ),
    )


def _local_job_info(self, job: 'dict[str, Any]') -> 'JobInfo':
    status = job["status"]
    stage = (
        "queue"
        if status == "pending"
        else "completed"
        if status == "success"
        else "cancelled"
        if status == "cancelled"
        else "failed"
    )
    failure_reason = "The job was cancelled." if job.get("cancelled") else None
    diagnosis = classify_failure_reason(failure_reason)
    task_summary = build_task_summary(job.get("sql"))
    return JobInfo(
        job_id=job["job_id"],
        status=status,
        project=job["project"],
        progress=job["progress"],
        stage=stage,
        retryable=diagnosis["retryable"] if status == "failure" else None,
        failure_reason=failure_reason,
        task_summary=task_summary,
        sql=job.get("sql"),
        submitted_at=job.get("submitted_at"),
        updated_at=job.get("updated_at"),
        completed_at=job.get("completed_at"),
        logview=None,
    )


def _job_events(self, job: 'dict[str, Any]') -> 'list[dict[str, Any]]':
    if job["status"] == "success":
        return [
            {
                "type": "completed",
                "ts": now_utc_iso(),
                "job_id": job["job_id"],
                "rows": job["result"]["data"]["returned_rows"],
            }
        ]
    if job.get("cancelled"):
        raise ValidationError("The job was cancelled and can no longer be waited on.")

    return [
        {"type": "started", "ts": now_utc_iso(), "job_id": job["job_id"]},
        {
            "type": "progress",
            "ts": now_utc_iso(),
            "job_id": job["job_id"],
            "percent": 20,
            "stage": "queue",
        },
        {
            "type": "progress",
            "ts": now_utc_iso(),
            "job_id": job["job_id"],
            "percent": 60,
            "stage": "scan",
        },
        {
            "type": "progress",
            "ts": now_utc_iso(),
            "job_id": job["job_id"],
            "percent": 90,
            "stage": "finalize",
        },
        {
            "type": "completed",
            "ts": now_utc_iso(),
            "job_id": job["job_id"],
            "rows": job["result"]["data"]["returned_rows"],
        },
    ]


def _remote_job_events(
    self,
    before: 'JobInfo',
    after: 'JobInfo',
    result: 'QueryResult',
    *,
    external_job_id: 'str | None' = None,
) -> 'list[dict[str, Any]]':
    display_job_id = external_job_id or result.job_id or after.job_id or before.job_id
    events = [{"type": "started", "ts": before.submitted_at or now_utc_iso(), "job_id": display_job_id}]
    if before.status in {"pending", "running"}:
        events.append(
            {
                "type": "progress",
                "ts": now_utc_iso(),
                "job_id": display_job_id,
                "percent": before.progress or 50,
                "stage": before.status,
            }
        )
    events.append(
        {
            "type": "completed",
            "ts": after.completed_at or now_utc_iso(),
            "job_id": display_job_id,
            "rows": result.returned_rows,
        }
    )
    return events
