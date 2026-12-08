"""Job context operations."""

from dataclasses import dataclass
from typing import Any

from ..contracts.job_ids import COMPOSITE_METADATA_MESSAGE, format_job_id, parse_job_id
from ..exceptions import (
    ValidationError,
)
from ..models import (
    JobInfo,
    QueryResult,
)
from .sql import _McqaExecutionSettings


@dataclass(frozen=True)
class _ResolvedExternalJobId:
    external_job_id: str
    instance_id: str
    subquery_id: 'int | None'
    project: str
    record: 'dict[str, Any] | None'
    session_context: 'dict[str, Any] | None'


def _persist_remote_session_context(
    self,
    *,
    job_id: 'str',
    project: 'str',
    session_task_name: 'str | None',
    session_subquery_id: 'int | None',
    session_project_name: 'str | None',
    session_is_select: 'bool | None',
    require_composite: 'bool' = False,
) -> 'str':
    external_job_id, context = self._build_remote_session_context(
        job_id=job_id,
        project=project,
        session_task_name=session_task_name,
        session_subquery_id=session_subquery_id,
        session_project_name=session_project_name,
        session_is_select=session_is_select,
        require_composite=require_composite,
    )
    self._ensure_job_store().save_remote_job_context(external_job_id, context)
    return external_job_id


def _build_remote_session_context(
    *,
    job_id: 'str',
    project: 'str',
    session_task_name: 'str | None',
    session_subquery_id: 'int | None',
    session_project_name: 'str | None',
    session_is_select: 'bool | None',
    require_composite: 'bool' = False,
    sql_timezone: 'str | None' = None,
) -> 'tuple[str, dict[str, Any]]':
    parsed_job_id = parse_job_id(job_id)
    subquery_id = parsed_job_id.subquery_id
    if require_composite:
        if session_subquery_id is None or not session_task_name:
            raise ValidationError(COMPOSITE_METADATA_MESSAGE)
        if subquery_id is None:
            subquery_id = int(session_subquery_id)
    external_job_id = format_job_id(parsed_job_id.instance_id, subquery_id)
    context: dict[str, Any] = {
        "instance_id": parsed_job_id.instance_id,
        "project": project,
    }
    if sql_timezone is not None:
        context["sql_timezone"] = sql_timezone
    if subquery_id is not None:
        context.update(
            {
                "subquery_id": subquery_id,
                "session_task_name": session_task_name,
                "session_subquery_id": subquery_id,
                "session_project_name": session_project_name or project,
                "session_is_select": (
                    True if session_is_select is None else session_is_select
                ),
            }
        )
    return external_job_id, context


def _persist_remote_job_context(self, job: 'JobInfo', *, require_composite: 'bool' = False) -> 'None':
    submitted_job_id = job.job_id
    try:
        external_job_id, context = self._build_remote_session_context(
            job_id=submitted_job_id,
            project=job.project,
            session_task_name=job.session_task_name,
            session_subquery_id=job.session_subquery_id,
            session_project_name=job.session_project_name,
            session_is_select=job.session_is_select,
            require_composite=require_composite,
            sql_timezone=job.sql_timezone,
        )
    except Exception:
        job.warnings.append(
            f"Remote job `{submitted_job_id}` was submitted, but the CLI could not "
            "derive its MCQA follow-up context. Do not resubmit it; use "
            f"`job status {submitted_job_id} --project {job.project}` and retain the "
            "returned job ID."
        )
        return

    # Publish the usable ID before touching local state. A disk or lock
    # failure after remote submission must never hide the server-side job
    # or encourage the caller to submit it again.
    job.job_id = external_job_id
    try:
        self._ensure_job_store().save_remote_job_context(external_job_id, context)
    except Exception:
        job.warnings.append(
            f"Remote job `{external_job_id}` was submitted, but its local follow-up "
            "context could not be saved. Do not resubmit it; pass "
            f"`--project {job.project}` to subsequent job commands."
        )


def _persist_remote_query_result_context(
    self,
    result: 'QueryResult',
    *,
    require_composite: 'bool' = False,
) -> 'None':
    if result.job_id is None:
        return
    submitted_job_id = result.job_id
    try:
        external_job_id, context = self._build_remote_session_context(
            job_id=submitted_job_id,
            project=result.project,
            session_task_name=result.session_task_name,
            session_subquery_id=result.session_subquery_id,
            session_project_name=result.session_project_name,
            session_is_select=result.session_is_select,
            require_composite=require_composite,
            sql_timezone=result.sql_timezone,
        )
    except Exception:
        result.warnings.append(
            f"Remote query `{submitted_job_id}` completed, but the CLI could not "
            "derive its MCQA follow-up context. Do not rerun the query solely for "
            "this local bookkeeping failure."
        )
        return

    result.job_id = external_job_id
    # Follow-up result/wait paths already have an authoritative submission
    # record. Do not overwrite its richer SQLRT session fields with a
    # QueryResult that may only carry the external composite ID. A local
    # read failure must not hide a result that already completed remotely.
    try:
        if self._remote_job_record(external_job_id) is not None:
            return
    except Exception:
        result.warnings.append(
            f"Remote query `{external_job_id}` completed, but existing local "
            "follow-up context could not be read. Do not rerun it solely for "
            f"this local failure; pass `--project {result.project}` to job commands."
        )
        return

    try:
        self._ensure_job_store().save_remote_job_context(external_job_id, context)
    except Exception:
        result.warnings.append(
            f"Remote query `{external_job_id}` completed, but its local follow-up "
            "context could not be saved. Do not rerun it solely for this local "
            f"failure; pass `--project {result.project}` to job commands."
        )


def _requires_composite_job_id(
    self,
    execution_settings: '_McqaExecutionSettings | None' = None,
) -> 'bool':
    return bool(
        execution_settings
        and execution_settings.enabled
        and execution_settings.version == "v1"
    )


def _query_result_uses_composite_job_id(self, result: 'QueryResult') -> 'bool':
    if result.job_id and "@" in result.job_id:
        return True
    execution_requested = result.extra_metadata.get("execution_requested")
    execution_mode = result.extra_metadata.get("execution_mode")
    return execution_requested == "mcqa_v1" or execution_mode == "mcqa_v1"


def _remote_job_record(self, job_id: 'str') -> 'dict[str, Any] | None':
    return self._ensure_job_store().get_remote_job_context(job_id)


def _remote_job_context(self, job_id: 'str') -> 'dict[str, Any] | None':
    return self._resolve_remote_job_id(job_id).session_context


def _session_context_from_record(
    self, record: 'dict[str, Any]'
) -> 'dict[str, Any] | None':
    context = {
        "session_task_name": record.get("session_task_name"),
        "session_subquery_id": record.get("session_subquery_id", record.get("subquery_id")),
        "session_project_name": record.get("session_project_name"),
        "session_is_select": record.get("session_is_select"),
    }
    if not context["session_task_name"] or context["session_subquery_id"] is None:
        context = {}
    if record.get("sql_timezone") is not None:
        context["sql_timezone"] = record["sql_timezone"]
    return context or None


def _resolve_remote_job_id(
    self,
    raw_job_id: 'str',
    *,
    project: 'str | None' = None,
) -> '_ResolvedExternalJobId':
    parsed = parse_job_id(raw_job_id)
    external_job_id = format_job_id(parsed.instance_id, parsed.subquery_id)
    try:
        record = self._remote_job_record(external_job_id)
        if record is None and parsed.subquery_id is None:
            record = self._remote_job_record(parsed.instance_id)
    except Exception:
        if project is None:
            # Without an explicit project the local submission record is
            # the only authoritative routing context; do not silently
            # guess when it cannot be read.
            raise
        # An explicit project is the documented recovery path when the
        # state directory is unavailable. Continue without local context.
        record = None
    session_context = None
    if record is not None:
        session_context = self._session_context_from_record(record)
    elif parsed.subquery_id is not None:
        session_context = {
            "session_subquery_id": parsed.subquery_id,
        }
    recorded_project = (record or {}).get("project")
    if parsed.subquery_id is not None and session_context:
        recorded_project = session_context.get("session_project_name") or recorded_project
    if project and recorded_project and project != recorded_project:
        raise ValidationError(
            f"Job `{external_job_id}` was submitted in project `{recorded_project}`, not `{project}`.",
            suggestion="Omit --project to use the stored submission context, or pass the recorded project.",
        )
    return _ResolvedExternalJobId(
        external_job_id=external_job_id,
        instance_id=parsed.instance_id,
        subquery_id=parsed.subquery_id,
        project=project or recorded_project or self.config.default_project,
        record=record,
        session_context=session_context,
    )
