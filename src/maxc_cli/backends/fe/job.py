"""Job-related mixin for OdpsBackend."""

import json
import re
from heapq import nlargest
from time import monotonic, sleep, time
from typing import TYPE_CHECKING, Any

from ...contracts.values import _dt_to_iso, _duration_ms, now_utc_iso
from ...exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    JobTimeoutError,
    MaxCError,
    ValidationError,
)
from ...models import JobInfo, QueryResult
from ...sql.settings import SQL_TIMEZONE_HINT, SettingParser, sql_timezone_from_hint
from .errors import OdpsNoSuchObject, translate_odps_error
from .job_details import build_task_summary, classify_failure_reason
from .query import QueryMixin

if TYPE_CHECKING:
    from zoneinfo import ZoneInfo

_SQLRT_SUBQUERY_ID_RE = re.compile(r"(?:^|_)session_query_(\d+)(?:_|$)")


def _extract_sqlrt_subquery_id(detail: 'Any') -> 'int | None':
    explicit_match: int | None = None
    fallback_match: int | None = None

    def _walk(value: 'Any') -> 'None':
        nonlocal explicit_match, fallback_match
        if isinstance(value, dict):
            for key in ("subQueryId", "subqueryId", "subquery_id"):
                candidate = value.get(key)
                if candidate is None:
                    continue
                text = str(candidate)
                if text.startswith("session_query_"):
                    text = text[len("session_query_"):]
                try:
                    explicit_match = int(text)
                except (TypeError, ValueError):
                    pass
            for nested in value.values():
                _walk(nested)
            return

        if isinstance(value, (list, tuple)):
            for nested in value:
                _walk(nested)
            return

        if isinstance(value, str):
            match = _SQLRT_SUBQUERY_ID_RE.search(value)
            if match:
                fallback_match = int(match.group(1))

    _walk(detail)
    return explicit_match if explicit_match is not None else fallback_match


def _submitted_sql_timezone(instance, sql: 'str') -> 'ZoneInfo | None':
    """Read the original timezone from the job source when available."""
    if not sql:
        return None
    from odps.errors import ODPSError
    from odps.models.tasks import SQLTask

    # Regular instances cache the job source when get_sql_query() succeeds.
    # A v1 session has a separate source for the subquery and its own cache.
    try:
        if getattr(instance, "subquery_id", None) is not None:
            task = instance._task_data
        else:
            task = next(task for task in instance.tasks if isinstance(task, SQLTask))
        settings = json.loads(task.properties.get("settings", "{}"))
    except (AttributeError, OSError, ODPSError, StopIteration, TypeError, ValueError):
        settings = {}
    if isinstance(settings, dict):
        for name, value in settings.items():
            if name.lower() == SQL_TIMEZONE_HINT:
                return sql_timezone_from_hint(value)
    return sql_timezone_from_hint(SettingParser.parse(sql).settings.get(SQL_TIMEZONE_HINT))


class JobMixin(QueryMixin):
    """Mixin providing job management methods."""

    def get_job(
        self,
        job_id: 'str',
        *,
        project: 'str | None' = None,
        session_context: 'dict[str, Any] | None' = None,
    ) -> 'JobInfo':
        """Get job status by ID.

        Calls ``instance.reload()`` to fetch the latest status from ODPS.

        Args:
            job_id: ODPS instance/job ID.
            project: Optional project override.

        Returns:
            JobInfo with status, progress, stage, and error details.
        """
        from .request import _request_options

        with _request_options():
            instance = self._get_instance(job_id, project=project, session_context=session_context)
            return self._instance_to_job_info(instance, project=project or self.project)

    def wait_job(
        self,
        job_id: 'str',
        *,
        project: 'str | None' = None,
        timeout: 'int | None' = None,
        poll_interval: 'int' = 3,
        session_context: 'dict[str, Any] | None' = None,
    ) -> 'JobInfo':
        """Wait for job completion with polling and timeout.

        Polls ``instance.reload()`` every ``poll_interval`` seconds until
        the job reaches a terminal state (succeeded/failed/cancelled) or
        the timeout expires. Detects consecutive network errors and
        raises ``BackendConnectionError`` after 5 consecutive failures.

        Args:
            job_id: ODPS instance/job ID.
            project: Optional project override.
            timeout: Timeout in seconds (default: 300s / 5 minutes).
            poll_interval: Seconds between status checks (default: 3s).

        Raises:
            JobTimeoutError: If job does not complete within timeout.
            BackendConnectionError: After 5 consecutive reload() failures.
        """
        from odps.errors import InternalServerError
        from requests.exceptions import RequestException
        from urllib3.exceptions import HTTPError

        from .request import _request_options

        default_timeout = timeout if timeout is not None else 300
        deadline = monotonic() + default_timeout
        if default_timeout <= 0:
            raise JobTimeoutError(f"Job {job_id} did not complete within {default_timeout} seconds")
        with _request_options(timeout=default_timeout):
            instance = self._get_instance(job_id, project=project, session_context=session_context)
        consecutive_errors = 0

        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise JobTimeoutError(
                    f"Job {job_id} did not complete within {default_timeout} seconds"
                )

            try:
                with _request_options(timeout=remaining):
                    instance.reload(blocking=False)
                consecutive_errors = 0
            except Exception as exc:
                if self._raw_attr(instance, "_subquery_id") is not None:
                    error = translate_odps_error(exc, context="job")
                    transient = isinstance(exc, (OSError, RequestException, HTTPError, InternalServerError))
                    if not transient and not isinstance(error, BackendConnectionError) and "Invalid Response Format" not in str(exc):
                        raise error from exc
                consecutive_errors += 1
                if consecutive_errors >= 5:
                    raise BackendConnectionError(
                        f"Lost contact with backend after 5 consecutive errors: {exc}",
                        suggestion="Check network connectivity and retry.",
                    ) from exc
            else:
                if self._safe_status_name(instance) == "TERMINATED":
                    if self._raw_attr(instance, "_subquery_id") is not None:
                        return self._session_job_info(instance, project=project or self.project)
                    with _request_options(timeout=max(0.001, deadline - monotonic())):
                        return self._instance_to_job_info(instance, project=project or self.project)

            sleep(min(poll_interval, max(0, deadline - monotonic())))

    def fetch_job_result(
        self,
        job_id: 'str',
        *,
        project: 'str | None' = None,
        max_rows: 'int',
        offset: 'int' = 0,
        session_context: 'dict[str, Any] | None' = None,
    ) -> 'QueryResult':
        """Fetch job results with cursor-based pagination.

        Reads results from a completed ODPS instance. Only works when
        job status is ``success``.

        Args:
            job_id: ODPS instance/job ID.
            project: Optional project override.
            max_rows: Maximum rows to return.
            offset: Row offset for pagination.

        Raises:
            FeatureUnavailableError: If job is not in ``success`` state.
        """
        from ...exceptions import FeatureUnavailableError
        from .request import _request_options

        with _request_options():
            instance = self._get_instance(job_id, project=project, session_context=session_context)
            info = self._instance_to_job_info(instance, project=project or self.project)
            if info.status != "success":
                raise FeatureUnavailableError(
                    f"Job {job_id} is currently {info.status}; results are not readable yet.",
                    suggestion="Run `maxc job wait` or `maxc job status` first.",
                )
            result_instance = self._rehydrate_sqlrt_result_instance(instance)
            source_instance = result_instance
            sql = self._safe_sql(source_instance) or ""
            if not sql and result_instance is not instance:
                source_instance = instance
                sql = self._safe_sql(source_instance) or ""
            result_timezone = _submitted_sql_timezone(source_instance, sql)
            if result_timezone is None and session_context:
                result_timezone = sql_timezone_from_hint(session_context.get("sql_timezone"))
            return self._instance_to_query_result(
                result_instance,
                project=project or self.project,
                max_rows=max_rows,
                sql=sql,
                elapsed_ms=_duration_ms(self._raw_attr(instance, "start_time"), self._raw_attr(instance, "end_time")),
                offset=offset,
                result_timezone=result_timezone,
            )

    def cancel_job(self, job_id: 'str', *, project: 'str | None' = None) -> 'JobInfo':
        """Cancel a running job.

        Calls ``instance.stop()`` on the ODPS instance. If the job has
        already reached a terminal state (success / failure / cancelled),
        the server rejects the stop with an "Invalid state setting" error;
        we treat that as a no-op and return the current job info instead
        of surfacing a confusing error.

        Args:
            job_id: ODPS instance/job ID.
            project: Optional project override.

        Returns:
            JobInfo with updated status after cancellation attempt.
        """
        instance = self._get_instance(job_id, project=project)
        try:
            instance.stop()
        except Exception as exc:
            msg = str(exc)
            if "Invalid state setting" in msg or "not allowed to set status" in msg:
                # Already terminal — return current state with a note.
                info = self._instance_to_job_info(
                    instance, project=project or self.project,
                )
                note = (
                    f"Job `{job_id}` is already in terminal state "
                    f"`{info.status}`; cancellation is a no-op."
                )
                existing = list(info.warnings or [])
                existing.append(note)
                info.warnings = existing
                return info
            raise translate_odps_error(exc) from exc
        sql = self._safe_sql(instance)
        return JobInfo(
            job_id=job_id,
            status="running",
            project=project or self.project,
            progress=0,
            stage="cancel_requested",
            retryable=None,
            failure_reason=None,
            task_summary=build_task_summary(sql),
            sql=sql,
            submitted_at=_dt_to_iso(getattr(instance, "start_time", None)),
            updated_at=now_utc_iso(),
            logview=self._safe_logview(instance),
            warnings=["Cancellation has been requested. Run `job status` again to confirm the final state."],
        )

    def diagnose_job(
        self,
        job_id: 'str',
        *,
        project: 'str | None' = None,
        session_context: 'dict[str, Any] | None' = None,
    ) -> 'dict[str, Any]':
        """Diagnose a failed or problematic job.

        Assembles diagnostic information from instance status, task summary,
        logview URL, and failure reason classification. No dedicated ODPS
        diagnose API exists — this is a composite analysis.

        Limitations:
            - Some failure patterns may not be correctly classified.
            - Relies on available instance metadata only.

        Args:
            job_id: ODPS instance/job ID.
            project: Optional project override.

        Returns:
            Dict with status, failure_reason, retryable, logview, task_summary.
        """
        instance = self._get_instance(job_id, project=project, session_context=session_context)
        info = self._instance_to_job_info(instance, project=project or self.project)
        diagnosis = classify_failure_reason(info.failure_reason)
        task_statuses = self._safe_task_statuses(instance)
        task_results = self._safe_task_results(instance)
        return {
            "job_id": info.job_id,
            "status": info.status,
            "stage": info.stage,
            "retryable": info.retryable,
            "failure_reason": info.failure_reason,
            "diagnosis_category": diagnosis["category"],
            "diagnosis_summary": diagnosis["summary"],
            "logview": info.logview,
            "task_summary": info.task_summary,
            "task_statuses": [
                {
                    "task_name": name,
                    "status": str(getattr(task, "status", "")).split(".")[-1].lower(),
                    "type": str(getattr(task, "type", "") or ""),
                }
                for name, task in task_statuses.items()
            ],
            "task_results": task_results,
        }

    def inspect_job(
        self, job_id: 'str', *, section: 'str', project: 'str | None' = None,
        task_name: 'str | None' = None, log_id: 'str | None' = None,
        log_type: 'str' = "stdout", size: 'int' = 1048576,
        session_context: 'dict[str, Any] | None' = None,
        summary: 'bool' = False,
        first_worker: 'bool' = False,
    ) -> 'dict[str, Any]':
        """Read task diagnostics without hiding service errors or raw metrics.

        Args:
            job_id: Instance ID resolved by the application.
            section: task-detail, task-summary, workers, or worker-log.
            project: Project owning the instance.
            task_name: Explicit task name, or SDK single-task selection.
            log_id: Worker log ID returned by worker discovery.
            log_type: Supported PyODPS worker log type.
            size: Positive requested log size in bytes.
            session_context: Saved SQLRT routing context.
            summary: Return only response byte count and provenance for a worker log.
            first_worker: Select the first usable worker log ID on the same instance.
        """
        if section not in {"task-detail", "task-summary", "workers", "worker-log"}:
            raise ValidationError("Unknown job inspection section.")
        if section == "worker-log":
            from odps.models.worker import LOG_TYPES_MAPPING

            if first_worker:
                if not summary or log_id is not None:
                    raise ValidationError("Use --first-worker with --summary and omit the explicit log ID.")
            elif not log_id or not log_id.strip():
                raise ValidationError("A non-empty worker log ID is required.")
            if log_type not in LOG_TYPES_MAPPING or not isinstance(size, int) or size <= 0:
                raise ValidationError("Choose a supported log type and a positive log size.")
        instance = self._get_instance(job_id, project=project, session_context=session_context)
        try:
            if section == "worker-log":
                if first_worker:
                    log_id = next((worker.log_id for worker in self._job_workers(instance, task_name)
                                   if isinstance(worker.log_id, str) and worker.log_id.strip()), None)
                    if log_id is None:
                        raise FeatureUnavailableError("The exact instance did not return a usable Worker log ID.")
                if summary:
                    return self._worker_log_summary(instance, log_id, log_type, LOG_TYPES_MAPPING[log_type], size)
                return {"log_id": log_id, "log_type": log_type, "requested_size": size,
                        "content": instance.get_worker_log(log_id, log_type, size=size)}
            if section == "task-summary":
                if self._raw_attr(instance, "_subquery_id") is not None:
                    raise FeatureUnavailableError(
                        "Task summaries are not scoped to SQLRT subqueries by PyODPS.",
                        suggestion="Use `job task-detail` for subquery-scoped metrics.",
                    )
                summary = instance.get_task_summary(task_name)
                return {"task_name": task_name, "available": summary is not None,
                        "summary": dict(summary) if summary is not None else None,
                        "summary_text": getattr(summary, "summary_text", None)}
            if section == "task-detail":
                return {"task_name": task_name, "detail": instance.get_task_detail2(task_name)}
            workers = self._job_workers(instance, task_name)
            fields = ("id", "log_id", "type", "status", "start_time", "end_time",
                      "input_bytes", "input_records", "output_bytes", "output_records")
            return {"task_name": task_name, "workers": [
                {field: getattr(worker, field, None) for field in fields} for worker in workers
            ]}
        except MaxCError:
            raise
        except Exception as exc:
            raise translate_odps_error(exc, context="job") from exc

    def _job_workers(self, instance, task_name):
        detail = instance.get_task_detail2(task_name)
        if not isinstance(detail, (dict, list)):
            raise FeatureUnavailableError(
                "Task detail is not structured JSON; worker discovery is unavailable.",
                suggestion="Read `job task-detail` to inspect the returned detail.",
            )
        return instance.get_task_workers(task_name, json_obj=detail)

    def _worker_log_summary(self, instance, log_id, log_type, source_log_type, size):
        if self._raw_attr(instance, "_subquery_id") is not None:
            raise FeatureUnavailableError("Worker log summaries require a standalone instance.")
        params = {"log": "", "id": log_id, "logtype": source_log_type, "size": str(size)}
        with self.client.rest.get(instance.resource(), params=params, stream=True) as response:
            read_bytes = 0
            while read_bytes < size:
                chunk = response.raw.read(min(65536, size - read_bytes), decode_content=True)
                if not chunk:
                    break
                read_bytes += len(chunk)
            request_id = response.headers.get("x-odps-request-id")
        return {
            "log_type": log_type, "requested_size": size,
            "has_content": read_bytes > 0, "returned_bytes": read_bytes,
            "byte_count_basis": "bounded_http_response_body", "complete": False,
            "source_request_id": request_id if isinstance(request_id, str) and re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", request_id,
            ) else None,
        }

    def list_jobs(
        self, *, project: 'str | None' = None, limit: 'int' = 20
    ) -> 'tuple[list[JobInfo], bool]':
        """List recent jobs in the project.

        FE lists a time range oldest first. Read progressively older ranges and
        retain only the newest items required to fill the requested page.

        Args:
            project: Optional project override.
            limit: Maximum number of jobs to return.

        Returns:
            The newest jobs and whether additional jobs were visible.
        """
        project = project or self.project
        now = int(time()) + 1
        end = now
        selected = []
        selected_ids = set()

        def newest_key(instance):
            started = self._raw_attr(instance, "start_time")
            return (started.timestamp() if started is not None else float("-inf"), instance.id)

        try:
            for lookback in (60, 600, 3600, 21600, 86400, 604800, 2592000, 7776000, None):
                start = now - lookback if lookback is not None else None
                window = self.client.list_instances(project=project, start_time=start, end_time=end)
                newest = nlargest(limit + 1 - len(selected),
                                  (item for item in window if item.id not in selected_ids),
                                  key=newest_key)
                selected.extend(newest)
                if len(selected) > limit:
                    break
                selected_ids.update(item.id for item in newest)
                end = start
            jobs = [self._instance_to_job_info(instance, project=project) for instance in selected[:limit]]
        except Exception as exc:
            raise translate_odps_error(exc, context="job") from exc
        return jobs, len(selected) > limit

    def list_job_runs(self, *, project, start, end, limit, after, filters):
        """Read the visible native instances in a fixed half-open window.

        Args:
            project: Exact FE project name.
            start: Inclusive FE instance start time in Unix seconds.
            end: Exclusive FE instance start time in Unix seconds.
            limit: Maximum number of returned runs.
            after: Optional newest-first position from the preceding page.
            filters: Validated instance IDs, FE status and task type.

        Returns:
            A page of runs, the visible window count and the next position.
        """
        status = filters.get("status")
        job_type = filters.get("jobType")
        instance_ids = filters.get("instanceIds")
        native_status = {
            "running": "Running", "terminated": "Terminated", "suspended": "Suspended",
            "failed": "Terminated", "cancelled": "Terminated",
        }.get(status)
        terminal_filter = native_status == "Terminated"
        total = 0

        def candidates(instances):
            nonlocal total
            for instance in instances:
                instance_id = instance.id
                if instance_ids is not None and instance_id not in instance_ids:
                    continue
                created = self._raw_attr(instance, "start_time")
                if created is None:
                    raise BackendConnectionError("FE returned an instance without its start time.")
                submitted = int(created.timestamp())
                if not start <= submitted < end:
                    continue
                raw_status = self._raw_attr(instance, "_status")
                instance_status = str(getattr(raw_status, "value", raw_status) or "").lower()
                if native_status and instance_status != native_status.lower():
                    raise BackendConnectionError("FE returned an instance outside the requested lifecycle status.")
                if job_type or terminal_filter:
                    tasks = instance.get_task_statuses()
                    if not tasks:
                        raise FeatureUnavailableError("FE has no task details to verify the requested job filter.")
                    if job_type:
                        types = {task.type for task in tasks.values()}
                        if any(not value for value in types):
                            raise FeatureUnavailableError("FE did not return every task type needed for the filter.")
                        if types != {job_type}:
                            continue
                    if terminal_filter:
                        if any(task.status is None for task in tasks.values()):
                            raise FeatureUnavailableError("FE did not return every task state needed for the filter.")
                        states = {task.status.name for task in tasks.values()}
                        if "FAILED" in states:
                            instance_status = "failed"
                        elif "CANCELLED" in states and states <= {"SUCCESS", "CANCELLED"}:
                            instance_status = "cancelled"
                        elif states != {"SUCCESS"}:
                            raise FeatureUnavailableError("FE did not return a final outcome for every task.")
                        if instance_status != status:
                            continue
                total += 1
                key = (submitted, instance_id)
                if after is None or key < after:
                    yield key, instance, instance_status

        try:
            params = {"project": project, "start_time": start, "end_time": end}
            if native_status:
                params["status"] = native_status
            instances = self.client.list_instances(**params)
            selected = nlargest(limit + 1, candidates(instances), key=lambda item: item[0])
            runs = []
            for (submitted, instance_id), instance, instance_status in selected[:limit]:
                finished = self._raw_attr(instance, "end_time")
                runs.append({
                    "jobRef": {"project": project, "instanceId": instance_id},
                    "status": instance_status or None,
                    "owner": self._raw_attr(instance, "owner"),
                    "signature": None,
                    "submitTime": submitted,
                    "startTime": None,
                    "endTime": int(finished.timestamp()) if finished is not None else None,
                    "duration": None,
                    "inputBytes": None,
                    **({"jobType": job_type} if job_type else {}),
                })
        except MaxCError:
            raise
        except Exception as exc:
            raise translate_odps_error(exc, context="job") from exc
        return runs, total, selected[limit - 1][0] if len(selected) > limit else None

    # Private methods for job handling

    def _get_instance(
        self,
        job_id: 'str',
        *,
        project: 'str | None' = None,
        session_context: 'dict[str, Any] | None' = None,
    ):
        """Get ODPS instance by job ID."""
        try:
            instance = self.client.get_instance(job_id, project=project or self.project)
        except Exception as exc:
            raise translate_odps_error(exc, context="job") from exc
        if session_context:
            return self._rehydrate_saved_sqlrt_instance(instance, session_context=session_context)
        return instance

    def _safe_task_statuses(self, instance) -> 'dict[str, Any]':
        """Safely get task statuses from instance."""
        try:
            return dict(instance.get_task_statuses())
        except Exception:
            return {}

    def _safe_task_results(self, instance) -> 'dict[str, str]':
        """Safely get task results from instance."""
        try:
            results = instance.get_task_results()
        except Exception:
            return {}
        return {
            str(name): str(value)
            for name, value in dict(results).items()
        }

    def _safe_task_detail2(self, instance, task_name: 'str') -> 'Any | None':
        try:
            return instance.get_task_detail2(task_name)
        except Exception:
            return None

    def _build_session_result_instance(
        self,
        instance,
        *,
        session_task_name: 'str',
        session_subquery_id: 'int',
        session_project_name: 'str | None' = None,
        session_is_select: 'bool' = True,
    ):
        session_project = getattr(instance, "project", None)
        project_name = session_project_name or getattr(session_project, "name", None)
        client = getattr(instance, "_client", None)
        parent = getattr(instance, "parent", None)
        if session_project is None or project_name is None or client is None or parent is None:
            return instance

        try:
            from odps.models.session import InSessionInstance, SessionInstance

            session_instance = SessionInstance.from_instance(
                instance,
                session_task_name=session_task_name,
                session_project=session_project,
            )
            class _ResumedSessionInstance(InSessionInstance):
                __slots__ = ("_maxc_outer_instance",)

                def reload(self, blocking=False):
                    subquery_id = self._subquery_id
                    try:
                        return super().reload(blocking=blocking)
                    finally:
                        # A resumed job's identity must not depend on optional response fields.
                        self._subquery_id = subquery_id

            session_result = _ResumedSessionInstance(
                session_project_name=project_name,
                session_task_name=session_task_name,
                name=instance.id,
                session_subquery_id=session_subquery_id,
                session_instance=session_instance,
                parent=parent,
                session_is_select=session_is_select,
                client=client,
            )
            object.__setattr__(session_result, "_maxc_outer_instance", instance)
            object.__setattr__(session_result, "start_time", self._raw_attr(instance, "start_time"))
            object.__setattr__(session_result, "end_time", self._raw_attr(instance, "end_time"))
            return session_result
        except Exception as exc:
            error = translate_odps_error(exc, context="job")
            error.instance_id = instance.id
            raise error from exc

    def _rehydrate_saved_sqlrt_instance(self, instance, *, session_context: 'dict[str, Any]'):
        session_subquery_id = session_context.get("session_subquery_id")
        if session_subquery_id is None:
            return instance
        session_task_name = session_context.get("session_task_name")
        if not session_task_name:
            return self._rehydrate_inferred_sqlrt_instance(
                instance,
                session_subquery_id=int(session_subquery_id),
                session_context=session_context,
            )
        session_result = self._build_session_result_instance(
            instance,
            session_task_name=str(session_task_name),
            session_subquery_id=int(session_subquery_id),
            session_project_name=session_context.get("session_project_name"),
            session_is_select=bool(session_context.get("session_is_select", True)),
        )
        if session_result is instance:
            raise ValidationError("Composite MCQA job IDs could not be resolved to a SQLRT session job.")
        return session_result

    def _rehydrate_inferred_sqlrt_instance(
        self,
        instance,
        *,
        session_subquery_id: 'int',
        session_context: 'dict[str, Any] | None' = None,
    ):
        task_statuses = self._safe_task_statuses(instance)
        sqlrt_task_names = [
            name
            for name, task in task_statuses.items()
            if str(getattr(task, "type", "") or "").upper() == "SQLRT"
        ]
        if not sqlrt_task_names:
            raise ValidationError("Composite MCQA job IDs must target a SQLRT session job.")
        if len(sqlrt_task_names) != 1:
            raise ValidationError("Composite MCQA job IDs require exactly one resolvable SQLRT task.")
        project_name = None
        if session_context is not None:
            project_name = session_context.get("session_project_name")
        if project_name is None:
            project_name = getattr(getattr(instance, "project", None), "name", None)
        if project_name is None:
            raise ValidationError("Composite MCQA job IDs require SQLRT session metadata to resolve the session project.")
        session_result = self._build_session_result_instance(
            instance,
            session_task_name=sqlrt_task_names[0],
            session_subquery_id=session_subquery_id,
            session_project_name=str(project_name),
            session_is_select=bool((session_context or {}).get("session_is_select", True)),
        )
        if session_result is instance:
            raise ValidationError("Composite MCQA job IDs could not be resolved to a SQLRT session job.")
        return session_result

    def _rehydrate_sqlrt_result_instance(self, instance):
        if getattr(instance, "subquery_id", None) is not None:
            return instance

        task_statuses = self._safe_task_statuses(instance)
        sqlrt_task_name = next(
            (
                name
                for name, task in task_statuses.items()
                if str(getattr(task, "type", "") or "").upper() == "SQLRT"
            ),
            None,
        )
        if sqlrt_task_name is None:
            return instance

        detail = self._safe_task_detail2(instance, sqlrt_task_name)
        subquery_id = _extract_sqlrt_subquery_id(detail)
        if subquery_id is None:
            return instance

        return self._build_session_result_instance(
            instance,
            session_task_name=sqlrt_task_name,
            session_subquery_id=subquery_id,
            session_is_select=True,
        )

    def _first_failure_reason(self, instance) -> 'str | None':
        """Get first non-empty failure reason from task results."""
        task_results = self._safe_task_results(instance)
        for value in task_results.values():
            text = str(value).strip()
            if text:
                return text
        return None

    def _raw_attr(self, instance, name: 'str', default: 'Any' = None) -> 'Any':
        try:
            return object.__getattribute__(instance, name)
        except AttributeError:
            return default
        except Exception:
            return default

    def _outer_instance(self, instance):
        return self._raw_attr(instance, "_maxc_outer_instance")

    def _safe_status_name(self, instance) -> 'str':
        if self._raw_attr(instance, "_subquery_id") is not None:
            return str(self._raw_attr(instance, "_status", "")).split(".")[-1]
        try:
            return str(instance.status).split(".")[-1]
        except Exception:
            pass

        raw_status = self._raw_attr(instance, "_status")
        if raw_status is not None:
            return str(raw_status).split(".")[-1]
        return ""

    def _session_job_info(self, instance, *, project: 'str') -> 'JobInfo':
        from ...contracts.logview import sanitize_logview_url

        session_status = str(self._raw_attr(instance, "_session_task_status", "")).split(".")[-1]
        status, stage, progress = {
            "Running": ("running", "running", 50),
            "Terminated": ("success", "completed", 100),
            "Failed": ("failure", "failed", 100),
            "Cancelled": ("cancelled", "cancelled", 100),
        }.get(session_status, ("pending", "queue", 0))
        failure_reason = (self._raw_attr(instance, "_report_result") or None) if status in {"failure", "cancelled"} else None
        diagnosis = classify_failure_reason(failure_reason)
        task_name = self._raw_attr(instance, "_session_task_name")
        subquery_id = self._raw_attr(instance, "_subquery_id")
        task = self._raw_attr(instance, "_task_data")
        sql = getattr(task, "query", None)
        cached_logview = self._raw_attr(instance, "_logview_address") or self._raw_attr(self._outer_instance(instance), "_logview_address")
        logview = None
        if cached_logview:
            separator = "&" if "?" in cached_logview else "?"
            logview = sanitize_logview_url(f"{cached_logview}{separator}subQuery={subquery_id}", include_access_token=True)
        return JobInfo(
            job_id=instance.id,
            status=status,
            project=project,
            progress=progress,
            stage=stage,
            retryable=False if status == "success" else diagnosis["retryable"],
            failure_reason=failure_reason,
            error_message=failure_reason,
            task_summary=build_task_summary(sql, task_names=[task_name], task_types={task_name: "SQLRT"}),
            sql=sql,
            submitted_at=_dt_to_iso(self._raw_attr(instance, "start_time")),
            completed_at=_dt_to_iso(self._raw_attr(instance, "end_time")),
            updated_at=now_utc_iso(),
            logview=logview,
            session_task_name=task_name,
            session_subquery_id=subquery_id,
            session_project_name=project,
            session_is_select=self._raw_attr(instance, "_is_select"),
        )

    def _instance_to_job_info(self, instance, *, project: 'str') -> 'JobInfo':
        """Convert ODPS instance to JobInfo."""
        reload_error: Exception | None = None
        try:
            instance.reload(blocking=False)
        except OdpsNoSuchObject as exc:
            # The job ID has been purged or never existed. Do NOT swallow:
            # we'd otherwise return a JobInfo with status='pending' for a
            # non-existent job, masking the real error. Translate so the CLI
            # surfaces a NOT_FOUND envelope with a non-zero exit code.
            raise translate_odps_error(exc, context="job") from exc
        except Exception as exc:
            try:
                from odps.errors import InvalidArgument, InvalidParameter
            except ImportError:  # pragma: no cover - remote jobs require PyODPS
                invalid_job_errors: tuple[type[Exception], ...] = ()
            else:
                invalid_job_errors = (InvalidArgument, InvalidParameter)
            if isinstance(exc, invalid_job_errors):
                raise ValidationError(
                    f"MaxCompute rejected job ID `{instance.id}`: {exc}",
                    suggestion=(
                        "Use the exact `metadata.job_id` returned by query run or query submit, "
                        "or list visible jobs with `maxc job list --json`."
                    ),
                ) from exc
            # Other reload failures (transient network, partial server errors)
            # fall through — downstream attribute reads (status, start_time,
            # task_statuses) are best-effort and degrade gracefully.
            reload_error = exc

        if reload_error is not None and self._raw_attr(instance, "_subquery_id") is not None:
            from odps.errors import InternalServerError

            if isinstance(reload_error, (OSError, InternalServerError)) or "Invalid Response Format" in str(reload_error):
                error = BackendConnectionError(str(reload_error))
            else:
                error = translate_odps_error(reload_error, context="job")
            error.instance_id = instance.id
            raise error from reload_error

        if self._raw_attr(instance, "_subquery_id") is not None:
            return self._session_job_info(instance, project=project)

        status_name = self._safe_status_name(instance)
        sql = self._safe_sql(instance)
        logview = self._safe_logview(instance)
        submitted_at = _dt_to_iso(getattr(instance, "start_time", None))
        completed_at = _dt_to_iso(getattr(instance, "end_time", None))
        task_statuses = self._safe_task_statuses(instance)
        task_names = sorted(task_statuses)
        task_types = {
            name: str(getattr(task, "type", "") or "")
            for name, task in task_statuses.items()
        }
        task_summary = build_task_summary(sql, task_names=task_names, task_types=task_types)

        if status_name == "RUNNING":
            return JobInfo(
                job_id=instance.id,
                status="running",
                project=project,
                progress=50,
                stage="running",
                retryable=None,
                task_summary=task_summary,
                sql=sql,
                submitted_at=submitted_at,
                updated_at=now_utc_iso(),
                completed_at=completed_at,
                logview=logview,
            )

        if status_name == "TERMINATED":
            task_states = {str(getattr(task, "status", "")).split(".")[-1].upper()
                           for task in task_statuses.values()}
            cancelled_states = {"CANCELLED", "CANCELED"}
            cancelled = bool(task_states & cancelled_states) and task_states <= cancelled_states | {"SUCCESS"}
            try:
                succeeded = not cancelled and instance.is_successful()
            except Exception as exc:
                return JobInfo(
                    job_id=instance.id,
                    status="failure",
                    project=project,
                    progress=100,
                    stage="failed",
                    retryable=False,
                    failure_reason=str(exc),
                    task_summary=task_summary,
                    sql=sql,
                    submitted_at=submitted_at,
                    updated_at=now_utc_iso(),
                    completed_at=completed_at,
                    logview=logview,
                    error_message=str(exc),
                )
            if cancelled:
                status, stage = "cancelled", "cancelled"
            elif succeeded:
                status, stage = "success", "completed"
            else:
                status, stage = "failure", "failed"
            failure_reason = self._first_failure_reason(instance) if status == "failure" else None
            diagnosis = classify_failure_reason(failure_reason)
            return JobInfo(
                job_id=instance.id,
                status=status,
                project=project,
                progress=100,
                stage=stage,
                retryable=False if succeeded or cancelled else diagnosis["retryable"],
                failure_reason=failure_reason,
                task_summary=task_summary,
                sql=sql,
                submitted_at=submitted_at,
                updated_at=now_utc_iso(),
                completed_at=completed_at,
                logview=logview,
            )

        return JobInfo(
            job_id=instance.id,
            status="pending",
            project=project,
            progress=0,
            stage="queue",
            retryable=None,
            task_summary=task_summary,
            sql=sql,
            submitted_at=submitted_at,
            updated_at=now_utc_iso(),
            completed_at=completed_at,
            logview=logview,
        )

    def _safe_sql(self, instance) -> 'str | None':
        """Safely get SQL from instance."""
        try:
            sql = instance.get_sql_query()
        except Exception:
            return None
        return sql.rstrip(";") if sql else None

    def _safe_logview(self, instance) -> 'str | None':
        """Get a usable SDK LogView URL for the caller, without URL userinfo."""
        from ...contracts.logview import sanitize_logview_url

        try:
            return sanitize_logview_url(
                instance.get_logview_address(), include_access_token=True,
            )
        except Exception:
            return None
