"""Sql operations."""

from dataclasses import dataclass
from typing import Any

from ..backends.fe.errors import classify_sql_error, translate_odps_error
from ..contracts.pagination import decode_cursor, encode_cursor
from ..exceptions import (
    ColumnNotFoundError,
    CostLimitExceededError,
    ErrorPayload,
    FeatureUnavailableError,
    JobTimeoutError,
    MaxCError,
    SchemaNotFoundError,
    TableNotFoundError,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    JobInfo,
    QueryResult,
    SuggestedAction,
    action,
    build_observational_safety_block,
    build_safety_block,
)
from ..sql.statements import enforce_read_only_sql, sql_has_limit, sql_requires_authorization

_BYTES_PER_CU = 1024 ** 3


@dataclass
class _McqaExecutionSettings:
    enabled: 'bool'
    version: 'str'
    quota_name: 'str | None'
    fallback: 'bool'
    requested_mode: 'str'


def _resolve_mcqa_settings(
    self,
    *,
    command: 'str',
    mcqa: 'bool | None' = None,
    maxqa: 'bool' = False,
    no_mcqa: 'bool' = False,
    mcqa_version: 'str | None' = None,
    quota: 'str | None' = None,
    mcqa_fallback: 'bool | None' = None,
) -> '_McqaExecutionSettings':
    if no_mcqa and (
        mcqa is True
        or maxqa
        or mcqa_version is not None
        or quota is not None
        or mcqa_fallback is True
    ):
        raise ValidationError("`--no-mcqa` cannot be combined with other MCQA options.")
    if mcqa is True and maxqa:
        raise ValidationError("`--mcqa` and `--maxqa` cannot be combined.")

    config_mcqa = self.config.mcqa
    # Fallback modifies an already selected MCQA execution; it must never
    # enable MCQA by itself. In particular, `--no-mcqa-fallback` is a
    # negative override and cannot require a v2 quota on an offline query.
    explicit_mcqa_options = maxqa or any(
        value is not None for value in (mcqa_version, quota)
    )
    if no_mcqa:
        enabled = False
    elif maxqa:
        enabled = True
    elif mcqa is not None:
        enabled = mcqa
    else:
        enabled = config_mcqa.enabled or explicit_mcqa_options

    if mcqa_fallback is True and not enabled:
        raise ValidationError(
            "`--mcqa-fallback` requires MCQA to be enabled.",
            suggestion="Add --mcqa, --maxqa with --quota, or configure MCQA first.",
        )

    if mcqa_version is not None:
        version = str(mcqa_version)
    elif maxqa:
        version = "v2"
    elif mcqa is True:
        version = "v1"
    else:
        version = str(config_mcqa.version or "v2")

    if quota is not None:
        quota_name = quota
    elif version == "v2":
        quota_name = config_mcqa.quota_name
    else:
        quota_name = None

    if command == "job.submit":
        if mcqa_fallback is True:
            raise ValidationError("MCQA fallback is not supported with query submit. Use query run to allow fallback.")
        fallback = False
    else:
        fallback = config_mcqa.fallback if mcqa_fallback is None else mcqa_fallback

    if not enabled:
        return _McqaExecutionSettings(
            enabled=False,
            version=version,
            quota_name=None,
            fallback=False,
            requested_mode="offline",
        )

    if version not in {"v1", "v2"}:
        raise ValidationError("`--mcqa-version` must be `v1` or `v2`.")
    if version == "v1" and quota_name:
        raise ValidationError("Quota name applies only to MCQA v2.")
    if version == "v2" and not quota_name:
        raise ValidationError("MCQA v2 requires a quota name.")

    return _McqaExecutionSettings(
        enabled=True,
        version=version,
        quota_name=quota_name,
        fallback=fallback,
        requested_mode=f"mcqa_{version}",
    )


def query(
    self,
    *,
    command: 'str',
    sql: 'str',
    project: 'str | None' = None,
    max_rows: 'int' = 100,
    cursor: 'str | None' = None,
    dry_run: 'bool' = False,
    wait: 'int' = 10,
    cost_check: 'float | None' = None,
    idempotency_key: 'str | None' = None,
    retry_on: 'list[str] | None' = None,
    max_retries: 'int' = 0,
    force: 'bool' = False,
    mcqa: 'bool | None' = None,
    maxqa: 'bool' = False,
    no_mcqa: 'bool' = False,
    mcqa_version: 'str | None' = None,
    quota: 'str | None' = None,
    mcqa_fallback: 'bool | None' = None,
) -> 'Envelope':
    if max_rows <= 0:
        raise ValidationError("`--max-rows` and `--page-size` must be greater than 0.")
    if cursor and dry_run:
        raise ValidationError("Do not combine `--cursor` with `--dry-run`.")
    if not cursor:
        enforce_read_only_sql(sql, force=force)

    target_project = project or self.config.default_project
    if cursor and self.remote_jobs:
        submission_only_options: list[str] = []
        if cost_check is not None:
            submission_only_options.append("--cost-check")
        if idempotency_key:
            submission_only_options.append("--idempotency-key")
        if wait != 10:
            submission_only_options.append("--wait")
        if force:
            submission_only_options.append("--force")
        if mcqa is not None:
            submission_only_options.append("--mcqa")
        if maxqa:
            submission_only_options.append("--maxqa")
        if no_mcqa:
            submission_only_options.append("--no-mcqa")
        if mcqa_version is not None:
            submission_only_options.append("--mcqa-version")
        if quota is not None:
            submission_only_options.append("--quota")
        if mcqa_fallback is not None:
            submission_only_options.append("--mcqa-fallback/--no-mcqa-fallback")
        if submission_only_options:
            raise ValidationError(
                f"{', '.join(submission_only_options)} only apply to a new "
                "query submission and cannot be combined with --cursor.",
                suggestion=(
                    "Remove the submission-only flags. A cursor always fetches "
                    "the existing job using its persisted execution context."
                ),
            )
    requires_authorization = sql_requires_authorization(sql)
    if requires_authorization and ((retry_on or []) or max_retries):
        raise ValidationError(
            "Automatic retries are not supported for mutating SQL or SQL not proven read-only.",
            suggestion=(
                "Remove --retry-on and --max-retries. Inspect the original "
                "job/result before deciding whether a manual retry is safe."
            ),
        )
    if self.remote_jobs and ((retry_on or []) or max_retries):
        raise ValidationError(
            "Automatic query retries are not supported by resumable remote execution.",
            suggestion=(
                "Submit once, retain the returned job_id, and inspect that job before "
                "deciding whether a manual retry is safe."
            ),
        )
    if idempotency_key and (
        dry_run
        or not self.remote_jobs
    ):
        raise ValidationError(
            "`--idempotency-key` is only applied by asynchronous remote job submission.",
            suggestion=(
                "Use `--wait 0` (or `query submit`) so the key is sent with the "
                "submission, or remove --idempotency-key."
            ),
        )
    offset, session_id = decode_cursor(cursor)

    # A remote cursor must resolve to the original submitted job. Losing
    # local cursor state is never permission to submit the SQL again: that
    # could duplicate cost or side effects while appearing to be a read of
    # the next page.
    if cursor and self.remote_jobs:
        if session_id is None:
            raise ValidationError(
                "The remote cursor does not contain resumable job context.",
                suggestion=(
                    "Use the next_cursor from the latest remote response. If "
                    "its local state was cleared, retain the original job_id "
                    "and use `job result --max-rows <larger-value>`; do not "
                    "rerun the query just to paginate."
                ),
            )
        try:
            session = self._read_only_cache().get_session(session_id)
        except Exception as exc:
            raise ValidationError(
                "The remote pagination context could not be read locally.",
                suggestion=(
                    "Use the original job_id with `job result --max-rows "
                    "<larger-value>`; do not rerun the query."
                ),
            ) from exc
        if not session or not session.get("job_id"):
            raise ValidationError(
                "The remote pagination context no longer exists.",
                suggestion=(
                    "The cache may have been cleared. Use the original job_id "
                    "with `job result --max-rows <larger-value>`; do not rerun "
                    "the query."
                ),
            )
        session_project = str(session.get("project") or "").strip()
        if project is not None and project.strip() != session_project:
            raise ValidationError(
                "The pagination cursor belongs to a different project than --project.",
                suggestion=(
                    f"Use `--project {session_project}` with this cursor, or "
                    "start a new query intentionally."
                ),
            )
        session_sql = session.get("sql")
        if not isinstance(session_sql, str) or not session_sql.strip():
            raise ValidationError(
                "The pagination cursor is missing its original SQL identity.",
                suggestion=(
                    "Use the original job_id with `job result --max-rows "
                    "<larger-value>`; do not rerun the query."
                ),
            )
        if sql != session_sql:
            raise ValidationError(
                "The pagination cursor belongs to different SQL than this request.",
                suggestion=(
                    "Use the exact original SQL with this cursor, or use the "
                    "original job_id with `job result`."
                ),
            )
        resolved = self._resolve_remote_job_id(
            session["job_id"],
            project=session.get("project") or None,
        )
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
                command, resolved, None, error.to_payload(),
                max_rows=max_rows, cursor=cursor,
            )
            self.log(command, envelope.status, envelope.metadata)
            return envelope
        envelope = self._build_query_envelope(
            command=command,
            result=result,
            dry_run=False,
            force=force,
            session_id=session_id,
            external_job_id=resolved.external_job_id,
        )
        self.log(command, envelope.status, envelope.metadata)
        return envelope

    # Resolve execution settings only after a remote cursor continuation
    # has returned. Existing jobs must not become unreadable because the
    # current MCQA defaults drifted or are incomplete.
    execution_settings = self._resolve_mcqa_settings(
        command=command,
        mcqa=mcqa,
        maxqa=maxqa,
        no_mcqa=no_mcqa,
        mcqa_version=mcqa_version,
        quota=quota,
        mcqa_fallback=mcqa_fallback,
    )

    # Remote branch — always submit, then poll up to `wait` seconds
    if self.remote_jobs and not dry_run:
        submitted_execution_settings = execution_settings
        execution_warnings: list[str] = []
        if execution_settings.enabled:
            # PyODPS cannot safely auto-fallback an MCQA v1 query while
            # also returning the submitted interactive instance before it
            # completes.  A resumable job ID is the stronger contract:
            # submit once, poll that exact job, and never hide it on
            # timeout.  Keep the requested mode visible and state the
            # fallback limitation explicitly.
            submitted_execution_settings = _McqaExecutionSettings(
                enabled=True,
                version=execution_settings.version,
                quota_name=execution_settings.quota_name,
                fallback=False,
                requested_mode=execution_settings.requested_mode,
            )
            if execution_settings.fallback:
                execution_warnings.append(
                    "MCQA fallback is disabled for resumable query execution. "
                    "The CLI submitted one trackable MCQA job and will not "
                    "silently create a second offline job."
                )
        job = self._submit_remote_job(
            sql=sql,
            project=target_project,
            cost_check=cost_check,
            idempotency_key=idempotency_key,
            force=force,
            execution_settings=submitted_execution_settings,
        )
        common_warnings = (
            list(job.warnings or []) + execution_warnings
        )
        execution_metadata = {
            "execution_requested": submitted_execution_settings.requested_mode,
            "execution_mode": submitted_execution_settings.requested_mode,
            "mcqa_fallback_enabled": submitted_execution_settings.fallback,
            "mcqa_fallback_used": False,
            "mcqa_quota_name": submitted_execution_settings.quota_name,
        }
        if wait == 0:
            # Return pending envelope immediately, no polling
            envelope = Envelope(
                command=command,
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
                    "wait_seconds": 0,
                    "requested_max_rows": max_rows,
                    "sql_executed": sql,
                    **execution_metadata,
                },
                agent_hints=AgentHints(
                    actions=[
                        action("job.wait", data={"job_id": job.job_id}, metadata={"job_id": job.job_id, "project": job.project, "sql_executed": sql}),
                        action("job.status", data={"job_id": job.job_id}, metadata={"job_id": job.job_id, "project": job.project}),
                        action(
                            "job.result",
                            data={"job_id": job.job_id, "max_rows": max_rows},
                            metadata={"job_id": job.job_id, "project": job.project},
                        ),
                    ],
                    warnings=common_warnings,
                ),
            )
            if idempotency_key:
                envelope.metadata["idempotency_key"] = idempotency_key
            self.log(command, envelope.status, envelope.metadata)
            return envelope
        resolved = self._resolve_remote_job_id(job.job_id, project=job.project)
        # Poll the authoritative outer instance and, for MCQA v1, retain
        # the persisted SQLRT subquery context for status/result routing.
        try:
            job_info = self.backend.wait_job(
                resolved.instance_id,
                project=resolved.project,
                timeout=wait,
                poll_interval=1,
                session_context=resolved.session_context,
            )
        except JobTimeoutError:
            envelope = Envelope(
                command=command,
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
                    "wait_seconds": wait,
                    "requested_max_rows": max_rows,
                    "sql_executed": sql,
                    **execution_metadata,
                },
                agent_hints=AgentHints(
                    actions=[
                        action("job.wait", data={"job_id": job.job_id}, metadata={"job_id": job.job_id, "project": job.project, "sql_executed": sql}),
                        action("job.status", data={"job_id": job.job_id}, metadata={"job_id": job.job_id, "project": job.project}),
                        action(
                            "job.result",
                            data={"job_id": job.job_id, "max_rows": max_rows},
                            metadata={"job_id": job.job_id, "project": job.project},
                        ),
                    ],
                    warnings=common_warnings,
                    insights=[f"Query promoted to async after {wait}s."],
                ),
            )
            if idempotency_key:
                envelope.metadata["idempotency_key"] = idempotency_key
            self.log(command, envelope.status, envelope.metadata)
            return envelope
        except MaxCError as exc:
            error_payload = exc.to_payload()
            error_payload.instance_id = resolved.external_job_id
            envelope = Envelope(
                command=command,
                status="failure",
                data=None,
                error=error_payload,
                metadata={
                    "job_id": resolved.external_job_id,
                    "project": resolved.project,
                    "sql_executed": sql,
                    **execution_metadata,
                },
                agent_hints=AgentHints(
                    actions=[
                        action("job.status", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project, "sql_executed": sql}),
                        action("job.diagnose", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": resolved.project}),
                    ],
                    warnings=common_warnings,
                ),
            )
            if idempotency_key:
                envelope.metadata["idempotency_key"] = idempotency_key
            self.log(command, envelope.status, envelope.metadata)
            return envelope
        # Job ended — check outcome
        if job_info.status in {"failure", "cancelled"}:
            error_msg = job_info.failure_reason or job_info.error_message or f"Job {job_info.status}"
            error_payload = self._query_job_failure_payload(error_msg)
            envelope = Envelope(
                command=command,
                status="failure",
                data={"job_id": resolved.external_job_id},
                metadata={
                    "job_id": resolved.external_job_id,
                    "project": job_info.project,
                    "submitted_at": job_info.submitted_at,
                    "logview": job_info.logview,
                    "sql_executed": sql,
                    **execution_metadata,
                },
                error=error_payload,
                agent_hints=AgentHints(
                    actions=[
                        action("job.diagnose", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": job_info.project, "sql_executed": sql}),
                        action("job.status", data={"job_id": resolved.external_job_id}, metadata={"job_id": resolved.external_job_id, "project": job_info.project}),
                    ],
                    warnings=common_warnings + list(job_info.warnings or []),
                ),
            )
            if idempotency_key:
                envelope.metadata["idempotency_key"] = idempotency_key
            self.log(command, envelope.status, envelope.metadata)
            return envelope
        # status == "success" — fetch rows
        fetch_error = None
        try:
            result = self.backend.fetch_job_result(
                resolved.instance_id,
                project=resolved.project,
                max_rows=max_rows,
                offset=offset,
                session_context=resolved.session_context,
            )
        except MaxCError as exc:
            fetch_error = exc.to_payload()
        except Exception as exc:
            fetch_error = translate_odps_error(exc).to_payload()
        if fetch_error is not None:
            envelope = self._job_result_fetch_failure(
                command, resolved, job_info, fetch_error, max_rows=max_rows,
                metadata={
                    "sql_executed": sql,
                    **execution_metadata,
                },
                warnings=common_warnings,
            )
            if idempotency_key:
                envelope.metadata["idempotency_key"] = idempotency_key
            self.log(command, envelope.status, envelope.metadata)
            return envelope
        result.extra_metadata.update(execution_metadata)
        result.effective_hints = dict(job.effective_hints)
        for warning in common_warnings:
            if warning not in result.warnings:
                result.warnings.append(warning)
        envelope = self._build_query_envelope(
            command=command,
            result=result,
            dry_run=False,
            force=force,
            external_job_id=resolved.external_job_id,
        )
        envelope.metadata.update({
            "job_id": resolved.external_job_id,
            "submitted_at": job_info.submitted_at or envelope.metadata.get("submitted_at") or job.submitted_at,
            "logview": job_info.logview or envelope.metadata.get("logview") or job.logview,
        })
        if idempotency_key:
            envelope.metadata["idempotency_key"] = idempotency_key
        self.log(command, envelope.status, envelope.metadata)
        return envelope

    result = self._execute_query(
        sql=sql,
        project=target_project,
        max_rows=max_rows,
        offset=offset,
        dry_run=dry_run,
        cost_check=cost_check,
        retry_on=retry_on or [],
        max_retries=max_retries,
        strict_cost_check=True,
        force=force,
        execution_settings=execution_settings,
    )

    envelope = self._build_query_envelope(
        command=command,
        result=result,
        dry_run=dry_run,
        force=force,
    )
    if idempotency_key:
        envelope.metadata["idempotency_key"] = idempotency_key

    self.log(command, envelope.status, envelope.metadata)
    return envelope


def query_cost(
    self,
    *,
    sql: 'str',
    project: 'str | None' = None,
    command: 'str' = "query.cost",
    force: 'bool' = False,
) -> 'Envelope':
    enforce_read_only_sql(sql, force=force)
    target_project = project or self.config.default_project
    analysis = self._analyze_query(
        sql=sql,
        project=target_project,
        explain=False,
        force=force,
    )
    envelope = self._build_analysis_envelope(
        command=command,
        sql=sql,
        analysis=analysis,
        force=force,
    )
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def query_validate(self, *, sql: 'str', project: 'str | None' = None) -> 'Envelope':
    target_project = project or self.config.default_project
    if not target_project:
        raise ValidationError("Query validation requires an explicit project or configured default project.")
    data = self.backend.validate_query(sql, project=target_project)
    result = Envelope(
        command="query.validate", status="success", data=data,
        metadata={"project": target_project},
    )
    self.log(result.command, result.status, result.metadata)
    return result


def query_explain(
    self,
    *,
    sql: 'str',
    project: 'str | None' = None,
    command: 'str' = "query.explain",
    force: 'bool' = False,
) -> 'Envelope':
    enforce_read_only_sql(sql, force=force)
    target_project = project or self.config.default_project
    analysis = self._analyze_query(
        sql=sql,
        project=target_project,
        explain=True,
        force=force,
    )
    envelope = self._build_analysis_envelope(
        command=command,
        sql=sql,
        analysis=analysis,
        force=force,
    )
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def _submit_remote_job(
    self,
    *,
    sql: 'str',
    project: 'str',
    cost_check: 'float | None',
    idempotency_key: 'str | None',
    force: 'bool' = False,
    execution_settings: '_McqaExecutionSettings | None' = None,
) -> 'JobInfo':
    if cost_check is not None:
        self._enforce_cost_check(sql=sql, project=project, cost_check=cost_check, force=force)
    job = self.backend.submit_query(
        sql,
        project=project,
        idempotency_key=idempotency_key,
        force=force,
        execution_settings=execution_settings,
    )
    self._persist_remote_job_context(
        job,
        require_composite=self._requires_composite_job_id(execution_settings),
    )
    return job


def _enforce_cost_check(
    self,
    *,
    sql: 'str',
    project: 'str',
    cost_check: 'float',
    force: 'bool',
) -> 'None':
    """Estimate query cost and abort if it exceeds *cost_check* CU.

    Raises:
        CostLimitExceededError: If estimated CU exceeds the threshold.
        FeatureUnavailableError: If the backend doesn't expose
            ``estimate_query_cost``.
    """
    if not hasattr(self.backend, "estimate_query_cost"):
        raise FeatureUnavailableError(
            "The current backend does not provide CU-based cost validation.",
            suggestion="Remove `--cost-check`, or use `--dry-run` to inspect SQLCost metadata.",
        )
    try:
        estimate = self.backend.estimate_query_cost(sql, project=project, force=force)
    except MaxCError:
        raise
    except Exception as exc:
        raise FeatureUnavailableError(
            f"Could not estimate cost for `--cost-check`: {exc}",
            suggestion="Remove `--cost-check` or run `--dry-run` to inspect cost manually.",
        ) from exc
    bytes_scanned = int(estimate.get("estimated_input_size_bytes") or 0)
    estimated_cu = bytes_scanned / _BYTES_PER_CU
    if estimated_cu > cost_check:
        raise CostLimitExceededError(
            (
                f"Estimated query cost {estimated_cu:.2f} CU exceeds "
                f"--cost-check threshold of {cost_check:.2f} CU "
                f"({bytes_scanned:,} bytes scanned, 1 CU ≈ 1 GB)."
            ),
            suggestion=(
                "Tighten the WHERE clause (e.g., add partition filter) or "
                "raise the --cost-check threshold."
            ),
        )


def _execute_query(
    self,
    *,
    sql: 'str',
    project: 'str',
    max_rows: 'int',
    offset: 'int',
    dry_run: 'bool',
    cost_check: 'float | None',
    retry_on: 'list[str]',
    max_retries: 'int',
    strict_cost_check: 'bool',
    timeout: 'int | None' = None,
    force: 'bool' = False,
    execution_settings: '_McqaExecutionSettings | None' = None,
) -> 'QueryResult':
    requires_authorization = sql_requires_authorization(sql)
    if requires_authorization and (retry_on or max_retries):
        raise ValidationError(
            "Automatic retries are not supported for mutating SQL or SQL not proven read-only.",
            suggestion="Remove retry flags and verify the first execution before retrying manually.",
        )

    attempts = 0
    while True:
        try:
            if cost_check is not None and strict_cost_check:
                if not getattr(self.backend, "supports_cost_check", False):
                    raise FeatureUnavailableError(
                        "The current backend does not provide CU-based cost validation.",
                        suggestion="Remove `--cost-check`, or use `--dry-run` to inspect SQLCost metadata.",
                    )
                self._enforce_cost_check(
                    sql=sql, project=project, cost_check=cost_check, force=force,
                )

            result = self.backend.execute_query(
                sql,
                project=project,
                max_rows=max_rows,
                dry_run=dry_run,
                offset=offset,
                timeout=timeout,
                force=force,
                execution_settings=execution_settings,
            )
            return result
        except MaxCError as exc:
            attempts += 1
            can_retry = (
                attempts <= max_retries
                and exc.recoverable
                and exc.error_code in retry_on
            )
            if not can_retry:
                raise


def _query_job_failure_payload(self, message: str) -> ErrorPayload:
    classification = classify_sql_error(message)
    if classification["error_type"] == "schema_not_found":
        return SchemaNotFoundError(
            message,
            suggestion="Check schema name with `maxc meta list-schemas --json`.",
        ).to_payload()
    if classification["error_type"] == "table_not_found":
        return TableNotFoundError(
            message,
            suggestion="Run `maxc catalog table search <keyword> --json` or `maxc catalog table list --json` to find the table.",
        ).to_payload()
    if classification["error_type"] == "column_not_found":
        return ColumnNotFoundError(
            message,
            suggestion="Run `maxc meta describe <table> --json` to inspect available columns.",
        ).to_payload()
    return ErrorPayload(
        code="EXECUTION_FAILED",
        message=message,
        suggestion=None,
        recoverable=False,
    )


def _analyze_query(
    self,
    *,
    sql: 'str',
    project: 'str',
    explain: 'bool',
    force: 'bool' = False,
) -> 'dict[str, Any]':
    if explain:
        return self.backend.explain_query(sql, project=project, force=force)
    return self.backend.estimate_query_cost(sql, project=project, force=force)


def _build_query_envelope(
    self,
    *,
    command: 'str',
    result: 'QueryResult',
    dry_run: 'bool',
    force: 'bool' = False,
    session_id: 'int | None' = None,
    external_job_id: 'str | None' = None,
) -> 'Envelope':
    insights = []
    warnings = list(result.warnings)
    if dry_run:
        insights.append("Dry-run returned estimated cost and SQLCost metadata so you can decide whether to continue.")
    elif result.raw_result is not None:
        insights.append("SHOW returned the original document in the raw_result field.")
    elif result.extra_metadata.get("result_kind") == "statement":
        operation = result.extra_metadata.get("statement_operation")
        subject = f"{operation} statement" if operation else "Statement"
        insights.append(f"{subject} completed successfully and returned no result set.")
    elif not result.rows:
        insights.append("The result set is empty. Check filters, partitions, and table selection.")

    # LIMIT truncation warning
    if result.has_more and not dry_run and not sql_has_limit(result.sql_executed):
        warnings.append(
            f"Results truncated to {result.returned_rows} rows. "
            f"Add LIMIT to your SQL or use --max-rows to adjust."
        )

    # Sensitive field masking
    rows, masked_columns = self._mask_sensitive_rows(result.rows, result.schema)
    if masked_columns:
        warnings.append(f"Sensitive columns masked: {', '.join(masked_columns)}")

    if external_job_id is not None:
        result.job_id = external_job_id
    if result.job_id and self.remote_jobs:
        self._persist_remote_query_result_context(
            result,
            require_composite=self._query_result_uses_composite_job_id(result),
        )
        for warning in result.warnings:
            if warning not in warnings:
                warnings.append(warning)

    # 如果有 job_id 且 has_more，创建或复用 session，生成短 cursor
    next_cursor = None
    if result.has_more and result.returned_rows > 0:
        current_offset = result.extra_metadata.get("current_offset", 0)
        next_offset = current_offset + result.returned_rows
        if result.job_id and self.remote_jobs:
            # 远程 backend: 用 session_id 生成短 cursor
            if session_id is None:
                try:
                    session_id = self.cache.create_session(
                        job_id=result.job_id,
                        project=result.project,
                        sql=result.sql_executed,
                    )
                except Exception:
                    warnings.append(
                        "The remote result succeeded, but the local pagination "
                        "cursor could not be saved. Do not rerun the query solely "
                        "for this local failure; retain the job_id and use `job "
                        "result --max-rows <larger-value> --project "
                        f"{result.project}` if more rows are needed."
                    )
            if session_id is not None:
                next_cursor = encode_cursor(next_offset, session_id=session_id)
        else:
            # Mock backend: 只包含 offset
            next_cursor = encode_cursor(next_offset)

    metadata = {
        "project": result.project,
        "elapsed_ms": result.elapsed_ms,
        "bytes_scanned": result.bytes_scanned,
        "sql_executed": result.sql_executed,
        "tables_used": result.tables_used,
    }
    if result.job_id:
        metadata["job_id"] = result.job_id
    if result.submitted_at:
        metadata["submitted_at"] = result.submitted_at
    if result.completed_at:
        metadata["completed_at"] = result.completed_at
    metadata.update(result.extra_metadata)

    data = {
            "rows": rows,
            "schema": result.schema,
            "total_rows": result.total_rows,
            "returned_rows": result.returned_rows,
            "has_more": result.has_more,
            "next_cursor": next_cursor,
        }
    if result.raw_result is not None:
        data["raw_result"] = result.raw_result

    # Build actions
    qe_actions: list[SuggestedAction] = []
    requires_authorization = sql_requires_authorization(result.sql_executed)
    if result.tables_used and result.extra_metadata.get("result_kind") != "statement":
        qe_actions.append(action("meta.describe", data=data, metadata=metadata))
    if result.has_more and next_cursor:
        qe_actions.append(action("query.paginate", data=data, metadata=metadata))
    elif result.has_more and result.job_id:
        qe_actions.append(action("job.result", data=data, metadata=metadata))
    if dry_run and not requires_authorization:
        qe_actions.append(action("job.submit", data=data, metadata=metadata))
    elif dry_run and requires_authorization:
        warnings.append(
            "No replay action was generated for mutating SQL. A dry-run does not "
            "authorize later execution; rerun the exact statement with `--force` "
            "only after the user confirms that mutation."
        )

    # Add safety block
    if command in {"job.wait", "job.result"}:
        data["safety"] = build_observational_safety_block(command)
    else:
        data["safety"] = build_safety_block(
            force=force,
            sql=result.sql_executed,
            effective_hints=result.effective_hints,
        )

    return Envelope(
        command=command,
        status="success",
        data=data,
        metadata=metadata,
        agent_hints=AgentHints(
            actions=qe_actions,
            warnings=warnings,
            insights=insights,
        ),
    )


def _build_analysis_envelope(
    self,
    *,
    command: 'str',
    sql: 'str',
    analysis: 'dict[str, Any]',
    force: 'bool' = False,
) -> 'Envelope':
    analysis = dict(analysis)
    effective_hints = analysis.pop("_effective_hints", {})
    warnings = list(analysis.get("warnings", []))
    insights = []
    if analysis.get("estimated_input_size_bytes") == 0:
        insights.append("The estimated scan input is 0 bytes. This is often a constant query or a plan that avoids scanning data.")

    metadata = {
        "project": analysis.get("project"),
        "sql_executed": sql.rstrip(";"),
    }
    if analysis.get("elapsed_ms") is not None:
        metadata["elapsed_ms"] = analysis["elapsed_ms"]

    # Build actions
    ae_actions: list[SuggestedAction] = []
    requires_authorization = sql_requires_authorization(sql)
    if not requires_authorization:
        if command == "query.cost":
            ae_actions.append(action("query.explain", data=analysis, metadata=metadata))
        ae_actions.append(action("query", data=analysis, metadata=metadata))
    else:
        warnings.append(
            "No replay action was generated for mutating SQL. Cost or plan analysis "
            "does not authorize later execution; rerun the exact statement with "
            "`--force` only after the user confirms that mutation."
        )
    if analysis.get("tables_used"):
        ae_actions.append(action("meta.describe", data=analysis, metadata=metadata))

    # Add safety block
    analysis["safety"] = build_safety_block(
        force=force,
        sql=sql,
        effective_hints=effective_hints,
    )

    return Envelope(
        command=command,
        status="success",
        data=analysis,
        metadata=metadata,
        agent_hints=AgentHints(
            actions=ae_actions,
            warnings=warnings,
            insights=insights,
        ),
    )


def _query_result_payload(self, result: 'QueryResult') -> 'dict[str, Any]':
    envelope = self._build_query_envelope(
        command="query",
        result=result,
        dry_run=False,
    )
    return envelope.to_dict(normalize=False)
