import os
import sys
from pathlib import Path
from typing import Any, Callable

from .config import (
    default_global_config_path,
    load_config,
)
from .exceptions import (
    FeatureUnavailableError,
)
from .models import (
    Envelope,
)
from .state.audit import AuditLogger
from .state.cache import LocalCache
from .state.jobs import JobStore
from .workflows import authentication as authentication_workflow
from .workflows import dataworks as dataworks_workflow
from .workflows import discovery as discovery_workflow
from .workflows import job_context as job_context_workflow
from .workflows import jobs as jobs_workflow
from .workflows import knowledge as knowledge_workflow
from .workflows import metadata as metadata_workflow
from .workflows import metadata_cache as metadata_cache_workflow
from .workflows import resources as resources_workflow
from .workflows import semantic_metadata as semantic_metadata_workflow
from .workflows import session as session_workflow
from .workflows import skills as skills_workflow
from .workflows import sql as sql_workflow
from .workflows import transfers as transfers_workflow
from .workflows import udf_publication
from .workflows.masking import mask_rows
from .workflows.skills import render_skill_template as render_skill_template


def OdpsBackend(*args: Any, **kwargs: Any) -> Any:
    """Construct the remote backend without importing PyODPS for local commands."""
    from .bootstrap import OdpsBackend as Backend

    return Backend(*args, **kwargs)


class _LazyLocalCache:
    """Proxy that preserves backend cache support without startup writes."""

    def __init__(self, factory: 'Callable[[], LocalCache]') -> 'None':
        self._factory = factory

    def __getattr__(self, name: 'str') -> 'Any':
        return getattr(self._factory(), name)


class MaxCApp:
    """Assemble one CLI invocation and bind its operations to the shared state."""
    def __init__(
        self,
        *,
        cwd: 'Path',
        config_path: 'Path | None' = None,
        load_backend: 'bool' = True,
        project_override: 'str | None' = None,
        require_project: bool = True,
    ) -> 'None':
        self.cwd = cwd
        self.config = load_config(cwd, config_path)
        # Request-level routing must be applied before backend authentication
        # validates the connection. It is never persisted as a login default.
        if project_override:
            self.config.command_project = project_override
            self.config.default_project = project_override
        self._cache: LocalCache | None = None
        # Credential/catalog providers may need the cache later, but ordinary
        # authenticated commands must not create or migrate SQLite merely by
        # constructing their backend. The proxy materializes LocalCache only
        # when a provider actually reads or writes it.
        self._lazy_cache = _LazyLocalCache(lambda: self.cache)
        self.backend = (
            self._create_backend(self.config, cache=self._lazy_cache, require_project=require_project)
            if load_backend
            else None
        )
        self.remote_jobs = getattr(self.backend, "supports_remote_jobs", False) if self.backend else False
        self.jobs: JobStore | None = None
        self._audit: AuditLogger | None = None
        self._audit_invocation_id: str | None = None
        self._audit_path = self.config.agent.audit_log or self.config.state_dir / "audit.log"

    def _mask_sensitive_rows(
        self,
        rows: 'list[dict[str, Any]]',
        schema: 'list[dict[str, Any]]',
    ) -> 'tuple[list[dict[str, Any]], list[str]]':
        """Apply the configured masking policy to any row-bearing output."""
        if not self.config.masking_enabled or not rows:
            return rows, []
        return mask_rows(
            rows,
            schema,
            extra_sensitive_columns=self.config.sensitive_columns or None,
        )

    @property
    def cache(self) -> 'LocalCache':
        if self._cache is None:
            self._cache = LocalCache(self.config.cache_dir)
        return self._cache

    def _read_only_cache(self) -> 'LocalCache':
        """Return a non-creating, non-migrating view of the local cache."""
        return LocalCache(self.config.cache_dir, read_only=True)

    def _ensure_job_store(self) -> 'JobStore':
        if self.jobs is None:
            self.jobs = JobStore(self.config.state_dir)
        return self.jobs

    def feature_unavailable(self, command: 'str', message: 'str') -> 'Envelope':
        raise FeatureUnavailableError(
            message,
            suggestion="Run `maxc --help` to inspect the currently supported commands.",
        )

    def log(
        self,
        command: 'str',
        status: 'str',
        metadata: 'dict[str, Any] | None' = None,
        *,
        error: 'dict[str, Any] | None' = None,
    ) -> 'None':
        try:
            if self._audit_invocation_id is None:
                self._audit_invocation_id = os.urandom(16).hex()
            if self._audit is None:
                default_state_dir = default_global_config_path().parent / "state"
                self._audit = AuditLogger(
                    self._audit_path,
                    secure_parent=(
                        self._audit_path.parent.resolve()
                        == default_state_dir.resolve()
                    ),
                )
            self._audit.log(
                {
                    "invocation_id": self._audit_invocation_id,
                    "command": command,
                    "status": status,
                    "metadata": metadata or {},
                    "error": error,
                }
            )
        except Exception:
            # Audit is best-effort enrichment. Serialization, permissions, or
            # an unsafe local path must never rewrite a completed command.
            return

    @staticmethod
    def _create_backend(*args, **kwargs):
        return OdpsBackend(*args, **kwargs)

    # Job context
    _persist_remote_session_context = job_context_workflow._persist_remote_session_context
    _build_remote_session_context = staticmethod(job_context_workflow._build_remote_session_context)
    _persist_remote_job_context = job_context_workflow._persist_remote_job_context
    _persist_remote_query_result_context = job_context_workflow._persist_remote_query_result_context
    _requires_composite_job_id = job_context_workflow._requires_composite_job_id
    _query_result_uses_composite_job_id = job_context_workflow._query_result_uses_composite_job_id
    _remote_job_record = job_context_workflow._remote_job_record
    _remote_job_context = job_context_workflow._remote_job_context
    _session_context_from_record = job_context_workflow._session_context_from_record
    _resolve_remote_job_id = job_context_workflow._resolve_remote_job_id

    # Authentication
    _whoami_validation_failed_envelope = authentication_workflow._whoami_validation_failed_envelope
    _auth_settings_from_config = authentication_workflow._auth_settings_from_config
    _find_shadowing_sources = authentication_workflow._find_shadowing_sources
    _validate_auth_config_shape = authentication_workflow._validate_auth_config_shape
    _auth_action_prefix = staticmethod(authentication_workflow._auth_action_prefix)
    _project_selection_actions = staticmethod(authentication_workflow._project_selection_actions)
    auth_login = authentication_workflow.auth_login
    auth_login_oauth = authentication_workflow.auth_login_oauth
    auth_login_proxy = authentication_workflow.auth_login_proxy
    auth_login_external = authentication_workflow.auth_login_external
    auth_logout = authentication_workflow.auth_logout
    auth_whoami = authentication_workflow.auth_whoami
    auth_can_i = authentication_workflow.auth_can_i
    _validate_auth_config = authentication_workflow._validate_auth_config
    _unauthenticated_whoami_envelope = authentication_workflow._unauthenticated_whoami_envelope
    _resolve_project_via_picker = authentication_workflow._resolve_project_via_picker
    _resolve_login_value = authentication_workflow._resolve_login_value
    _prompt_text = authentication_workflow._prompt_text

    # Metadata
    _cache_age_seconds = metadata_workflow._cache_age_seconds
    _cache_metadata = metadata_workflow._cache_metadata
    meta_list_functions = metadata_workflow.meta_list_functions
    meta_publish_function = udf_publication.publish_function
    meta_describe_function = metadata_workflow.meta_describe_function
    meta_list_tables = metadata_workflow.meta_list_tables
    _resolve_table_scope = metadata_workflow._resolve_table_scope
    meta_describe = metadata_workflow.meta_describe
    meta_describe_batch = metadata_workflow.meta_describe_batch
    _metadata_batch_envelope = metadata_workflow._metadata_batch_envelope
    meta_search = metadata_workflow.meta_search
    meta_search_columns = metadata_workflow.meta_search_columns
    _search_in_cache = metadata_workflow._search_in_cache
    _search_columns_in_cache = metadata_workflow._search_columns_in_cache
    _normalize_table_matches = metadata_workflow._normalize_table_matches
    meta_partition = metadata_workflow.meta_partition
    meta_latest_partition = metadata_workflow.meta_latest_partition
    dataworks_read = dataworks_workflow.dataworks_read
    table_lineage = dataworks_workflow.table_lineage
    table_outputs = dataworks_workflow.table_outputs
    meta_freshness = metadata_workflow.meta_freshness
    meta_freshness_batch = metadata_workflow.meta_freshness_batch
    meta_partitions = metadata_workflow.meta_partitions
    meta_list_projects = metadata_workflow.meta_list_projects
    meta_list_schemas = metadata_workflow.meta_list_schemas
    _metadata_collection = staticmethod(metadata_workflow._metadata_collection)
    _table_payload = metadata_workflow._table_payload

    # Sql
    _resolve_mcqa_settings = sql_workflow._resolve_mcqa_settings
    query = sql_workflow.query
    query_cost = sql_workflow.query_cost
    query_validate = sql_workflow.query_validate
    query_explain = sql_workflow.query_explain
    _submit_remote_job = sql_workflow._submit_remote_job
    _enforce_cost_check = sql_workflow._enforce_cost_check
    _execute_query = sql_workflow._execute_query
    _query_job_failure_payload = sql_workflow._query_job_failure_payload
    _analyze_query = sql_workflow._analyze_query
    _build_query_envelope = sql_workflow._build_query_envelope
    _build_analysis_envelope = sql_workflow._build_analysis_envelope
    _query_result_payload = sql_workflow._query_result_payload

    # Jobs
    submit_job = jobs_workflow.submit_job
    job_status = jobs_workflow.job_status
    job_wait = jobs_workflow.job_wait
    job_result = jobs_workflow.job_result
    _job_result_fetch_failure = jobs_workflow._job_result_fetch_failure
    _bound_job_result_cursor = jobs_workflow._bound_job_result_cursor
    cancel_job = jobs_workflow.cancel_job
    job_inspect = jobs_workflow.job_inspect
    job_diagnose = jobs_workflow.job_diagnose
    job_diagnose_stream = jobs_workflow.job_diagnose_stream
    job_diagnose_request = jobs_workflow.job_diagnose_request
    job_rules = jobs_workflow.job_rules
    _gateway_job_diagnosis = jobs_workflow._gateway_job_diagnosis
    list_jobs = jobs_workflow.list_jobs
    job_logview_attachment = jobs_workflow.job_logview_attachment
    job_logview_detail_attachment = jobs_workflow.job_logview_detail_attachment
    _job_info_envelope = jobs_workflow._job_info_envelope
    _local_job_info = jobs_workflow._local_job_info
    _job_events = jobs_workflow._job_events
    _remote_job_events = jobs_workflow._remote_job_events

    # Semantic metadata
    _resolve_semantic_table_scope = semantic_metadata_workflow._resolve_semantic_table_scope
    _resolve_semantic_collection_scope = semantic_metadata_workflow._resolve_semantic_collection_scope
    semantic_manage = semantic_metadata_workflow.semantic_manage
    semantic_set = semantic_metadata_workflow.semantic_set
    semantic_get = semantic_metadata_workflow.semantic_get
    semantic_clear = semantic_metadata_workflow.semantic_clear
    semantic_list_missing = semantic_metadata_workflow.semantic_list_missing

    # Metadata cache
    cache_build = metadata_cache_workflow.cache_build
    _build_cache_sync = metadata_cache_workflow._build_cache_sync
    cache_build_status = metadata_cache_workflow.cache_build_status
    cache_status = metadata_cache_workflow.cache_status
    cache_clear = metadata_cache_workflow.cache_clear

    # Resources
    ops_read = resources_workflow.ops_read
    ops_write = resources_workflow.ops_write
    tenant_settings = resources_workflow.tenant_settings
    native_create = resources_workflow.native_create
    native_security = resources_workflow.native_security
    native_project = resources_workflow.native_project

    # Knowledge
    _mcp_client = knowledge_workflow._mcp_client
    _kb_structured = staticmethod(knowledge_workflow._kb_structured)
    _kb_payload = staticmethod(knowledge_workflow._kb_payload)
    kb_ask = knowledge_workflow.kb_ask
    kb_search = knowledge_workflow.kb_search
    _kb_warnings = staticmethod(knowledge_workflow._kb_warnings)
    _kb_envelope = knowledge_workflow._kb_envelope
    _call_kb_tool = knowledge_workflow._call_kb_tool

    # Session
    session_set = session_workflow.session_set
    session_unset = session_workflow.session_unset
    session_show = session_workflow.session_show

    # Transfers
    data_sample = transfers_workflow.data_sample
    data_profile = transfers_workflow.data_profile
    data_upload = transfers_workflow.data_upload
    data_download = transfers_workflow.data_download

    # Discovery
    agent_context = discovery_workflow.agent_context
    agent_doctor = discovery_workflow.agent_doctor

    # Skills
    agent_skill = skills_workflow.agent_skill
    _resolve_skill_target = skills_workflow._resolve_skill_target
    _locate_skills_source = skills_workflow._locate_skills_source
    _render_skill_into = skills_workflow._render_skill_into
    _cleanup_legacy_skill_dir = skills_workflow._cleanup_legacy_skill_dir
    skill_install = skills_workflow.skill_install
    skill_update = skills_workflow.skill_update
    skill_uninstall = skills_workflow.skill_uninstall
    skill_list = skills_workflow.skill_list
    skill_diff = skills_workflow.skill_diff
    skill_path = skills_workflow.skill_path


def read_stdin() -> 'str':
    return sys.stdin.read()
