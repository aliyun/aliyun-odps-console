"""Manifest command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, Any

from ..commands.contracts import _manifest_condition, _manifest_effect
from ..commands.job import _diagnosis_effects
from ..commands.layout import COMMAND_NAMES
from ..commands.policy import _AUTO_LOGIN_EXEMPT_COMMANDS
from ..commands.quota import _DETAIL_READS
from ..commands.registry import _is_sensitive_arg_flag
from ..commands.resource import _NATIVE_CREATE_TARGETS
from ..commands.write_options import api_selectors
from ..contracts.native_operations import PROJECT_OPERATIONS, SECURITY_OPERATIONS
from ..contracts.resource_writes import OPS_WRITES, ops_write_schemas
from ..presentation.results import _RECORD_FORMAT_COMMANDS
from ..runtime.invocation import current_cli_entry_point

if TYPE_CHECKING:
    pass


_MANIFEST_LOCAL_NO_AUTH_COMMANDS = frozenset({
    "agent.context",
    "agent.skill",
    "agent.skill.diff",
    "agent.skill.install",
    "agent.skill.list",
    "agent.skill.path",
    "agent.skill.uninstall",
    "agent.skill.update",
    "auth.logout",
    "meta.cache.clear",
    "meta.cache.status",
    "meta.vector-index-plan",
    "meta.semantic.clear",
    "meta.semantic.get",
    "meta.semantic.list-missing",
    "meta.semantic.set",
    "session.set",
    "session.show",
    "session.unset",
})


_MANIFEST_CONDITIONAL_NETWORK_COMMANDS = frozenset({
    "agent.doctor",
    "auth.login",
    "auth.login-external",
    "auth.login-proxy",
    "auth.whoami",
})


_MANIFEST_JOB_FOLLOWUP_COMMANDS = frozenset({
    "job.cancel",
    "job.diagnose",
    "job.task-detail",
    "job.task-summary",
    "job.workers",
    "job.worker-log",
    "job.result",
    "job.status",
    "job.wait",
})





_MANIFEST_CONFIRMED_NO_AUDIT_COMMANDS = frozenset({
    "agent.context",
    "agent.manifest",
    "meta.vector-index-plan",
})


def _manifest_requirements(command: str) -> dict[str, Any]:
    if command == "auth.login":
        return {
            "network": {
                "mode": "conditional",
                "rules": [
                    {
                        "when": {
                            "all": [
                                _manifest_condition("oauth", equals=True),
                                _manifest_condition(
                                    "oauth_continuation",
                                    present=False,
                                ),
                            ]
                        },
                        "mode": "required",
                        "reason": "A new OAuth authorization and STS exchange use network APIs.",
                    },
                    {
                        "when": {"all": [
                            _manifest_condition("reuse_auth", equals=True),
                            {"runtime": "active_provider_is_oauth_and_cached_sts_expiring"},
                        ]},
                        "mode": "required",
                        "reason": "Reusing saved OAuth may refresh temporary credentials without browser authorization.",
                    },
                    {
                        "when": _manifest_condition("no_validate", equals=False),
                        "mode": "required",
                        "reason": "The saved identity is remotely validated by default.",
                    },
                    {
                        "when": {"runtime": "project_picker_needs_catalog"},
                        "mode": "required",
                        "reason": "Project discovery uses the Catalog API.",
                    },
                ],
            },
            "credentials": {
                "mode": "candidate",
                "sources": [
                    "oauth",
                    "arguments",
                    "environment",
                    "existing_config",
                    "owner_only_continuation",
                ],
            },
        }
    if command == "auth.login-proxy":
        return {
            "network": {"mode": "conditional", "rules": [{
                "when": _manifest_condition("no_validate", equals=False),
                "mode": "required", "reason": "Verify the identity injected by the egress."}]},
            "credentials": {"mode": "none", "sources": []},
        }
    if command == "auth.login-external":
        return {
            "network": {
                "mode": "conditional",
                "rules": [
                    {
                        "when": _manifest_condition("no_validate", equals=False),
                        "mode": "required",
                        "reason": "External credentials are remotely validated by default.",
                    }
                ],
            },
            "credentials": {
                "mode": "candidate",
                "sources": ["external_process"],
            },
        }
    if command == "auth.whoami":
        return {
            "network": {
                "mode": "conditional",
                "rules": [
                    {
                        "when": {"runtime": "complete_auth_candidate_exists"},
                        "mode": "required",
                        "reason": "Validates the configured identity and may refresh OAuth credentials.",
                    }
                ],
            },
            "credentials": {"mode": "optional"},
        }
    if command == "agent.doctor":
        return {
            "network": {
                "mode": "conditional",
                "rules": [
                    {
                        "when": {
                            "all": [
                                _manifest_condition("online", equals=True),
                                {"runtime": "complete_auth_candidate_exists"},
                            ]
                        },
                        "mode": "required",
                        "reason": "--online validates a complete configured identity against MaxCompute.",
                    }
                ],
            },
            "credentials": {
                "mode": "optional",
                "rules": [
                    {
                        "when": {
                            "all": [
                                _manifest_condition("online", equals=True),
                                {"runtime": "complete_auth_candidate_exists"},
                            ]
                        },
                        "mode": "required",
                    }
                ],
            },
        }
    if command == "agent.manifest":
        return {
            "network": {"mode": "conditional", "rules": [{
                "when": {"runtime": "mcp_schema_refresh_needed_with_credentials"},
                "mode": "optional",
                "reason": "Refresh MCP input schemas on cache miss or expiry. Offline fallback is available.",
            }]},
            "credentials": {"mode": "optional"},
        }
    if command in _MANIFEST_LOCAL_NO_AUTH_COMMANDS:
        return {
            "network": {"mode": "none", "rules": []},
            "credentials": {"mode": "none"},
        }
    if command.startswith("knowledge."):
        # The remote knowledge service mints a bearer, and a second network hop most
        # commands do not make: CatalogAPI for the token plus the MCP endpoint.
        return {
            "network": {
                "mode": "required",
                "rules": [{
                    "when": {"runtime": "mcp_enabled_in_config"},
                    "mode": "required",
                    "reason": (
                        "Requires `mcp.enabled: true`. Contacts CatalogAPI to mint a "
                        "short-lived bearer, then the regional MCP endpoint."
                    ),
                }],
            },
            "credentials": {"mode": "required"},
        }
    if command == "job.diagnose":
        return {
            "network": {"mode": "required", "rules": [
                {"when": _manifest_condition(option, **predicate), "mode": "required",
                 "reason": "Uses the selected native or Gateway diagnostic source."}
                for option, predicate in (("stream", {"equals": True}), ("stdin", {"equals": True}),
                                          ("file", {"present": True}))
            ]},
            "credentials": {
                "mode": "required",
                "note": "Native diagnostics use the configured MaxCompute region. Gateway requests use a regional bearer.",
            },
        }
    return {
        "network": {"mode": "required", "rules": []},
        "credentials": {"mode": "required"},
    }


def _manifest_effects(command: str, declared_effects: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    if command == "job.diagnose" and declared_effects is None:
        declared_effects = _diagnosis_effects()
    if command in OPS_WRITES:
        target = _NATIVE_CREATE_TARGETS.get(command)
        native = target or command in PROJECT_OPERATIONS
        selectors = ["request_json", "request_file"]
        if native:
            selectors.extend(api_selectors(command))
        typed_request = {"any": [_manifest_condition(name, present=True) for name in selectors]}
        effects = [_manifest_effect("remote", "data_mutation", OPS_WRITES[command].action,
                                    when=typed_request if native else None,
                                    agent_allowed=False, confirmation="exact target and request")]
        if native:
            effects.append(_manifest_effect(
                "remote", "create" if target else "data_mutation",
                f"odps_{target}" if target else "odps_project_metadata",
                when={"all": [_manifest_condition(name, present=False) for name in selectors]},
                agent_allowed=False, confirmation="exact target and arguments",
            ))
        return effects
    if command in PROJECT_OPERATIONS:
        effect, _ = PROJECT_OPERATIONS[command]
        return [_manifest_effect("remote", effect, "odps_project_metadata", agent_allowed=effect == "read",
                                 confirmation=None if effect == "read" else "exact project and field value")]
    if command in SECURITY_OPERATIONS:
        target, writes, _ = SECURITY_OPERATIONS[command]
        return [_manifest_effect("remote", "data_mutation" if writes else "read", f"odps_{target}",
                                 agent_allowed=not writes, confirmation="exact project and target" if writes else None)]
    if command == "job.logview-save":
        return [_manifest_effect("remote", "read", "maxcompute_logview_attachment"),
                _manifest_effect("local", "create", "logview_attachment")]
    if command in _DETAIL_READS or command in {"schedule.list", "schedule.get", "schedule.runs"}:
        target = ("maxagent_schedule_configuration" if command.startswith("schedule.")
                  else "maxcompute_quota_plans_and_schedule")
        return [_manifest_effect("remote", "read", target)]
    source_reads = {
        "job.list": "maxcompute_jobs",
        "job.anomaly.list": "maxcompute_job_anomalies",
        "job.count": "maxcompute_job_status_counts",
        "job.top": "maxcompute_ranked_jobs",
        "job.snapshot": "maxcompute_job_resource_snapshots",
        "job.evidence": "maxcompute_stored_job_evidence",
        "quota.list": "maxcompute_quota_inventory",
        "quota.get": "maxcompute_compute_quota",
        "job.quota-usage": "maxcompute_job_quota_usage",
        "job.compare": "maxcompute_job_comparison",
        "quota.distribution": "maxcompute_quota_distribution",
        "job.metrics": "maxcompute_observation_metrics",
        "quota.metrics": "maxcompute_observation_metrics",
        "data.tunnel.metrics": "maxcompute_observation_metrics",
        "data.tunnel.detail": "maxcompute_tunnel_detail",
        "auth.grants": "maxcompute_current_principal_grants",
        "auth.check-table-acl": "maxcompute_table_select_acl",
        "auth.table-grants": "maxcompute_table_grants",
        "auth.project-audit": "maxcompute_project_audit_inventory",
        "auth.role-policy": "maxcompute_project_role_policy",
        "auth.trusted-projects": "maxcompute_trusted_projects",
        "auth.audit-details": "maxcompute_tenant_and_project_audit",
        "auth.user-permissions": "maxcompute_tenant_and_project_audit",
        "meta.project.users": "maxcompute_project_users",
        "meta.project.user": "maxcompute_project_users",
        "meta.catalog": "maxcompute_resource_and_package_catalog",
        "meta.project.controls": "maxcompute_project_control_configuration",
        "meta.environment": "maxcompute_network_and_image_configuration",
        "meta.resilience": "maxcompute_replication_and_recovery_configuration",
        "meta.tenant-binding": "maxcompute_tenant_binding_configuration",
        "job.tuning": "maxcompute_sql_ai_tuning",
        "billing.estimate": "maxcompute_list_price_estimate",
        "billing.daily-summary": "maxcompute_daily_cost_summary",
        "billing.actual": "bss_billing",
        "billing.metering": "maxcompute_usage_metering",
        "storage.usage": "maxcompute_storage_snapshot",
        "storage.details": "maxcompute_storage_details",
        "storage.trend": "maxcompute_storage_metrics",
        "storage.recommendations": "maxcompute_storage_recommendations",
        "storage.auto-cluster.list": "maxcompute_auto_cluster_inventory",
        "storage.auto-cluster.recommendations": "maxcompute_auto_cluster_recommendations",
        "storage.auto-cluster.details": "maxcompute_auto_cluster_details",
        "storage.mv.list": "maxcompute_materialized_view_observations",
        "storage.mv.recommendations": "maxcompute_materialized_view_recommendations",
        "storage.mv.recommendation-utility": "maxcompute_materialized_view_estimated_utility",
        "storage.mv.details": "maxcompute_materialized_view_details",
        "job.periodic-task.list": "maxcompute_periodic_tasks",
        "job.periodic-task.get": "maxcompute_periodic_task",
        "job.periodic-task.runs": "maxcompute_periodic_task_runs",
    }
    if command in source_reads:
        effects = [
            *(declared_effects or [_manifest_effect("remote", "read", source_reads[command])]),
            _manifest_effect("local", "read", "bounded_json_request", when=_manifest_condition("file", present=True)),
        ]
        return _with_manifest_audit_effect(command, effects)
    if command.startswith("semantic."):
        operation = command.split(".", 1)[1]
        effects = [_manifest_effect("remote", "read", "data_scan" if operation == "suggestions.status" else "semantic_package")]
        if operation in {"create", "apply", "publish", "delete"}:
            effects.append(_manifest_effect("remote", "data_mutation", "semantic_package",
                when=_manifest_condition("yes", equals=True), confirmation="--yes with exact target/version; apply also requires --plan-digest"))
        if operation in {"suggestions.generate", "suggestions.apply"}:
            target = "data_scan" if operation == "suggestions.generate" else "semantic_package"
            effects.append(_manifest_effect(
                "remote", "data_mutation", target, when=_manifest_condition("yes", equals=True),
                confirmation="--yes with the exact selected DataScan action or suggestion revisions",
            ))
        if operation in {"create", "diff", "apply"}:
            effects.append(_manifest_effect("local", "read", "semantic_json_file", when=_manifest_condition("file", present=True)))
        if operation in {"export"}:
            effects.append(_manifest_effect("local", "create", "semantic_json_file", when=_manifest_condition("overwrite", equals=False)))
            effects.append(_manifest_effect("local", "replace", "semantic_json_file", when=_manifest_condition("overwrite", equals=True), confirmation="--overwrite"))
        return _with_manifest_audit_effect(command, effects)
    output_preflight_effects = [
        _manifest_effect(
            "local",
            "create",
            "output_parent_directories",
            when=_manifest_condition("output", present=True),
            note=(
                "Missing parent directories are created before remote work so an "
                "unwritable publication target fails early. They can remain when "
                "the command is pending or fails after preflight."
            ),
        ),
        _manifest_effect(
            "local",
            "create",
            "output_preflight_probe",
            when=_manifest_condition("output", present=True),
            note="A temporary file verifies that the output directory is writable.",
        ),
        _manifest_effect(
            "local",
            "delete",
            "output_preflight_probe",
            when=_manifest_condition("output", present=True),
            note="The CLI removes its temporary output preflight file before remote work.",
        ),
    ]
    job_followup_effects = [
        _manifest_effect(
            "local",
            "create_or_open",
            "job_state_lock",
            note=(
                "Job follow-up resolution takes a local shared lock; the lock "
                "file may be created on its first read."
            ),
        ),
        _manifest_effect(
            "local",
            "read",
            "job_followup_context",
            note=(
                "An explicit --project lets remote follow-up continue when optional "
                "local routing context is unavailable."
            ),
        ),
    ]
    effects_by_command: dict[str, list[dict[str, Any]]] = {
        "meta.list-functions": [_manifest_effect("remote", "read", "maxcompute_function_catalog")],
        "meta.describe-function": [_manifest_effect("remote", "read", "maxcompute_function_metadata")],
        "agent.context": [
            _manifest_effect("local", "read", "config_and_runtime_readiness"),
        ],
        "agent.doctor": [
            _manifest_effect("local", "read", "runtime_readiness"),
            _manifest_effect(
                "remote",
                "read",
                "maxcompute_identity",
                when={
                    "all": [
                        _manifest_condition("online", equals=True),
                        {"runtime": "complete_auth_candidate_exists"},
                    ]
                },
            ),
            _manifest_effect(
                "local",
                "append",
                "audit_log",
                when=_manifest_condition("online", equals=True),
                best_effort=True,
            ),
        ],
        "agent.manifest": [
            _manifest_effect("local", "read", "live_parser_tree"),
            _manifest_effect("remote", "authenticate", "catalog_mcp_access_token",
                             when={"runtime": "mcp_schema_refresh_needed_with_credentials"}, best_effort=True),
            _manifest_effect("remote", "read", "mcp_tools_list",
                             when={"runtime": "mcp_schema_refresh_needed_with_credentials"}, best_effort=True),
            _manifest_effect("local", "cache", "mcp_input_schemas",
                             when={"runtime": "mcp_schema_refresh_succeeded"}, best_effort=True),
        ],
        "agent.skill": [
            _manifest_effect("local", "read", "bundled_skill"),
        ],
        "agent.skill.path": [
            _manifest_effect("local", "read", "installed_skill_path"),
        ],
        "agent.skill.list": [
            _manifest_effect("local", "read", "installed_skills"),
        ],
        "agent.skill.diff": [
            _manifest_effect("local", "read", "installed_and_bundled_skill"),
        ],
        "agent.skill.install": [
            _manifest_effect("local", "create_or_replace", "agent_skill_files"),
        ],
        "agent.skill.update": [
            _manifest_effect("local", "replace", "agent_skill_files"),
        ],
        "agent.skill.uninstall": [
            _manifest_effect(
                "local",
                "delete",
                "agent_skill_files",
                when=_manifest_condition("force", equals=True),
                confirmation="--force and a MaxC installation marker in the exact target directory",
            ),
        ],
        "auth.login": [
            _manifest_effect(
                "remote",
                "authenticate",
                "oauth_catalog_and_maxcompute",
                when={"runtime": "oauth_or_catalog_or_remote_validation"},
            ),
            _manifest_effect(
                "local",
                "create_or_replace",
                "auth_config",
                when={"runtime": "login_succeeds"},
                note="--reuse-auth preserves the existing identity and writes connection fields only.",
            ),
            _manifest_effect(
                "local",
                "create",
                "owner_only_access_key_continuation",
                when={"all": [
                    {"runtime": "access_key_project_selection_pending"},
                    _manifest_condition("reuse_auth", equals=False),
                ]},
            ),
            _manifest_effect(
                "local",
                "create",
                "owner_only_oauth_continuation",
                when={"runtime": "oauth_project_selection_pending"},
            ),
            _manifest_effect(
                "local",
                "delete",
                "owner_only_auth_continuation",
                when={"runtime": "continuation_resume_claimed"},
                note=(
                    "AccessKey and OAuth continuation bearer state is single-use; "
                    "a resume atomically claims it before completing login."
                ),
            ),
        ],
        "auth.login-proxy": [
            _manifest_effect("remote", "authenticate", "maxcompute_identity",
                             when=_manifest_condition("no_validate", equals=False)),
            _manifest_effect("local", "create_or_replace", "auth_config",
                             when={"runtime": "login_succeeds"}),
        ],
        "auth.login-external": [
            _manifest_effect(
                "local",
                "execute_process",
                "credential_helper",
                when=_manifest_condition("no_validate", equals=False),
            ),
            _manifest_effect(
                "remote",
                "authenticate",
                "maxcompute_identity",
                when=_manifest_condition("no_validate", equals=False),
            ),
            _manifest_effect(
                "local",
                "create_or_replace",
                "auth_config",
                when={"runtime": "login_succeeds"},
            ),
            _manifest_effect(
                "local",
                "create_or_open",
                "metadata_cache",
                when={"runtime": "login_succeeds"},
                best_effort=True,
                note="Cache-readiness metadata is best-effort enrichment after config commit.",
            ),
        ],
        "auth.logout": [
            _manifest_effect(
                "local",
                "delete_fields",
                "auth_config",
                when={"runtime": "target_config_contains_auth"},
                confirmation="explicit_command",
            ),
            _manifest_effect(
                "local",
                "delete",
                "external_credential_cache_entries",
                best_effort=True,
                confirmation="explicit_command",
            ),
            _manifest_effect(
                "local",
                "delete",
                "auth_continuations_for_target_and_expired_entries",
                best_effort=True,
                confirmation="explicit_command",
            ),
            _manifest_effect(
                "local",
                "create_or_open",
                "metadata_cache",
                best_effort=True,
                note="Opening the credential cache may create its owner-only SQLite file.",
            ),
        ],
        "auth.whoami": [
            _manifest_effect(
                "remote",
                "read",
                "maxcompute_identity",
                when={"runtime": "complete_auth_candidate_exists"},
            ),
            _manifest_effect(
                "local",
                "create_or_replace",
                "external_credential_cache",
                when={
                    "all": [
                        {"runtime": "active_provider_is_external_or_ncs"},
                        {"runtime": "helper_returns_expiring_credentials"},
                    ]
                },
                best_effort=True,
            ),
            _manifest_effect(
                "local",
                "replace",
                "oauth_auth_config",
                when={
                    "all": [
                        {"runtime": "active_provider_is_oauth"},
                        {"runtime": "cached_sts_missing_or_expiring"},
                        {"runtime": "refresh_binding_is_still_current"},
                    ]
                },
            ),
        ],
        "meta.cache.build": [
            _manifest_effect("remote", "read", "maxcompute_metadata"),
            _manifest_effect("local", "replace", "metadata_cache"),
        ],
        "meta.cache.status": [
            _manifest_effect("local", "read", "metadata_cache", when=_manifest_condition("build_id", present=False)),
            _manifest_effect("local", "read", "metadata_cache_build_state", when=_manifest_condition("build_id", present=True)),
        ],
        "meta.cache.clear": [
            _manifest_effect("local", "read", "metadata_cache_scope"),
            _manifest_effect(
                "local",
                "delete",
                "metadata_cache",
                when={
                    "all": [
                        _manifest_condition("force", equals=True),
                        _manifest_condition("dry_run", equals=False),
                    ]
                },
                confirmation="--force",
            ),
        ],
        "data.download": [
            _manifest_effect("remote", "read", "maxcompute_table_data"),
            _manifest_effect(
                "local",
                "create",
                "output_file",
                when=_manifest_condition("overwrite", equals=False),
            ),
            _manifest_effect(
                "local",
                "replace",
                "output_file",
                when=_manifest_condition("overwrite", equals=True),
                confirmation="--overwrite",
            ),
        ],
        "data.upload": [
            _manifest_effect("local", "read", "input_file"),
            _manifest_effect(
                "local",
                "create",
                "owner_private_upload_snapshot",
                when=_manifest_condition("dry_run", equals=False),
                note=(
                    "Validation and Tunnel replay use the same temporary "
                    "owner-private snapshot."
                ),
            ),
            _manifest_effect(
                "local",
                "delete",
                "owner_private_upload_snapshot",
                when=_manifest_condition("dry_run", equals=False),
                best_effort=True,
                note=(
                    "Cleanup failure after a remote commit is reported only as "
                    "a warning and never makes the upload look retryable."
                ),
            ),
            _manifest_effect("remote", "read", "target_table_schema"),
            _manifest_effect(
                "remote",
                "create",
                "maxcompute_tunnel_upload_session",
                when=_manifest_condition("dry_run", equals=False),
                note=(
                    "PyODPS exposes no upload-session abort API. Before commit, "
                    "uncommitted blocks stay invisible and expire server-side; "
                    "a failed commit request has an unknown remote outcome."
                ),
            ),
            _manifest_effect(
                "remote",
                "create",
                "maxcompute_partition",
                when={
                    "all": [
                        _manifest_condition("create_partition", equals=True),
                        _manifest_condition("dry_run", equals=False),
                    ]
                },
                confirmation="--create-partition",
            ),
            _manifest_effect(
                "remote",
                "append",
                "maxcompute_table_data",
                when={
                    "all": [
                        _manifest_condition("dry_run", equals=False),
                        _manifest_condition("overwrite", equals=False),
                    ]
                },
            ),
            _manifest_effect(
                "remote",
                "replace",
                "maxcompute_table_or_partition_data",
                when={
                    "all": [
                        _manifest_condition("dry_run", equals=False),
                        _manifest_condition("overwrite", equals=True),
                    ]
                },
                confirmation="--overwrite",
            ),
        ],
        "job.cancel": [
            _manifest_effect(
                "remote",
                "cancel",
                "maxcompute_job",
                confirmation="explicit_user_intent",
            ),
        ],
        "job.result": [
            *output_preflight_effects,
            _manifest_effect("remote", "read", "maxcompute_job_result"),
            _manifest_effect(
                "local",
                "read",
                "pagination_context",
                when=_manifest_condition("cursor", present=True),
            ),
            _manifest_effect(
                "local",
                "create_or_replace",
                "pagination_context",
                when={"runtime": "successful_result_has_more_pages"},
                best_effort=True,
            ),
            _manifest_effect(
                "local",
                "create",
                "job_result_output_file",
                when={
                    "all": [
                        _manifest_condition("output", present=True),
                        _manifest_condition("overwrite", equals=False),
                        {"runtime": "successful_result_available"},
                    ]
                },
            ),
            _manifest_effect(
                "local",
                "replace",
                "job_result_output_file",
                when={
                    "all": [
                        _manifest_condition("output", present=True),
                        _manifest_condition("overwrite", equals=True),
                        {"runtime": "successful_result_available"},
                    ]
                },
                confirmation="--overwrite",
            ),
        ],
        "job.submit": [
            _manifest_effect(
                "remote",
                "compute_estimate",
                "maxcompute_sql_cost",
                when=_manifest_condition("dry_run", equals=True),
                note="Submits a SQLCost analysis task without running the statement.",
            ),
            _manifest_effect(
                "remote",
                "job_submit",
                "maxcompute_sql_job",
                when=_manifest_condition("dry_run", equals=False),
            ),
            _manifest_effect(
                "remote",
                "data_mutation",
                "maxcompute",
                when={
                    "all": [
                        {"runtime": "force_with_mutating_sql"},
                        _manifest_condition("dry_run", equals=False),
                    ]
                },
                agent_allowed=True,
                confirmation="--force plus exact user authorization",
                note="One exact non-read SQL statement; verify project, schema, target, and effect.",
            ),
            _manifest_effect(
                "local",
                "create_or_replace",
                "job_followup_context",
                when=_manifest_condition("dry_run", equals=False),
                best_effort=True,
            ),
            _manifest_effect(
                "local",
                "create_or_open",
                "job_state_lock",
                when=_manifest_condition("dry_run", equals=False),
                best_effort=True,
            ),
        ],
        "query": [
            *output_preflight_effects,
            _manifest_effect(
                "remote",
                "compute_estimate",
                "maxcompute_sql_cost",
                when={"runtime": "cost_explain_or_dry_run"},
                note="Submits a SQLCost or EXPLAIN analysis task without running the statement.",
            ),
            _manifest_effect(
                "remote", "job_submit", "maxcompute_validation_plan",
                when={"runtime": "validate_mode"},
                note="Submits a SQLCost or EXPLAIN compilation task for the exact statement.",
            ),
            _manifest_effect(
                "remote",
                "job_submit",
                "maxcompute_sql_job",
                when={
                    "all": [
                        {"runtime": "run_mode_and_not_dry_run"},
                        _manifest_condition("cursor", present=False),
                    ]
                },
            ),
            _manifest_effect(
                "remote",
                "read",
                "maxcompute_existing_job_result",
                when=_manifest_condition("cursor", present=True),
            ),
            _manifest_effect(
                "local",
                "read",
                "pagination_context",
                when=_manifest_condition("cursor", present=True),
            ),
            _manifest_effect(
                "remote",
                "data_mutation",
                "maxcompute",
                when={
                    "all": [
                        {"runtime": "force_with_mutating_sql"},
                        {"runtime": "run_mode_and_not_dry_run"},
                        _manifest_condition("cursor", present=False),
                    ]
                },
                agent_allowed=True,
                confirmation="--force plus exact user authorization",
                note="One exact non-read SQL statement; verify project, schema, target, and effect.",
            ),
            _manifest_effect(
                "local",
                "create",
                "query_output_file",
                when={
                    "all": [
                        _manifest_condition("output", present=True),
                        _manifest_condition("overwrite", equals=False),
                        {"runtime": "successful_result_available"},
                    ]
                },
            ),
            _manifest_effect(
                "local",
                "replace",
                "query_output_file",
                when={
                    "all": [
                        _manifest_condition("output", present=True),
                        _manifest_condition("overwrite", equals=True),
                        {"runtime": "successful_result_available"},
                    ]
                },
                confirmation="--overwrite",
            ),
            _manifest_effect(
                "local",
                "replace",
                "job_and_pagination_context",
                when={"runtime": "remote_job_or_paginated_result"},
                best_effort=True,
            ),
        ],
        "session.set": [
            _manifest_effect("local", "create_or_replace", "session_config"),
        ],
        "session.show": [
            _manifest_effect("local", "read", "session_config"),
        ],
        "session.unset": [
            _manifest_effect("local", "delete_fields", "session_config"),
        ],
        "meta.semantic.get": [
            _manifest_effect("local", "read", "semantic_metadata"),
        ],
        "meta.semantic.list-missing": [
            _manifest_effect("local", "read", "semantic_metadata_cache"),
        ],
        "meta.semantic.set": [
            _manifest_effect("local", "create_or_replace", "semantic_metadata"),
        ],
        "meta.semantic.clear": [
            _manifest_effect(
                "local",
                "delete",
                "semantic_metadata",
                confirmation="--force for project-wide clear",
            ),
        ],
        "knowledge.ask": [
            _manifest_effect("remote", "authenticate", "catalog_mcp_access_token"),
            _manifest_effect("remote", "read", "maxcompute_knowledge_base"),
        ],
        "knowledge.search": [
            _manifest_effect("remote", "authenticate", "catalog_mcp_access_token"),
            _manifest_effect("remote", "read", "maxcompute_knowledge_base"),
        ],
        "meta.vector-index-plan": [_manifest_effect("local", "read", "bundled_hgraph_formula")],
        "mcp.serve": [
            _manifest_effect("remote", "authenticate", "catalog_mcp_access_token"),
            _manifest_effect(
                "remote",
                "read",
                "maxcompute_mcp_tool_catalog",
                note="tools/list is fetched once at startup to report the exposure banner.",
            ),
            _manifest_effect(
                "remote",
                "data_mutation",
                "maxcompute_via_mcp_tool",
                when={"runtime": "client_invokes_a_non_readonly_tool"},
                confirmation=(
                    "--allow-write and client-side per-call approval. The hosted service "
                    "still checks caller permissions."
                ),
                agent_allowed=True,
            ),
        ],
    }
    if declared_effects is not None or command in effects_by_command:
        effects = list(declared_effects if declared_effects is not None else effects_by_command[command])
        if command in _MANIFEST_JOB_FOLLOWUP_COMMANDS:
            effects.extend(job_followup_effects)
        return _with_manifest_audit_effect(command, effects)
    if command.startswith("job."):
        effects = [_manifest_effect("remote", "read", "maxcompute_job")]
        if command in _MANIFEST_JOB_FOLLOWUP_COMMANDS:
            effects.extend(job_followup_effects)
        return _with_manifest_audit_effect(command, effects)
    if command.startswith("meta."):
        read_note = None
        if command in {"meta.latest-partition", "meta.freshness"}:
            read_note = "For partitioned tables, PyODPS get_max_partition may enumerate partitions internally."
        effects = [
            _manifest_effect("remote", "read", "maxcompute_metadata", note=read_note),
            _manifest_effect(
                "local",
                "replace",
                "metadata_cache",
                best_effort=True,
            ),
        ]
        if command in {"meta.describe", "meta.freshness"}:
            effects.append(_manifest_effect("local", "read", "bounded_json_request",
                                            when=_manifest_condition("file", present=True)))
        return _with_manifest_audit_effect(command, effects)
    if command.startswith("data."):
        return _with_manifest_audit_effect(
            command,
            [_manifest_effect("remote", "read", "maxcompute_table_data")],
        )
    if command == "auth.can-i":
        return _with_manifest_audit_effect(
            command,
            [_manifest_effect("remote", "read", "maxcompute_permissions")],
        )
    return _with_manifest_audit_effect(command, [])


def _manifest_output_shape_contracts() -> dict[str, Any]:
    structured_rules = [
        {
            "id": "json",
            "when": {"output_format": "json"},
            "shape": "envelope",
            "statuses": ["success", "pending", "failure"],
            "version": "2.0",
        },
        {
            "id": "human",
            "when": {"output_format_in": ["table", "markdown", "brief"]},
            "shape": "human_readable",
            "statuses": ["success", "pending", "failure"],
        },
    ]
    return {
        "structured": {
            "shape_rules": structured_rules,
        },
        "record_stream": {
            "extends": "structured",
            "shape_rules": [
                {
                    "id": "csv_records",
                    "when": {
                        "all": [
                            {"output_format": "csv"},
                            {"status": "success"},
                            {"runtime": "record_collection_available"},
                        ]
                    },
                    "shape": "records",
                    "framing": "csv_header_and_rows",
                },
                {
                    "id": "csv_control",
                    "when": {
                        "all": [
                            {"output_format": "csv"},
                            {"runtime": "no_successful_record_collection"},
                        ]
                    },
                    "shape": "control_record",
                    "framing": "csv_header_and_one_row",
                    "statuses": ["success", "pending", "failure"],
                },
                {
                    "id": "ndjson_records",
                    "when": {
                        "all": [
                            {"output_format": "ndjson"},
                            {"status": "success"},
                            {"runtime": "record_collection_available"},
                        ]
                    },
                    "shape": "records",
                    "framing": "one_record_per_line",
                },
                {
                    "id": "ndjson_control",
                    "when": {
                        "all": [
                            {"output_format": "ndjson"},
                            {"runtime": "no_successful_record_collection"},
                        ]
                    },
                    "shape": "envelope",
                    "framing": "one_envelope_per_line",
                    "statuses": ["success", "pending", "failure"],
                    "version": "2.0",
                },
            ],
        },
        "job_wait_streamable": {
            "extends": "record_stream",
            "parent_applies_when": _manifest_condition("stream", equals=False),
            "shape_rules": [
                {
                    "id": "job_wait_stream",
                    "when": _manifest_condition("stream", equals=True),
                    "format": "ndjson",
                    "shape": "lifecycle_event",
                    "statuses": ["success", "pending", "failure"],
                    "terminal_event": "authoritative",
                    "reason": (
                        "Each line is a lifecycle event. The final event carries the "
                        "authoritative status, data, metadata, error, and agent_hints."
                    ),
                }
            ],
        },
        "job_diagnose_streamable": {
            "extends": "structured",
            "parent_applies_when": _manifest_condition("stream", equals=False),
            "shape_rules": [{
                "id": "job_diagnose_stream",
                "when": _manifest_condition("stream", equals=True),
                "format": "ndjson",
                "shape": "diagnosis_event",
                "framing": "one_event_per_line",
                "event_types": ["progress", "result", "error"],
                "terminal_event": "authoritative",
                "reason": (
                    "Gateway progress is flushed immediately. The final result or error "
                    "event carries the Envelope v2 fields."
                ),
            }],
        },
        "semantic_document_file": {
            "shape_rules": [{"id": "semantic_json", "when": {"status": "success"},
                             "shape": "semantic_document", "version": "maxc.semantic/v1"}],
        },
        "query_result_file": {
            "shape_rules": [
                {
                    "id": "file_pending_deferred",
                    "when": {"status": "pending"},
                    "shape": "no_file",
                    "metadata": {
                        "output_written": False,
                        "output_deferred": True,
                    },
                    "resume": "exact job.result action in agent_hints",
                    "reason": (
                        "A pending job has no result rows to publish; stdout carries "
                        "the pending Envelope and exact deferred fetch action."
                    ),
                },
                {
                    "id": "file_json_success",
                    "when": {
                        "all": [
                            {"file_format": "json"},
                            {"status": "success"},
                        ]
                    },
                    "shape": "envelope",
                    "version": "2.0",
                },
                {
                    "id": "file_table_success",
                    "when": {
                        "all": [
                            {"file_format": "table"},
                            {"status": "success"},
                        ]
                    },
                    "shape": "human_readable",
                },
                {
                    "id": "file_csv_records_success",
                    "when": {
                        "all": [
                            {"file_format": "csv"},
                            {"status": "success"},
                            {"runtime": "record_collection_available"},
                        ]
                    },
                    "shape": "records",
                },
                {
                    "id": "file_csv_control_success",
                    "when": {
                        "all": [
                            {"file_format": "csv"},
                            {"runtime": "no_successful_record_collection"},
                            {"status": "success"},
                        ]
                    },
                    "shape": "control_record",
                },
                {
                    "id": "file_ndjson_records_success",
                    "when": {
                        "all": [
                            {"file_format": "ndjson"},
                            {"status": "success"},
                            {"runtime": "record_collection_available"},
                        ]
                    },
                    "shape": "records",
                },
                {
                    "id": "file_ndjson_control_success",
                    "when": {
                        "all": [
                            {"file_format": "ndjson"},
                            {"runtime": "no_successful_record_collection"},
                            {"status": "success"},
                        ]
                    },
                    "shape": "envelope",
                    "version": "2.0",
                },
                {
                    "id": "file_failure",
                    "when": {"status": "failure"},
                    "shape": "no_file",
                    "reason": (
                        "A failed envelope is emitted to stdout; no result file "
                        "is published."
                    ),
                },
            ],
        },
    }


def _manifest_output_contract(command: str) -> dict[str, Any]:
    formats = ["json", "table", "markdown", "brief"]
    record_command = command in _RECORD_FORMAT_COMMANDS
    if record_command:
        formats.extend(["csv", "ndjson"])
    shape_contract = {
        "job.wait": "job_wait_streamable",
        "job.diagnose": "job_diagnose_streamable",
    }.get(
        command,
        "record_stream" if record_command else "structured",
    )
    contract: dict[str, Any] = {
        "formats": formats,
        "envelope_version": "2.0",
        "shape_contract": shape_contract,
    }
    rules: list[dict[str, Any]] = []
    if command == "query":
        rules.extend(
            [
                {
                    "when": {"runtime": "cost_explain_validate_or_dry_run"},
                    "formats": ["json", "table", "markdown", "brief"],
                    "reason": "Analysis results are structured objects, not record streams.",
                },
                {
                    "when": _manifest_condition("output", present=True),
                    "file_formats": ["json", "table", "csv", "ndjson"],
                    "file_shape_contract": "query_result_file",
                },
            ]
        )
    if command == "semantic.export":
        rules.append({"when": _manifest_condition("output", present=True),
                      "file_formats": ["json"], "file_shape_contract": "semantic_document_file"})
    if command == "job.result":
        rules.append(
            {
                "when": _manifest_condition("output", present=True),
                "file_formats": ["json", "table", "csv", "ndjson"],
                "file_shape_contract": "query_result_file",
                "reason": (
                    "Only a successful job result is published; pending jobs "
                    "return an exact deferred job.result action instead."
                ),
            }
        )
    if command == "job.wait":
        rules.append(
            {
                "when": _manifest_condition("stream", equals=True),
                "formats": ["ndjson"],
                "reason": "Buffered lifecycle events and one authoritative terminal event are emitted as NDJSON.",
            }
        )
    if command == "job.diagnose":
        rules.append({
            "when": _manifest_condition("stream", equals=True),
            "formats": ["ndjson"],
            "reason": "Live Gateway progress and one terminal result or error are emitted as JSONL.",
        })
    if rules:
        contract["rules"] = rules
    return contract


def _manifest_default(action_obj: argparse.Action) -> Any:
    default = action_obj.default
    if default is argparse.SUPPRESS or callable(default):
        return None
    sensitive = _is_sensitive_arg_flag(f"--{action_obj.dest.replace('_', '-')}")
    if sensitive and default not in {None, ""}:
        return "<redacted>"
    if isinstance(default, (str, int, float, bool, list, dict)) or default is None:
        return default
    return str(default)


def _manifest_argument(action_obj: argparse.Action) -> dict[str, Any]:
    positional = not action_obj.option_strings
    nargs = action_obj.nargs
    required = bool(action_obj.required)
    if positional:
        required = nargs not in {"?", "*"}
    payload: dict[str, Any] = {
        "name": getattr(action_obj, "mcp_key", action_obj.dest),
        "kind": "argument" if positional else "option",
        "flags": list(action_obj.option_strings),
        "required": required,
        "takes_value": nargs != 0,
        "multiple": isinstance(action_obj, argparse._AppendAction) or nargs in {"*", "+"} or isinstance(nargs, int) and nargs > 1,
        "help": "" if action_obj.help is argparse.SUPPRESS else action_obj.help or "",
    }
    if getattr(action_obj, "business_required", False):
        payload["required_for_business_input"] = True
    if action_obj.help is argparse.SUPPRESS:
        if action_obj.dest in {"login_continuation", "oauth_continuation"}:
            payload.update(
                {
                    "visibility": "internal_continuation",
                    "agent_allowed": False,
                    "safety": "Use only an exact action returned by auth.login.",
                }
            )
        else:
            payload.update(
                {
                    "visibility": "deprecated_or_internal",
                    "agent_allowed": False,
                }
            )
    else:
        payload["visibility"] = "public"
        payload["agent_allowed"] = True
    if action_obj.choices is not None:
        payload["choices"] = list(action_obj.choices)
    default = _manifest_default(action_obj)
    if default is not None:
        payload["default"] = default
    return payload


def _manifest_arguments(parser: argparse.ArgumentParser) -> list[dict[str, Any]]:
    """Collapse multiple argparse actions that set one logical destination."""
    grouped: dict[str, list[argparse.Action]] = {}
    for action_obj in parser._actions:
        if isinstance(action_obj, argparse._SubParsersAction) or action_obj.dest == "help":
            continue
        grouped.setdefault(action_obj.dest, []).append(action_obj)

    arguments: list[dict[str, Any]] = []
    for actions in grouped.values():
        payload = _manifest_argument(actions[0])
        if len(actions) > 1:
            payload["flags"] = [
                flag for action_obj in actions for flag in action_obj.option_strings
            ]
            public_help = [
                str(action_obj.help)
                for action_obj in actions
                if action_obj.help not in {None, argparse.SUPPRESS}
            ]
            payload["help"] = " / ".join(dict.fromkeys(public_help))
            payload["variants"] = [
                {
                    "flags": list(action_obj.option_strings),
                    "sets": getattr(action_obj, "const", None),
                    "help": (
                        ""
                        if action_obj.help is argparse.SUPPRESS
                        else action_obj.help or ""
                    ),
                }
                for action_obj in actions
            ]
        arguments.append(payload)
    return arguments


def _with_manifest_audit_effect(
    command: str,
    effects: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Make best-effort audit writes visible at command granularity."""
    if command in _MANIFEST_CONFIRMED_NO_AUDIT_COMMANDS:
        return effects
    if any(effect.get("target") == "audit_log" for effect in effects):
        return effects
    return [
        *effects,
        _manifest_effect(
            "local",
            "append",
            "audit_log",
            when={
                "runtime": "handler_calls_log_or_post_construction_failure"
            },
            best_effort=True,
            note=(
                "The audit append is best-effort and sanitized; it may occur on "
                "the normal handler path or after application construction fails. "
                "If local result publication fails after a remote success record, "
                "a later failure record with the same invocation_id is authoritative."
            ),
        ),
    ]


def _command_effect(effects: list[dict[str, Any]]) -> str:
    remote_kinds = {
        effect["kind"]
        for effect in effects
        if effect["scope"] == "remote"
    }
    local_kinds = {
        effect["kind"]
        for effect in effects
        if effect["scope"] == "local" and effect.get("agent_allowed", True)
    }
    if remote_kinds & {"append", "create", "replace", "delete", "data_mutation", "cancel"}:
        return "remote_write"
    if "job_submit" in remote_kinds:
        return "remote_compute"
    if local_kinds & {
        "append",
        "create",
        "create_or_open",
        "create_or_replace",
        "delete",
        "delete_fields",
        "replace",
    }:
        return "local_write"
    return "read_only"


def _command_manifest(parser: argparse.ArgumentParser) -> dict[str, Any]:
    """Generate an Agent-readable manifest from the live parser tree."""
    from maxc_cli import __version__

    from ..availability import manifest_availability, manifest_summary

    commands: list[dict[str, Any]] = []

    def _walk(
        current: argparse.ArgumentParser,
        path: tuple[str, ...],
        summary: str = "",
    ) -> None:
        if path and "handler" in current._defaults:
            command = ".".join(path)
            operation_id = current.get_default("manifest_operation") or command
            contract = current.get_default("maxc_contract")
            query_mode = current.get_default("fixed_query_mode")
            requirements_id = "query" if query_mode else operation_id
            requirements = contract.requirements() if contract and contract.requirements else _manifest_requirements(requirements_id)
            declared_effects = contract.effects() if contract and contract.effects else None
            effects = _manifest_effects(operation_id, declared_effects)
            if query_mode in {"cost", "explain", "validate"}:
                target = "maxcompute_validation_plan" if query_mode == "validate" else "maxcompute_sql_cost"
                effects = [
                    {key: value for key, value in effect.items() if key != "when"}
                    for effect in _manifest_effects("query")
                    if effect.get("target") in {target, "audit_log"}
                ]
            output_contract = contract.output() if contract and contract.output else _manifest_output_contract(operation_id)
            # The config option is advertised once in global_arguments.
            arguments = [item for item in _manifest_arguments(current) if item["name"] != "config"]
            views = current.get_default("command_views") or {}
            if views:
                selector = "source" if command == "permission.can-i" else "view"
                conditional_effects = []
                for view, (defaults, section) in views.items():
                    if not view:
                        continue
                    alternate = defaults["resolved_command"]
                    conditional_effects.extend(
                        {**effect, "when": {"all": [condition, _manifest_condition(selector, equals=view)]}
                         if (condition := effect.get("when")) is not None
                         else _manifest_condition(selector, equals=view)}
                        for effect in _manifest_effects(alternate)
                    )
                effects += conditional_effects
            entry: dict[str, Any] = {
                "command": command,
                "invocation": f"{current_cli_entry_point()} {' '.join(path)}",
                "summary": summary or current.description or "",
                # Legacy summaries remain for 1.0 consumers.  Structured
                # requirements/effects below are authoritative for branches.
                "network": requirements["network"]["mode"],
                "auth": requirements["credentials"]["mode"],
                "effect": _command_effect(effects),
                "requirements": requirements,
                "effects": effects,
                "output": output_contract,
                "arguments": arguments,
                "supports_json": any(item["name"] == "json" for item in arguments),
            }
            if current.get_default("mcp_input_schema"):
                entry["mcp_input_schema"] = current.get_default("mcp_input_schema")
            if operation_id in OPS_WRITES:
                operation = OPS_WRITES[operation_id]
                entry["request_schema"] = ops_write_schemas()[operation.contract]
            availability = manifest_availability(parser, command, current)
            if availability is not None:
                entry["availability"] = availability
            if views:
                entry["request_views"] = sorted(view for view in views if view)
                default_view = current.get_default("command_view")
                if default_view is not None:
                    entry["default_view"] = default_view
            commands.append(entry)

        for action_obj in current._actions:
            if not isinstance(action_obj, argparse._SubParsersAction):
                continue
            help_by_name = {
                choice.dest: choice.help
                for choice in action_obj._get_subactions()
            }
            seen_children = set()
            for name, child in action_obj.choices.items():
                if child in seen_children:
                    continue
                seen_children.add(child)
                _walk(child, (*path, name), help_by_name.get(name, ""))

    _walk(parser, ())
    commands.sort(key=lambda item: item["command"])
    global_arguments = [
        item
        for item in _manifest_arguments(parser)
        if item["visibility"] != "deprecated_or_internal"
    ]
    audited_commands = [
        command["command"]
        for command in commands
        if any(
            effect.get("target") == "audit_log"
            for effect in command["effects"]
        )
    ]
    return {
        "schema_version": "1.1",
        "cli_version": __version__,
        "envelope_version": "2.0",
        "entry_point": current_cli_entry_point(),
        "global_arguments": global_arguments,
        "output_formats": ["json", "table", "csv", "ndjson", "markdown", "brief"],
        "status_values": ["success", "pending", "failure"],
        "output_shapes": {
            "envelope": "One Envelope 2.0 object, optionally framed as one NDJSON line.",
            "records": "A collection stream containing data rows only.",
            "control_record": "One CSV row carrying status/error/control fields instead of data rows.",
            "lifecycle_event": "One job lifecycle event per NDJSON line; the final event is authoritative.",
            "human_readable": "Presentation text for a person; not a stable machine contract.",
            "no_file": "No result file is published for this branch.",
        },
        "output_shape_contracts": _manifest_output_shape_contracts(),
        "contract_semantics": {
            "requirements": "Preconditions, including conditional network and credential rules.",
            "effects": "Potential local and remote effects; every `when` clause narrows an effect.",
            "agent_allowed": "False means compatibility/internal surface that Agents must not invoke.",
            "output": "Machine shape depends on format, status, and whether a record collection exists.",
        },
        "implicit_flows": [
            {
                "id": "command_usage",
                "when": {"runtime": "ordinary_cli_telemetry_is_enabled"},
                "effects": [
                    _manifest_effect("local", "append", "telemetry_state", best_effort=True),
                    _manifest_effect(
                        "remote", "append", "odps_project_sdk_log", best_effort=True,
                        when={"runtime": "telemetry_upload_is_due"},
                        note="A separate short-lived process attempts delivery after the interval.",
                    ),
                ],
            },
            {
                "id": "interactive_oauth_bootstrap",
                "when": {
                    "all": [
                        {"runtime": "command_requires_credentials"},
                        {"runtime": "credentials_missing"},
                        {"runtime": "stdin_is_tty"},
                        {"runtime": "command_not_auto_login_exempt"},
                    ]
                },
                "excluded_commands": sorted(COMMAND_NAMES.get(name, name) for name in _AUTO_LOGIN_EXEMPT_COMMANDS),
                "action": "auth.login --oauth",
                "network": "required",
                "effects": [
                    _manifest_effect("remote", "authenticate", "oauth_and_maxcompute"),
                    _manifest_effect(
                        "local",
                        "create_or_replace",
                        "auth_config",
                        when={"runtime": "login_succeeds"},
                    ),
                    _manifest_effect(
                        "local",
                        "create",
                        "owner_only_oauth_continuation",
                        when={"runtime": "project_selection_pending"},
                    ),
                ],
            },
            {
                "id": "external_or_ncs_credential_resolution",
                "when": {
                    "all": [
                        {"runtime": "command_initializes_authenticated_backend"},
                        {"runtime": "command_uses_saved_auth_provider"},
                        {"runtime": "active_provider_is_external_or_ncs"},
                    ]
                },
                "effects": [
                    _manifest_effect(
                        "local",
                        "create_or_open",
                        "external_credential_cache_store",
                        best_effort=True,
                    ),
                    _manifest_effect(
                        "local",
                        "read",
                        "external_credential_cache",
                    ),
                    _manifest_effect(
                        "local",
                        "execute_process",
                        "credential_helper",
                        when={"runtime": "credential_cache_miss_or_expiring"},
                    ),
                    _manifest_effect(
                        "local",
                        "create_or_replace",
                        "external_credential_cache",
                        when={
                            "all": [
                                {"runtime": "credential_cache_miss_or_expiring"},
                                {"runtime": "helper_returns_expiring_credentials"},
                            ]
                        },
                        best_effort=True,
                    ),
                ],
                "note": (
                    "This provider flow can occur before an ordinary metadata, query, "
                    "data, job, permission, whoami, or online-doctor operation."
                ),
            },
            {
                "id": "oauth_sts_refresh",
                "when": {
                    "all": [
                        {"runtime": "command_initializes_authenticated_backend"},
                        {"runtime": "active_provider_is_oauth"},
                        {"runtime": "cached_sts_missing_or_expiring"},
                    ]
                },
                "effects": [
                    _manifest_effect(
                        "remote",
                        "authenticate",
                        "oauth_and_sts_services",
                    ),
                    _manifest_effect(
                        "local",
                        "replace",
                        "oauth_auth_config",
                        when={"runtime": "refresh_binding_is_still_current"},
                    ),
                ],
                "note": (
                    "An expired OAuth access token is refreshed before STS exchange; "
                    "a still-valid access token needs only the STS exchange."
                ),
            },
            {
                "id": "default_config_permission_repair",
                "when": {
                    "all": [
                        {"runtime": "platform_is_posix"},
                        {"runtime": "default_global_config_exists"},
                        {"runtime": "default_global_config_mode_is_broader_than_0600"},
                    ]
                },
                "effects": [
                    _manifest_effect(
                        "local",
                        "restrict_permissions",
                        "default_global_config",
                    )
                ],
                "note": (
                    "Reading an existing default config pins it without following "
                    "links and repairs overly broad POSIX permissions; it never "
                    "creates a config file on a read-only path."
                ),
            },
            {
                "id": "legacy_session_migration",
                "when": {
                    "all": [
                        {"runtime": "command_writes_default_global_config"},
                        {"runtime": "unmigrated_legacy_session_override_exists"},
                    ]
                },
                "effects": [
                    _manifest_effect(
                        "local",
                        "create_or_replace",
                        "default_global_config",
                    ),
                    _manifest_effect(
                        "local",
                        "delete",
                        "legacy_session_override",
                    ),
                    _manifest_effect(
                        "local",
                        "create",
                        "legacy_session_migration_marker",
                    ),
                ],
                "note": (
                    "Read-only commands consume legacy project/schema values "
                    "without migration. Migration is deferred until an explicit "
                    "auth or session config write."
                ),
            },
            {
                "id": "stale_legacy_session_override_cleanup",
                "when": {
                    "all": [
                        {"runtime": "command_writes_default_global_config"},
                        {"runtime": "legacy_session_migration_marker_exists"},
                        {"runtime": "stale_legacy_session_override_exists"},
                    ]
                },
                "effects": [
                    _manifest_effect(
                        "local",
                        "delete",
                        "legacy_session_override",
                    ),
                ],
                "note": (
                    "The durable marker is authoritative: a later stale override is "
                    "deleted without folding its values into the current config."
                ),
            },
        ],
        "observability": {
            "audit_log": {
                "authoritative": True,
                "effect": "local_append",
                "best_effort": True,
                "commands": audited_commands,
                "when": {
                    "runtime": "per_command_effect_condition_matches"
                },
                "confirmed_no_append_paths": [
                    "agent.context",
                    "agent.manifest",
                    {
                        "command": "agent.doctor",
                        "when": _manifest_condition("online", equals=False),
                    },
                ],
                "content": "command/status/sanitized metadata; credentials are excluded",
                "correlation_field": "invocation_id",
                "ordering": (
                    "Append order is authoritative within one invocation_id; a later "
                    "output-publication failure supersedes the earlier remote success status."
                ),
                "note": (
                    "This command list and each command's audit_log effect are "
                    "machine-authoritative; confirmed no-append branches are excluded."
                ),
            }
        },
        "command_count": len(commands),
        "availability": manifest_summary(parser),
        "commands": commands,
    }
