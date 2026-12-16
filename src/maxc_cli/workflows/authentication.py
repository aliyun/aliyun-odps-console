"""Authentication operations."""

import getpass
import os
import shlex
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..auth.providers import (
    ResolvedAuthConnection,
    build_auth_options,
    infer_auth_provider,
    resolve_auth_connection,
)
from ..auth.settings import (
    build_odps_identity_payload,
    load_odps_env,
    mask_access_id,
    missing_odps_settings,
    odps_identity_source,
    resolve_odps_settings,
)
from ..backends.fe.auth import verify_regional_sts_identity
from ..backends.fe.errors import translate_odps_error
from ..config import (
    AuthConfig,
    ExternalAuthConfig,
    OAuthAuthConfig,
    default_global_config_path,
    load_config_mapping,
    migrate_legacy_session_override,
    persist_login_config,
    update_config_mapping,
)
from ..exceptions import (
    MaxCError,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    SuggestedAction,
    action,
)
from ..runtime.invocation import current_cli_entry_point


@dataclass
class _PickerInputs:
    """Bundled inputs for ``MaxCApp._resolve_project_via_picker``.

    Grouping these keeps the helper's signature stable as new flags are
    added (e.g. Task 7's ``--no-picker`` argparse wiring) and makes the
    call site in ``auth_login`` readable.
    """
    provided_project: 'str | None'
    provided_endpoint: 'str | None'
    provided_region: 'str | None'
    provided_tunnel: 'str | None'
    access_id: 'str | None'
    secret: 'str | None'
    security_token: 'str | None'
    catalog_endpoint: 'str | None'
    no_picker: 'bool'
    from_env: 'bool'
    env_settings: 'dict[str, str]'
    existing_auth: 'AuthConfig'
    reselect: 'bool' = False
    allow_interactive: 'bool' = True


class ProjectPickerPending(Exception):
    """Raised when non-TTY auth login can list projects but needs the caller to pick one."""
    def __init__(self, projects: list):
        self.projects = projects


def _whoami_validation_failed_envelope(
    self,
    *,
    settings: 'dict[str, str | None]',
    auth_type: 'str',
    identity_source: 'str',
    warnings: 'list[str]',
) -> 'Envelope':
    payload, base_warnings = build_odps_identity_payload(
        client=None,
        settings=settings,
        identity_source=identity_source,
        auth_type=auth_type,
        token_expires_at=settings.get("token_expires_at"),
        project=self.config.default_project,
        owner_display_name=None,
        authenticated=False,
        configured=True,
        validation_status="failed",
    )
    payload["auth_options"] = build_auth_options(default_global_config_path())
    return Envelope(
        command="auth.whoami",
        status="success",
        data=payload,
        metadata={
            "project": self.config.default_project,
            "config_sources": [str(p) for p in self.config.sources],
        },
        agent_hints=AgentHints(
            actions=[
                action("auth.login", data=payload, metadata={"project": self.config.default_project}),
                action("auth.login-external", data=payload, metadata={"project": self.config.default_project}),
            ],
            warnings=base_warnings + warnings,
        ),
    )


def _auth_settings_from_config(self, auth: 'AuthConfig') -> 'dict[str, str | None]':
    return {
        "provider": auth.provider,
        "access_id": auth.access_id,
        "secret_access_key": auth.secret_access_key,
        "security_token": auth.security_token,
        "token_expires_at": auth.token_expires_at,
        "project": auth.project,
        "endpoint": auth.endpoint,
        "region_name": auth.region_name,
        "tunnel_endpoint": auth.tunnel_endpoint,
        "ncs_process_command": auth.ncs.process_command,
        "ncs_account_type": auth.ncs.account_type,
        "ncs_employee_id": auth.ncs.employee_id,
        "ncs_account_name": auth.ncs.account_name,
        "ncs_app_name": auth.ncs.app_name,
        "ncs_process_timeout": str(auth.ncs.process_timeout) if auth.ncs.process_timeout else None,
    }


def _find_shadowing_sources(
    self, target_path: 'Path', keys: 'list[str]'
) -> 'list[tuple[str, str]]':
    """Return (source_path, key) pairs that override ``target_path`` for the
    given keys.

    Walks ``self.config.sources`` (the chain that was actually loaded for this
    invocation), looking at sources that have higher precedence than
    ``target_path``. If a source defines one of ``keys``, it wins over the
    edit we just made to ``target_path`` and the user should be told.
    """
    from ..config import _load_yaml_file

    target_resolved = target_path.resolve()
    try:
        target_index = self.config.sources.index(target_resolved)
    except ValueError:
        # Target wasn't loaded this invocation — typically because we just
        # created it (e.g. `session set` writing to `~/.maxc/config.yaml`).
        # Since the user-level file is the lowest-priority slot, every
        # already-loaded source shadows it.
        target_index = -1
    result: list[tuple[str, str]] = []
    for src in self.config.sources[target_index + 1:]:
        if src == target_resolved:
            continue
        payload = _load_yaml_file(src)
        for key in keys:
            if payload.get(key) is not None:
                result.append((str(src), key))
    return result


def _validate_auth_config_shape(self, auth: 'AuthConfig') -> 'None':
    settings = self._auth_settings_from_config(auth)
    provider = (auth.provider or "").strip().lower()
    if provider not in {"access_key", "sts_token", "ncs"}:
        provider = "ncs" if settings.get("ncs_process_command") else "sts_token" if settings.get("security_token") else "access_key"

    missing = missing_odps_settings(settings, auth_type=provider)
    if not missing:
        return

    if provider == "ncs":
        raise ValidationError(
            f"ncs authentication is missing required fields: {', '.join(missing)}.",
            suggestion="Provide project, endpoint, and ncs account configuration before using the ncs provider.",
        )
    if provider == "sts_token":
        raise ValidationError(
            f"STS authentication is missing required fields: {', '.join(missing)}.",
            suggestion="Provide access_id, secret_access_key, security_token, project, and endpoint.",
        )
    raise ValidationError(
        f"MaxCompute connection settings are incomplete: {', '.join(missing)}.",
        suggestion="Run `maxc auth login` or set the required environment variables.",
    )


def _auth_action_prefix(target_path: 'Path') -> 'list[str]':
    tokens = shlex.split(current_cli_entry_point())
    tokens.extend(["--config", str(target_path)])
    from ..backends.request_context import current_agent_user_agent

    user_agent = current_agent_user_agent()
    if user_agent:
        tokens.extend(["--user-agent", user_agent])
    return tokens


def _project_selection_actions(
    base_tokens: 'list[str]',
    projects: 'list[dict[str, Any]]',
    *,
    title_prefix: 'str',
    endpoint_flag: 'str' = "--endpoint",
) -> 'list[SuggestedAction]':
    actions: list[SuggestedAction] = []
    for project_data in projects:
        project_id = str(project_data.get("project_id") or "")
        if not project_id:
            continue
        tokens = [*base_tokens, "--project", project_id]
        endpoint_value = project_data.get("endpoint")
        endpoint_placeholder = endpoint_value is None
        tokens.extend([endpoint_flag, str(endpoint_value or "__MAXC_ENDPOINT__")])
        if project_data.get("region"):
            tokens.extend(["--region", str(project_data["region"])])
        if project_data.get("tunnel_endpoint"):
            tokens.extend(
                ["--tunnel-endpoint", str(project_data["tunnel_endpoint"])]
            )
        tokens.append("--json")
        command_text = shlex.join(tokens).replace(
            "__MAXC_ENDPOINT__", "<endpoint>"
        )
        actions.append(
            SuggestedAction(
                id="auth.login",
                title=f"{title_prefix} {project_id}",
                command=command_text,
                executable=False,
                placeholders=(
                    {"endpoint": "<endpoint>"} if endpoint_placeholder else {}
                ),
                effect="local_write",
                confirmation_required=True,
                agent_allowed=False,
            )
        )
    return actions


def auth_login(
    self,
    *,
    access_id: 'str | None' = None,
    secret_access_key: 'str | None' = None,
    security_token: 'str | None' = None,
    project: 'str | None' = None,
    endpoint: 'str | None' = None,
    region_name: 'str | None' = None,
    tunnel_endpoint: 'str | None' = None,
    from_env: 'bool' = False,
    reuse_auth: 'bool' = False,
    allow_interactive_picker: 'bool' = True,
    no_validate: 'bool' = False,
    target_config_path: 'Path | None' = None,
    catalog_endpoint: 'str | None' = None,
    no_picker: 'bool' = False,
    reselect: 'bool' = False,
    _oauth_config: 'OAuthAuthConfig | None' = None,
    continuation_id: 'str | None' = None,
) -> 'Envelope':
    target_path = target_config_path or default_global_config_path()
    existing_payload = load_config_mapping(target_path) if target_path.exists() else {}
    existing_auth = AuthConfig.from_mapping(existing_payload.get("auth", {}) or {})
    env_settings = load_odps_env()

    # Connection setup reuses the effective identity, including the
    # wrapper's refreshable profile, without importing its temporary keys.
    if reuse_auth:
        if any((access_id, secret_access_key, security_token, continuation_id)) or from_env or _oauth_config:
            raise ValidationError("--reuse-auth cannot replace credentials or resume a login.")
        effective, _, _ = resolve_odps_settings(self.config, derive_endpoint=False)
        provider = infer_auth_provider(self.config, effective)
        resolved_access_id = effective.get("access_id")
        resolved_secret = effective.get("secret_access_key")
        resolved_token = effective.get("security_token")
        if provider == "oauth":
            from ..auth.oauth import ensure_oauth_sts
            from ..auth.providers import _oauth_persist_path

            sts = ensure_oauth_sts(self.config.auth, config_path=_oauth_persist_path(self.config))
            resolved_access_id = sts.access_key_id
            resolved_secret = sts.access_key_secret
            resolved_token = sts.security_token
        if provider == "sts_token" and not resolved_token:
            raise ValidationError(
                "The existing STS identity is missing its security token.",
                suggestion="Restore the existing STS profile before configuring the connection.",
            )
        if not resolved_access_id or not resolved_secret:
            raise ValidationError(
                "No reusable AccessKey/STS/OAuth credentials are available.",
                suggestion="Configure the intended identity before selecting a project.",
            )
        # Preserve the active provider's suppression of unrelated shell
        # values. Routing defaults below come from its effective settings.
        env_settings = effective
        existing_auth = AuthConfig.from_mapping(self.config.auth.to_mapping())
    elif continuation_id:
        if any((access_id, secret_access_key, security_token)) or from_env:
            raise ValidationError(
                "Do not combine an auth continuation with credential flags or --from-env.",
                suggestion="Run the exact project-selection action returned by auth login.",
            )
        from ..auth.continuation import load_auth_continuation

        continuation_payload = load_auth_continuation(
            self.config.state_dir,
            continuation_id,
            kind="access_key",
            target_config_path=target_path,
        )
        resolved_access_id = str(continuation_payload.get("access_id") or "")
        resolved_secret = str(
            continuation_payload.get("secret_access_key") or ""
        )
        resolved_token = continuation_payload.get("security_token")
        if not resolved_access_id or not resolved_secret:
            raise ValidationError(
                "The auth continuation does not contain complete credentials.",
                suggestion="Restart auth login.",
            )
        if resolved_token is not None:
            resolved_token = str(resolved_token)
    else:
        resolved_access_id = self._resolve_login_value(
            provided=access_id,
            env_value=env_settings.get("access_id"),
            existing_value=existing_auth.access_id,
            prompt="Access Key ID",
            required=True,
            secret=False,
            use_env=from_env,
        )
        resolved_secret = self._resolve_login_value(
            provided=secret_access_key,
            env_value=env_settings.get("secret_access_key"),
            existing_value=existing_auth.secret_access_key,
            prompt="Access Key Secret",
            required=True,
            secret=True,
            use_env=from_env,
        )
        resolved_token = self._resolve_login_value(
            provided=security_token,
            env_value=env_settings.get("security_token"),
            existing_value=existing_auth.security_token,
            prompt="STS Security Token (optional)",
            required=False,
            secret=True,
            use_env=from_env,
        )

    # Project / endpoint / region / tunnel — try the interactive Catalog
    # picker when the user did not pin a project explicitly.
    try:
        (
            picked_project,
            derived_endpoint,
            derived_region,
            derived_tunnel,
            picker_warnings,
        ) = self._resolve_project_via_picker(
            _PickerInputs(
                provided_project=project,
                provided_endpoint=endpoint,
                provided_region=region_name,
                provided_tunnel=tunnel_endpoint,
                access_id=resolved_access_id,
                secret=resolved_secret,
                security_token=resolved_token,
                catalog_endpoint=catalog_endpoint,
                no_picker=no_picker,
                from_env=from_env,
                env_settings=env_settings,
                existing_auth=existing_auth,
                reselect=reselect,
                allow_interactive=allow_interactive_picker,
            )
        )
    except ProjectPickerPending as exc:
        from ..auth import catalog_bootstrap as _catalog_bootstrap

        projects_data = [
            {
                "project_id": p.project_id,
                "region": region_name or p.region,
                "endpoint": endpoint or _catalog_bootstrap.region_to_endpoint(p.region),
                "tunnel_endpoint": (
                    tunnel_endpoint
                    or _catalog_bootstrap.region_to_tunnel_endpoint(p.region)
                ),
                "owner": p.owner,
                "schema_enabled": p.schema_enabled,
                "description": p.description,
            }
            for p in exc.projects
        ]
        pending_envelope = Envelope(
            command="auth.login",
            status="pending",
            data={
                "reason": "project_selection_required",
                "projects": projects_data,
                "count": len(projects_data),
            },
            agent_hints=AgentHints(
                actions=[
                    SuggestedAction(
                        id="auth.login",
                        title="Complete login with selected project",
                        command=(
                            f"{current_cli_entry_point()} auth login "
                            "--project <project_id> --json"
                        ),
                        executable=False,
                        placeholders={"project_id": "<project_id>"},
                        effect="local_write",
                        confirmation_required=True,
                        agent_allowed=False,
                    ),
                ],
                warnings=[],
            ),
        )
        if reuse_auth:
            base_tokens = self._auth_action_prefix(target_path)
            base_tokens.extend(["auth", "login", "--reuse-auth"])
            if catalog_endpoint:
                base_tokens.extend(["--catalog-endpoint", catalog_endpoint])
            if no_validate:
                base_tokens.append("--no-validate")
            pending_envelope.agent_hints.actions = self._project_selection_actions(
                base_tokens, projects_data, title_prefix="Configure connection for",
                endpoint_flag="--odps-endpoint",
            )
            return pending_envelope
        if _oauth_config is not None:
            return pending_envelope
        if continuation_id:
            raise ValidationError(
                "Auth continuation did not resolve project selection.",
                suggestion="Restart auth login and use one returned project action exactly.",
            )
        from ..auth.continuation import save_auth_continuation

        continuation_id, expires_at = save_auth_continuation(
            self.config.state_dir,
            kind="access_key",
            target_config_path=target_path,
            secret_payload={
                "access_id": resolved_access_id,
                "secret_access_key": resolved_secret,
                "security_token": resolved_token,
            },
        )
        base_tokens = self._auth_action_prefix(target_path)
        base_tokens.extend(
            ["auth", "login", "--login-continuation", continuation_id]
        )
        if catalog_endpoint:
            base_tokens.extend(["--catalog-endpoint", catalog_endpoint])
        if no_validate:
            base_tokens.append("--no-validate")
        pending_envelope.agent_hints.actions = self._project_selection_actions(
            base_tokens,
            projects_data,
            title_prefix="Complete login with",
        )
        pending_envelope.agent_hints.warnings.append(
            "Credential candidates are preserved in owner-only local state for "
            "10 minutes; choose one project action before it expires."
        )
        pending_envelope.metadata["continuation_expires_at_unix"] = expires_at
        return pending_envelope

    from ..auth.catalog_bootstrap import region_to_endpoint, region_to_tunnel_endpoint

    fallback_region = derived_region or env_settings.get("region_name") or existing_auth.region_name
    derived_region = fallback_region
    if not derived_endpoint and not env_settings.get("endpoint") and not existing_auth.endpoint:
        derived_endpoint = region_to_endpoint(fallback_region)
    if not derived_tunnel and not env_settings.get("tunnel_endpoint") and not existing_auth.tunnel_endpoint:
        derived_tunnel = region_to_tunnel_endpoint(fallback_region)

    resolved_auth = AuthConfig(
        access_id=resolved_access_id,
        secret_access_key=resolved_secret,
        security_token=resolved_token,
        project=picked_project,
        endpoint=self._resolve_login_value(
            provided=derived_endpoint,
            env_value=env_settings.get("endpoint"),
            existing_value=existing_auth.endpoint,
            prompt="MaxCompute Endpoint",
            required=True,
            secret=False,
            use_env=from_env,
        ),
        region_name=self._resolve_login_value(
            provided=derived_region,
            env_value=env_settings.get("region_name"),
            existing_value=existing_auth.region_name,
            prompt="MaxCompute Region (optional)",
            required=False,
            secret=False,
            use_env=from_env,
        ),
        tunnel_endpoint=self._resolve_login_value(
            provided=derived_tunnel,
            env_value=env_settings.get("tunnel_endpoint"),
            existing_value=existing_auth.tunnel_endpoint,
            prompt="MaxCompute Tunnel Endpoint (optional)",
            required=False,
            secret=False,
            use_env=from_env,
        ),
    )
    resolved_auth.provider = "sts_token" if resolved_auth.security_token else "access_key"
    if no_validate:
        self._validate_auth_config_shape(resolved_auth)
        validated_payload: dict[str, Any] | None = None
        validate_warnings: list[str] = []
    else:
        validated_payload, validate_warnings = self._validate_auth_config(resolved_auth)

    # Commit only after shape/remote validation succeeds. OAuth validates
    # with its exchanged STS but persists the refreshable OAuth identity in
    # the same atomic config write.
    persisted_auth = resolved_auth
    if _oauth_config is not None:
        persisted_auth.provider = "oauth"
        persisted_auth.oauth = _oauth_config
    migrate_legacy_session_override(target_path)
    if reuse_auth:
        connection_fields = {
            name: getattr(resolved_auth, name)
            for name in ("project", "endpoint", "region_name", "tunnel_endpoint")
            if getattr(resolved_auth, name)
        }

        def save_connection(payload: 'dict[str, Any]') -> 'None':
            auth_mapping = payload.setdefault("auth", {})
            if not isinstance(auth_mapping, dict):
                raise ValidationError("The auth configuration must be a mapping.")
            auth_mapping.update(connection_fields)
            payload["default_project"] = resolved_auth.project
            if resolved_auth.region_name:
                payload["default_region"] = resolved_auth.region_name

        update_config_mapping(target_path, save_connection)
    else:
        persist_login_config(target_path, auth=persisted_auth)

    continuation_cleanup_warning: str | None = None
    if continuation_id:
        try:
            from ..auth.continuation import delete_auth_continuation

            delete_auth_continuation(self.config.state_dir, continuation_id)
        except Exception as exc:
            continuation_cleanup_warning = (
                "Login succeeded, but the expired one-time continuation could "
                f"not be removed ({type(exc).__name__})."
            )

    warnings: list[str] = []
    warnings.extend(picker_warnings)
    if continuation_cleanup_warning:
        warnings.append(continuation_cleanup_warning)
    # Always remind callers that AK/SK is stored in plaintext YAML (chmod
    # 0600) — flagged in CLAUDE.md as a known limitation. Skip for STS
    # tokens since those are short-lived and self-expiring.
    if not reuse_auth and not resolved_auth.security_token:
        warnings.append(
            f"AccessKey saved in plaintext at `{target_path}` (file mode 0600). "
            f"For shared/CI environments prefer `auth login-external` with a credential helper, "
            f"or scope the AccessKey to a least-privilege RAM user."
        )
    if from_env:
        warnings.append(
            "Credentials were imported from environment variables (--from-env) and saved to config."
        )
    elif not reuse_auth and any(
        env_settings.get(name)
        for name in ("access_id", "secret_access_key", "security_token", "endpoint", "region_name", "tunnel_endpoint")
    ):
        warnings.append(
            "Detected MaxCompute environment variables in the current shell; values not passed as flags were sourced from the environment and saved to config."
        )

    if no_validate:
        payload = {
            "authenticated": None,
            "configured": True,
            "validation_status": "configuration_only",
            "backend": "odps",
            "auth_type": resolved_auth.provider,
            "identity_source": "config_file",
            "principal_display": mask_access_id(resolved_auth.access_id),
            "principal_masked": mask_access_id(resolved_auth.access_id),
            "project": resolved_auth.project,
            "region": resolved_auth.region_name,
            "endpoint": resolved_auth.endpoint,
            "project_owner": None,
            "saved": True,
            "validated": False,
        }
        if resolved_auth.security_token:
            payload["token_expires_at"] = resolved_auth.token_expires_at
        warnings.append("Authentication settings were saved without remote validation.")
    else:
        assert validated_payload is not None
        payload = validated_payload
        payload["saved"] = True
        payload["validated"] = True
        warnings.extend(validate_warnings)

    login_metadata = {
            "config_path": str(target_path),
            "written_fields": sorted(connection_fields if reuse_auth else persisted_auth.to_mapping().keys()),
            "auth_storage": "existing_identity" if reuse_auth else "config_file",
        }
    envelope = Envelope(
        command="auth.login",
        status="success",
        data=payload,
        metadata=login_metadata,
        agent_hints=AgentHints(
            actions=[
                action("auth.whoami", data=payload, metadata=login_metadata),
                action("meta.list-tables", data=payload, metadata=login_metadata),
            ],
            warnings=warnings,
        ),
    )
    self.log("auth.login", envelope.status, envelope.metadata)
    return envelope


def auth_login_oauth(
    self,
    *,
    site_type: 'str' = "CN",
    no_browser: 'bool' = False,
    on_url: 'Any | None' = None,
    project: 'str | None' = None,
    endpoint: 'str | None' = None,
    region_name: 'str | None' = None,
    tunnel_endpoint: 'str | None' = None,
    catalog_endpoint: 'str | None' = None,
    no_validate: 'bool' = False,
    target_config_path: 'Path | None' = None,
    no_picker: 'bool' = False,
    reselect: 'bool' = False,
    continuation_id: 'str | None' = None,
) -> 'Envelope':
    """Browser OAuth login (aliyun CLI ``--mode OAuth`` equivalent).

    Runs Authorization Code + PKCE, exchanges the OAuth token for a
    temporary STS triple, then delegates to the standard login flow
    (project picker, validation, persistence). OAuth tokens are persisted
    so the oauth provider can refresh/exchange on later invocations.
    """
    target_path = target_config_path or default_global_config_path()
    from ..auth.oauth import (
        delete_oauth_continuation,
        exchange_sts,
        load_oauth_continuation,
        save_oauth_continuation,
        start_oauth_flow,
    )

    if continuation_id:
        site_type, tokens, sts = load_oauth_continuation(
            self.config.state_dir,
            continuation_id,
            target_config_path=target_path,
        )
    else:
        tokens = start_oauth_flow(
            site_type,
            open_browser=not no_browser,
            on_url=on_url,
        )
        sts = exchange_sts(site_type, tokens.access_token)

    oauth_config = OAuthAuthConfig(
        site_type=site_type,
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
        access_token_expire=tokens.expires_at,
    )

    envelope = self.auth_login(
        access_id=sts.access_key_id,
        secret_access_key=sts.access_key_secret,
        security_token=sts.security_token,
        project=project,
        endpoint=endpoint,
        region_name=region_name,
        tunnel_endpoint=tunnel_endpoint,
        catalog_endpoint=catalog_endpoint,
        no_validate=no_validate,
        target_config_path=target_path,
        no_picker=no_picker,
        reselect=reselect,
        _oauth_config=oauth_config,
    )

    if envelope.status == "success":
        if isinstance(envelope.data, dict):
            envelope.data["auth_type"] = "oauth"
            envelope.data["oauth_site_type"] = site_type
            envelope.data["token_expires_at"] = sts.expiration_iso
        if continuation_id:
            delete_oauth_continuation(self.config.state_dir, continuation_id)
    elif envelope.status == "pending" and envelope.agent_hints:
        if continuation_id:
            # An explicit project in a resume command should make another
            # selection round impossible.  Fail closed instead of creating
            # a chain of opaque continuation states.
            raise ValidationError(
                "OAuth continuation did not resolve project selection.",
                suggestion="Restart OAuth login and choose one project action exactly as returned.",
            )
        continuation_id, expires_at = save_oauth_continuation(
            self.config.state_dir,
            target_config_path=target_path,
            site_type=site_type,
            tokens=tokens,
            sts=sts,
        )
        base_tokens = self._auth_action_prefix(target_path)
        base_tokens.extend(
            [
                "auth",
                "login",
                "--oauth",
                "--oauth-continuation",
                continuation_id,
                "--site-type",
                site_type,
            ]
        )
        if no_browser:
            base_tokens.append("--no-browser")
        if catalog_endpoint:
            base_tokens.extend(["--catalog-endpoint", catalog_endpoint])
        if no_validate:
            base_tokens.append("--no-validate")

        projects = envelope.data.get("projects", []) if isinstance(envelope.data, dict) else []
        envelope.agent_hints.actions = self._project_selection_actions(
            base_tokens,
            projects,
            title_prefix="Complete OAuth login with",
        )
        envelope.agent_hints.warnings.append(
            "OAuth authorization is preserved in owner-only local state for "
            "10 minutes; choose one project action before it expires."
        )
        envelope.metadata["continuation_expires_at_unix"] = expires_at
    return envelope


def auth_login_proxy(
    self, *, project: str, endpoint: str,
    region_name: "str | None" = None, tunnel_endpoint: "str | None" = None,
    no_validate: bool = False, target_config_path: "Path | None" = None,
) -> Envelope:
    """Save an explicit, credential-free egress authentication configuration."""
    target_path = target_config_path or default_global_config_path()
    auth = AuthConfig(provider="proxy", project=project, endpoint=endpoint,
                      region_name=region_name, tunnel_endpoint=tunnel_endpoint)
    resolved = resolve_auth_connection(self.config, auth_override=auth)
    if no_validate:
        identity = {"authenticated": None, "configured": True,
                    "validation_status": "configuration_only", "auth_type": "proxy",
                    "identity_source": "egress_proxy", "project": resolved.project,
                    "endpoint": resolved.endpoint}
        warnings = ["Configuration saved without remote validation; run agent doctor --online."]
    else:
        identity, warnings = self._validate_auth_config(auth)
    # A failed identity check must leave the previous login untouched.
    migrate_legacy_session_override(target_path)
    persist_login_config(target_path, auth=auth)
    envelope = Envelope(
        command="auth.login-proxy", status="success",
        data={"identity": identity,
              "persistence": {"saved": True, "validated": not no_validate}},
        metadata={"config_path": str(target_path)},
        agent_hints=AgentHints(actions=[action("auth.whoami")], warnings=warnings),
    )
    self.log("auth.login-proxy", envelope.status, envelope.metadata)
    return envelope


def auth_login_external(
    self,
    *,
    process_command: 'str',
    process_timeout: 'int' = 60,
    project: 'str | None' = None,
    endpoint: 'str | None' = None,
    region_name: 'str | None' = None,
    tunnel_endpoint: 'str | None' = None,
    no_validate: 'bool' = False,
    target_config_path: 'Path | None' = None,
) -> 'Envelope':
    """Save external-process-based login configuration.

    The *process_command* is a shell command that outputs credential
    JSON to stdout.  See :class:`ExternalCredentialProvider` for the
    expected JSON format.
    """
    target_path = target_config_path or default_global_config_path()
    existing_payload = load_config_mapping(target_path) if target_path.exists() else {}
    existing_auth = AuthConfig.from_mapping(existing_payload.get("auth", {}) or {})

    external_cfg = ExternalAuthConfig(
        process_command=process_command,
        process_timeout=min(max(process_timeout, 1), 600),
    )

    # Merge with existing auth
    new_auth = AuthConfig(
        provider="external",
        project=project or existing_auth.project,
        endpoint=endpoint or existing_auth.endpoint,
        region_name=region_name or existing_auth.region_name,
        tunnel_endpoint=tunnel_endpoint or existing_auth.tunnel_endpoint,
        catalog_endpoint=existing_auth.catalog_endpoint,
        ncs=existing_auth.ncs,
        external=external_cfg,
    )

    # Resolve and validate the candidate entirely in memory. A failed
    # credential helper or remote identity probe must not replace a working
    # login already stored at ``target_path``.
    warnings: list[str] = []
    resolved_auth: ResolvedAuthConnection | None = None
    owner_display_name: str | None = None
    resolved_auth = resolve_auth_connection(self.config, auth_override=new_auth)
    if not no_validate:
        try:
            odps = resolved_auth.create_client()
            result = odps.execute_security_query(
                "whoami",
                project=resolved_auth.project,
            )
        except Exception as exc:
            raise translate_odps_error(exc, "whoami") from exc
        if isinstance(result, dict):
            owner_display_name = result.get("DisplayName")

    # Commit only after local shape resolution and, by default, the remote
    # identity probe have succeeded.
    migrate_legacy_session_override(target_path)
    persist_login_config(target_path, auth=new_auth)

    suppressed_env_fields = (
        getattr(resolved_auth, "suppressed_env_vars", []) if resolved_auth is not None else []
    )
    if suppressed_env_fields:
        warnings.append(
            f"{len(suppressed_env_fields)} environment variable(s) are set but ignored because "
            "an explicit external auth provider is configured."
        )

    if no_validate:
        payload = {
            "authenticated": None,
            "configured": True,
            "validation_status": "configuration_only",
            "backend": "odps",
            "auth_type": "external",
            "identity_source": "config_file",
            "principal_display": None,
            "principal_masked": None,
            "project": new_auth.project,
            "region": new_auth.region_name,
            "endpoint": new_auth.endpoint,
            "credential_process_configured": True,
            "process_timeout_seconds": external_cfg.process_timeout,
            "saved": True,
            "validated": False,
        }
    else:
        payload = {
            "authenticated": True,
            "configured": True,
            "validation_status": "verified",
            "backend": "odps",
            "auth_type": "external",
            "identity_source": "config_file",
            "principal_display": owner_display_name or mask_access_id(resolved_auth.access_id),
            "principal_masked": mask_access_id(resolved_auth.access_id),
            "project": resolved_auth.project,
            "region": resolved_auth.region_name,
            "endpoint": resolved_auth.endpoint,
            "credential_process_configured": True,
            "process_timeout_seconds": external_cfg.process_timeout,
            "saved": True,
            "validated": True,
        }

    try:
        ext_metadata = self._cache_metadata(
            project=new_auth.project or self.config.default_project,
            source="config",
        )
    except Exception as exc:
        # The auth config is already durably committed. Cache metadata is
        # only enrichment; it must never turn a successful login into a
        # failure that encourages the helper or remote probe to run again.
        ext_metadata = {
            "project": new_auth.project or self.config.default_project,
            "source": "config",
            "cache_available": None,
            "cache_age_seconds": None,
        }
        warnings.append(
            "Login succeeded, but local cache metadata was unavailable "
            f"({type(exc).__name__}). Authentication does not need to be repeated."
        )
    if not no_validate:
        ext_actions = [
            action("auth.whoami", data=payload, metadata=ext_metadata),
            action("meta.list-tables", data=payload, metadata=ext_metadata),
        ]
    else:
        ext_actions = [action("auth.whoami", data=payload, metadata=ext_metadata)]
    envelope = Envelope(
        command="auth.login-external",
        status="success",
        data=payload,
        metadata=ext_metadata,
        agent_hints=AgentHints(
            actions=ext_actions,
            warnings=warnings,
        ),
    )
    self.log("auth.login-external", envelope.status, envelope.metadata)
    return envelope


def auth_logout(
    self,
    *,
    target_config_path: 'Path | None' = None,
) -> 'Envelope':
    """Remove persisted auth state without changing project preferences."""
    from ..auth.settings import ODPS_ENV_ALIASES

    target_path = Path(
        os.path.abspath(
            os.fspath(target_config_path or default_global_config_path())
        )
    )
    auth_removed = False
    removed_fields: list[str] = []
    migrate_legacy_session_override(target_path)
    if target_path.exists():
        def clear_auth(payload: 'dict[str, Any]') -> 'bool | None':
            nonlocal auth_removed, removed_fields
            raw_auth = payload.get("auth")
            if isinstance(raw_auth, dict):
                removed_fields = sorted(str(key) for key in raw_auth)
                auth_removed = True
                payload.pop("auth", None)
            return None if auth_removed else False

        update_config_mapping(target_path, clear_auth)

    cache_cleanup_error: str | None = None
    try:
        cached_credentials_removed: int | None = self.cache.delete_kv_prefix(
            "ext_creds:"
        )
    except Exception as exc:  # local cache cleanup is best-effort during logout
        cached_credentials_removed = None
        cache_cleanup_error = str(exc) or type(exc).__name__
    auth_continuations_removed: int | None = None
    expired_auth_continuations_removed: int | None = None
    auth_continuation_cleanup_failures: int | None = None
    auth_continuation_cleanup_error: str | None = None
    try:
        from ..auth.continuation import clear_auth_continuations

        (
            auth_continuations_removed,
            expired_auth_continuations_removed,
            auth_continuation_cleanup_failures,
        ) = clear_auth_continuations(
            self.config.state_dir,
            target_config_path=target_path,
        )
    except Exception as exc:  # continuation cleanup is best-effort on logout
        auth_continuation_cleanup_error = str(exc) or type(exc).__name__
    environment_variables = sorted({
        name
        for field in (
            "access_id",
            "secret_access_key",
            "security_token",
            "external_process_command",
        )
        for name in ODPS_ENV_ALIASES[field]
        if os.environ.get(name)
    })
    remaining_auth_sources: list[str] = []
    for source in self.config.sources:
        resolved = source.resolve()
        if resolved == target_path or not resolved.exists():
            continue
        source_payload = load_config_mapping(resolved)
        if isinstance(source_payload.get("auth"), dict) and source_payload["auth"]:
            remaining_auth_sources.append(str(resolved))

    # Avoid retaining credentials in a long-lived in-process caller after
    # the persisted source and cache have been cleared.
    self.config.auth = AuthConfig()
    self.backend = None
    self.remote_jobs = False

    credentials_may_still_be_available = bool(
        environment_variables or remaining_auth_sources
    )
    warnings: list[str] = []
    if cache_cleanup_error:
        warnings.append(
            "Saved auth was removed, but cached temporary credentials could not be cleared: "
            + cache_cleanup_error
        )
    if auth_continuation_cleanup_error:
        warnings.append(
            "Saved auth was removed, but pending authentication continuations could not be cleared: "
            + auth_continuation_cleanup_error
        )
    elif auth_continuation_cleanup_failures:
        warnings.append(
            f"Saved auth was removed, but {auth_continuation_cleanup_failures} unreadable authentication continuation(s) could not be cleared."
        )
    if environment_variables:
        warnings.append(
            "Credential-related environment variables remain active in the current process: "
            + ", ".join(environment_variables)
            + ". The CLI cannot unset its parent shell environment."
        )
    if remaining_auth_sources:
        warnings.append(
            "Other loaded configuration files still contain auth settings: "
            + ", ".join(remaining_auth_sources)
            + ". Re-run auth logout with --config <path> for an exact file only after confirming it should be changed."
        )

    data = {
        "config_path": str(target_path),
        "config_auth_removed": auth_removed,
        "removed_fields": removed_fields,
        "cached_credentials_removed": cached_credentials_removed,
        "cache_cleanup_error": cache_cleanup_error,
        "auth_continuations_removed": auth_continuations_removed,
        "expired_auth_continuations_removed": expired_auth_continuations_removed,
        "auth_continuation_cleanup_failures": auth_continuation_cleanup_failures,
        "auth_continuation_cleanup_error": auth_continuation_cleanup_error,
        "environment_auth_variables": environment_variables,
        "remaining_auth_sources": remaining_auth_sources,
        "credentials_may_still_be_available": credentials_may_still_be_available,
    }
    envelope = Envelope(
        command="auth.logout",
        status="success",
        data=data,
        metadata={"config_sources": [str(path) for path in self.config.sources]},
        agent_hints=AgentHints(
            actions=[action("auth.whoami"), action("auth.login")],
            warnings=warnings,
        ),
    )
    self.log(
        "auth.logout",
        envelope.status,
        {
            "config_path": str(target_path),
            "config_auth_removed": auth_removed,
            "cached_credentials_removed": cached_credentials_removed,
            "auth_continuations_removed": auth_continuations_removed,
            "credentials_may_still_be_available": credentials_may_still_be_available,
        },
    )
    return envelope


def auth_whoami(self) -> 'Envelope':
    if self.backend is None:
        if not self.config.default_project:
            settings, sources, _ = resolve_odps_settings(self.config)
            if not settings.get("project") and infer_auth_provider(self.config, settings) == "sts_token":
                envelope = _projectless_sts_whoami(self, settings, sources)
                self.log("auth.whoami", envelope.status, envelope.metadata)
                return envelope
        try:
            self.backend = self._create_backend(self.config, cache=self._lazy_cache)
            self.remote_jobs = getattr(self.backend, "supports_remote_jobs", False)
        except ValidationError as exc:
            envelope = self._unauthenticated_whoami_envelope(warnings=[exc.message])
            self.log("auth.whoami", envelope.status, envelope.metadata)
            return envelope

    try:
        payload, warnings = self.backend.whoami_info(project=self.config.default_project)
    except MaxCError as exc:
        suppressed = getattr(getattr(self.backend, "resolved_auth", None), "suppressed_env_vars", [])
        extra_warnings = [exc.message]
        if suppressed:
            extra_warnings.append(
                f"{len(suppressed)} environment variable(s) are set but ignored because an explicit "
                f"auth provider is configured ({', '.join(suppressed)}). "
                f"To use environment variables, run `auth login --from-env` or unset the auth provider in config."
            )
        envelope = self._whoami_validation_failed_envelope(
            settings=getattr(self.backend, "settings", {}),
            auth_type=getattr(getattr(self.backend, "resolved_auth", None), "auth_type", "access_key"),
            identity_source=getattr(getattr(self.backend, "resolved_auth", None), "identity_source", "unknown"),
            warnings=extra_warnings,
        )
        self.log("auth.whoami", envelope.status, envelope.metadata)
        return envelope

    suppressed = getattr(getattr(self.backend, "resolved_auth", None), "suppressed_env_vars", [])
    if suppressed:
        warnings = list(warnings) + [
            f"{len(suppressed)} environment variable(s) are set but ignored because an explicit "
            f"auth provider is configured ({', '.join(suppressed)}). "
            f"To use environment variables, run `auth login --from-env` or unset the auth provider in config."
        ]
    whoami_metadata = {
            "project": self.config.default_project,
            "config_sources": [str(p) for p in self.config.sources],
        }
    envelope = Envelope(
        command="auth.whoami",
        status="success",
        data=payload,
        metadata=whoami_metadata,
        agent_hints=AgentHints(
            actions=[
                action("auth.can-i", data=payload, metadata=whoami_metadata),
                action("meta.list-tables", data=payload, metadata=whoami_metadata),
            ],
            warnings=warnings,
        ),
    )
    self.log("auth.whoami", envelope.status, envelope.metadata)
    return envelope


def _projectless_sts_whoami(
    self, settings: 'dict[str, str | None]', sources: 'dict[str, str]',
) -> 'Envelope':
    warnings: list[str] = []
    validation_status = "verified"
    try:
        auth = resolve_auth_connection(self.config, require_project=False)
    except ValidationError as exc:
        if (exc.context or {}).get("missing_fields") != ["endpoint"]:
            return self._unauthenticated_whoami_envelope(warnings=[exc.message])
        validation_status = "configuration_only"
        warnings.append("STS credentials are configured. Set a MaxCompute endpoint or region to verify them.")
    else:
        try:
            verify_regional_sts_identity(auth)
        except MaxCError as exc:
            validation_status = "failed"
            warnings.append(f"Regional MaxCompute identity verification failed ({exc.error_code}).")

    authenticated = validation_status == "verified"
    payload, identity_warnings = build_odps_identity_payload(
        client=None,
        settings=settings,
        identity_source=odps_identity_source(sources),
        auth_type="sts_token",
        token_expires_at=settings.get("token_expires_at"),
        authenticated=authenticated,
        validation_status=validation_status,
    )
    if authenticated:
        payload["validation_source"] = "ListProjects"
    return Envelope(
        command="auth.whoami",
        status="success",
        data=payload,
        metadata={"project": None, "config_sources": [str(path) for path in self.config.sources]},
        agent_hints=AgentHints(actions=[action("agent.context")], warnings=identity_warnings + warnings),
    )


def auth_can_i(
    self,
    *,
    object_name: 'str',
    object_type: 'str' = "Table",
    operation: 'str',
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    payload, warnings = self.backend.can_i_info(
        object_name=object_name,
        object_type=object_type,
        operation=operation,
        project=project or self.config.default_project,
        schema=schema,
    )
    cani_metadata = {
        "project": payload.get("project"),
        "schema": payload.get("schema"),
    }
    object_type = payload.get("object_type")
    if payload.get("allowed") and object_type == "Table":
        cani_actions = [
            action("query.cost", data=payload, metadata=cani_metadata),
            action("query.explain", data=payload, metadata=cani_metadata),
        ]
    elif payload.get("allowed") and object_type == "Project":
        cani_actions = [
            action("meta.list-schemas", data=payload, metadata=cani_metadata),
            action("meta.list-tables", data=payload, metadata=cani_metadata),
        ]
    elif payload.get("allowed") and object_type == "Schema":
        cani_actions = [
            action("meta.list-tables", data=payload, metadata=cani_metadata),
        ]
    elif payload.get("allowed"):
        cani_actions = []
    else:
        cani_actions = [action("auth.whoami", data=payload, metadata=cani_metadata)]
        if object_type == "Table":
            cani_actions.append(
                action("meta.describe", data=payload, metadata=cani_metadata)
            )
    envelope = Envelope(
        command="auth.can-i",
        status="success",
        data=payload,
        metadata=cani_metadata,
        agent_hints=AgentHints(actions=cani_actions, warnings=warnings),
    )
    self.log("auth.can-i", envelope.status, envelope.metadata)
    return envelope


def _validate_auth_config(
    self,
    auth: 'AuthConfig',
) -> 'tuple[dict[str, Any], list[str]]':
    resolved = resolve_auth_connection(self.config, auth_override=auth)
    client = resolved.create_client()

    try:
        result = client.execute_security_query("whoami", project=resolved.project)
    except Exception as exc:
        raise translate_odps_error(exc, "whoami") from exc
    owner_display_name = result.get("DisplayName") if isinstance(result, dict) else None

    return build_odps_identity_payload(
        client=client,
        settings=resolved.settings,
        identity_source=resolved.identity_source,
        auth_type=resolved.auth_type,
        token_expires_at=resolved.token_expires_at,
        project=resolved.project,
        owner_display_name=owner_display_name,
    )


def _unauthenticated_whoami_envelope(
    self,
    *,
    warnings: 'list[str] | None' = None,
) -> 'Envelope':
    payload = {
        "authenticated": False,
        "configured": False,
        "validation_status": "missing_configuration",
        "backend": "odps",
        "auth_type": None,
        "identity_source": "unknown",
        "principal_display": None,
        "principal_masked": None,
        "project": self.config.default_project or None,
        "region": self.config.default_region or None,
        "endpoint": self.config.auth.endpoint,
        "project_owner": None,
        "auth_options": build_auth_options(default_global_config_path()),
    }
    unauth_metadata = {
            "project": self.config.default_project,
            "config_sources": [str(p) for p in self.config.sources],
        }
    return Envelope(
        command="auth.whoami",
        status="success",
        data=payload,
        metadata=unauth_metadata,
        agent_hints=AgentHints(
            actions=[
                action("auth.login", data=payload, metadata=unauth_metadata),
                action("auth.login-external", data=payload, metadata=unauth_metadata),
            ],
            warnings=(warnings or ["No active MaxCompute credentials are configured."]),
        ),
    )


def _resolve_project_via_picker(
    self,
    inputs: '_PickerInputs',
) -> 'tuple[str | None, str | None, str | None, str | None, list[str]]':
    """Resolve (project, endpoint, region, tunnel, warnings) for auth login.

    Precedence (highest first):
      1. Explicit ``--project`` flag, ``MAXCOMPUTE_PROJECT`` env (only
         when ``--from-env`` was passed — gated like
         ``_resolve_login_value`` to avoid silent re-routing), or value
         already in the target config file. Picker is skipped.
      2. ``no_picker=True`` or non-TTY stdin → reuse the existing
         ``_resolve_login_value`` prompt path (today's behavior).
      3. TTY + missing project + picker viable → call the Catalog API
         via ``catalog_bootstrap`` and render an interactive picker. On
         any exception, fall back to the prompt path with a warning.

    Endpoint / region / tunnel are derived from the picked project's
    region ONLY when the user did not pass them explicitly — explicit
    user values always win.
    """
    provided_project = inputs.provided_project
    provided_endpoint = inputs.provided_endpoint
    provided_region = inputs.provided_region
    provided_tunnel = inputs.provided_tunnel
    env_settings = inputs.env_settings
    existing_auth = inputs.existing_auth
    from_env = inputs.from_env

    # 1. Explicit / env (gated on --from-env) / existing-config wins.
    #    --reselect bypasses the existing-config short-circuit so the
    #    picker re-opens even when a prior login saved auth.project.
    #    Explicit --project and --from-env env still win over --reselect.
    env_project = env_settings.get("project") if from_env else None
    existing_project_for_skip = None if inputs.reselect else existing_auth.project
    explicit_project = (
        (provided_project.strip() if provided_project and provided_project.strip() else None)
        or env_project
        or existing_project_for_skip
    )
    if explicit_project:
        return (
            explicit_project,
            provided_endpoint,
            provided_region,
            provided_tunnel,
            [],
        )

    from ..auth import catalog_bootstrap as _catalog_bootstrap

    # 2. Picker not viable (non-TTY or --no-picker).
    if inputs.no_picker or not inputs.allow_interactive or not sys.stdin.isatty():
        # Non-TTY + picker not disabled: list projects for structured output
        catalog_warning: str | None = None
        if not inputs.no_picker and not from_env:
            try:
                bootstrap_odps = _catalog_bootstrap.build_bootstrap_odps(
                    access_id=inputs.access_id,
                    secret_access_key=inputs.secret,
                    security_token=inputs.security_token,
                    endpoint=inputs.catalog_endpoint or provided_endpoint,
                )
                projects = _catalog_bootstrap.list_all_projects(bootstrap_odps)
                if projects:
                    raise ProjectPickerPending(projects)
            except ProjectPickerPending:
                raise
            except Exception as exc:
                catalog_warning = (
                    f"Could not list projects via Catalog API "
                    f"({type(exc).__name__}: {exc}). "
                    f"Falling back to saved/env config."
                )

        prompted = self._resolve_login_value(
            provided=None,
            env_value=env_settings.get("project"),
            existing_value=existing_auth.project,
            prompt="MaxCompute Project",
            required=True,
            secret=False,
            use_env=from_env,
        )
        warnings_out: list[str] = []
        if catalog_warning:
            warnings_out.append(catalog_warning)
        return (
            prompted,
            provided_endpoint,
            provided_region,
            provided_tunnel,
            warnings_out,
        )

    # 3. Try the catalog picker.
    warnings: list[str] = []
    try:
        bootstrap_odps = _catalog_bootstrap.build_bootstrap_odps(
            access_id=inputs.access_id,
            secret_access_key=inputs.secret,
            security_token=inputs.security_token,
            endpoint=inputs.catalog_endpoint or provided_endpoint,
        )
        projects = _catalog_bootstrap.list_all_projects(bootstrap_odps)
        if not projects:
            raise _catalog_bootstrap.NoProjectsError(
                "Catalog returned 0 projects for this AccessKey."
            )
        picked = _catalog_bootstrap.pick_project(projects, input_fn=input)
    except Exception as exc:  # noqa: BLE001 — any failure → manual fallback
        warnings.append(
            f"Could not list projects via Catalog API "
            f"({type(exc).__name__}: {exc}). Falling back to manual entry."
        )
        prompted = self._resolve_login_value(
            provided=None,
            env_value=None,
            existing_value=None,
            prompt="MaxCompute Project",
            required=True,
            secret=False,
            use_env=False,
        )
        return (
            prompted,
            provided_endpoint,
            provided_region,
            provided_tunnel,
            warnings,
        )

    # 4. Successful pick — derive endpoint/region/tunnel ONLY if user
    #    did not provide them explicitly.
    derived_endpoint = provided_endpoint or _catalog_bootstrap.region_to_endpoint(picked.region)
    derived_region = provided_region or picked.region
    derived_tunnel = provided_tunnel or _catalog_bootstrap.region_to_tunnel_endpoint(picked.region)
    # Only warn when no fallback (env/config) exists — otherwise the
    # downstream _resolve_login_value chain will fill it in silently.
    if not derived_endpoint and not env_settings.get("endpoint") and not existing_auth.endpoint:
        warnings.append(
            f"Picked project '{picked.project_id}' is in region "
            f"'{picked.region}', which is not in the known endpoint table. "
            "Please provide --endpoint."
        )
        # Leave derived_endpoint as None — _resolve_login_value will prompt.
    return (
        picked.project_id,
        derived_endpoint,
        derived_region,
        derived_tunnel,
        warnings,
    )


def _resolve_login_value(
    self,
    *,
    provided: 'str | None',
    env_value: 'str | None',
    existing_value: 'str | None',
    prompt: 'str',
    required: 'bool',
    secret: 'bool',
    use_env: 'bool',
) -> 'str | None':
    if provided is not None and provided.strip():
        return provided.strip()
    # Env vars are honored unconditionally — login reflects the current
    # shell's MaxCompute environment without the user having to opt in.
    # --from-env (use_env=True) becomes a hard assertion: if the env is
    # missing a required value, fail loudly rather than fall through to a
    # stale config or interactive prompt.
    if env_value:
        return env_value.strip()
    if use_env and required:
        raise ValidationError(
            f"--from-env was specified but the environment variable for '{prompt}' is not set.",
            suggestion="Set the required environment variables (ALIBABA_CLOUD_ACCESS_KEY_ID, "
            "ALIBABA_CLOUD_ACCESS_KEY_SECRET, MAXCOMPUTE_PROJECT, MAXCOMPUTE_ENDPOINT) "
            "or provide the values as CLI flags.",
        )
    if existing_value:
        return existing_value.strip()
    if not required:
        return None
    if not sys.stdin.isatty():
        return None

    if secret:
        value = getpass.getpass(f"{prompt}: ").strip()
    else:
        value = input(f"{prompt}: ").strip()
    return value or None


def _prompt_text(
    self,
    prompt: 'str',
    *,
    required: 'bool' = True,
    default: 'str | None' = None,
) -> 'str | None':
    if not sys.stdin.isatty():
        return default
    display_prompt = f"{prompt} [current: {default}]" if default else prompt
    value = input(f"{display_prompt}: ").strip()
    if value:
        return value
    if default:
        return default
    if required:
        raise ValidationError(f"{prompt} is required.")
    return None
