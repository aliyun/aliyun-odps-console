"""Resolve connection settings and describe the selected identity."""

from __future__ import annotations

import os
from typing import Any

from ..backends.fe.errors import translate_odps_error
from ..exceptions import (
    FeatureUnavailableError,
    ValidationError,
)


def environment_sts_account_id(auth):
    """Only consider the account hint alongside a complete environment STS or static-AK session."""
    auth_type = getattr(auth, "auth_type", None)
    sources = getattr(auth, "setting_sources", None) or {}
    if auth_type == "sts_token":
        required = ("access_id", "secret_access_key", "security_token")
    elif auth_type == "access_key":
        if sources.get("security_token") not in (None, "unset"):
            return None
        required = ("access_id", "secret_access_key")
    else:
        return None
    if not all(sources.get(field) == "environment" for field in required):
        return None
    return os.environ.get("MAXCOMPUTE_ACCOUNT_ID") or None


ODPS_ENV_ALIASES: dict[str, tuple[str, ...]] = {
    "access_id": (
        "ALIBABA_CLOUD_ACCESS_KEY_ID",
        "ODPS_ACCESS_ID",
        "ODPS_STS_ACCESS_KEY_ID",
        "ACCESS_KEY_ID",
    ),
    "secret_access_key": (
        "ALIBABA_CLOUD_ACCESS_KEY_SECRET",
        "ODPS_ACCESS_KEY",
        "ODPS_ACCESS_KEY_SECRET",
        "ODPS_STS_ACCESS_KEY_SECRET",
        "ACCESS_KEY_SECRET",
    ),
    "security_token": (
        "ALIBABA_CLOUD_SECURITY_TOKEN",
        "ODPS_STS_TOKEN",
        "SECURITY_TOKEN",
    ),
    "project": ("MAXCOMPUTE_PROJECT", "ODPS_PROJECT"),
    "endpoint": ("MAXCOMPUTE_ENDPOINT", "ODPS_ENDPOINT", "odps_endpoint"),
    "region_name": ("MAXCOMPUTE_REGION", "ALIBABA_CLOUD_REGION"),
    "tunnel_endpoint": ("MAXCOMPUTE_TUNNEL_ENDPOINT", "ODPS_TUNNEL_ENDPOINT"),
    "catalog_endpoint": ("MAXCOMPUTE_CATALOG_ENDPOINT",),
    "external_process_command": ("MAXCOMPUTE_EXTERNAL_PROCESS_COMMAND",),
    "external_process_timeout": ("MAXCOMPUTE_EXTERNAL_PROCESS_TIMEOUT",),
}


def load_odps_env() -> dict[str, str | None]:
    """Load ODPS settings from environment variables."""
    values: dict[str, str | None] = {}
    for field, aliases in ODPS_ENV_ALIASES.items():
        value = None
        for alias in aliases:
            candidate = os.environ.get(alias)
            if candidate:
                value = candidate
                break
        values[field] = value
    return values


def validate_login_settings(
    *,
    settings: dict[str, str | None],
) -> tuple[dict[str, Any], list[str]]:
    """Validate login settings by attempting to create an ODPS client.

    Args:
        settings: ODPS connection settings (access_id, secret_access_key, project, endpoint, etc.)

    Returns:
        Tuple of (identity_payload, warnings)
    """
    from ..backends.request_context import configure_user_agent

    configure_user_agent()
    try:
        from odps import ODPS
        from odps.accounts import StsAccount
    except ImportError:
        raise FeatureUnavailableError("pyodps is not installed in the current environment.")

    auth_type = "sts_token" if settings.get("security_token") else "access_key"
    missing = missing_odps_settings(settings, auth_type=auth_type)
    if missing:
        raise ValidationError(
            f"auth login is missing required fields: {', '.join(missing)}.",
            suggestion="Provide the missing values via flags, --from-env, or interactive prompts.",
        )

    try:
        if auth_type == "sts_token":
            account = StsAccount(
                settings["access_id"],
                settings["secret_access_key"],
                settings["security_token"],
            )
            client = ODPS(
                account,
                project=settings["project"],
                endpoint=settings["endpoint"],
                region_name=settings.get("region_name") or None,
                tunnel_endpoint=settings.get("tunnel_endpoint") or None,
            )
        else:
            client = ODPS(
                access_id=settings["access_id"],
                secret_access_key=settings["secret_access_key"],
                project=settings["project"],
                endpoint=settings["endpoint"],
                region_name=settings.get("region_name") or None,
                tunnel_endpoint=settings.get("tunnel_endpoint") or None,
            )
    except Exception as exc:
        raise translate_odps_error(exc) from exc

    return build_odps_identity_payload(
        client=client,
        settings=settings,
        identity_source="config_file",
        auth_type=auth_type,
        token_expires_at=settings.get("token_expires_at"),
    )


def _build_ncs_process_command_from_settings(settings: dict[str, str | None]) -> str | None:
    """Derive an ``ncs create credential …`` command from the flat settings
    dict produced by :func:`resolve_odps_settings`.  Used during the
    transparent NCS→External migration so that old ``provider: ncs``
    configs continue to work without a separate code path.
    """
    import shlex
    account_type = (settings.get("ncs_account_type") or "").strip().lower()
    if account_type == "user":
        eid = settings.get("ncs_employee_id")
        if not eid:
            return None
        return f"ncs create credential odpsuser --employee-id {shlex.quote(eid)} -o template -t odpscmd"
    if account_type == "account":
        name = settings.get("ncs_account_name")
        if not name:
            return None
        return f"ncs create credential odpsaccount --account-name {shlex.quote(name)} -o template -t odpscmd"
    if account_type == "app":
        name = settings.get("ncs_app_name")
        if not name:
            return None
        return f"ncs create credential odpsapp --app-name {shlex.quote(name)} -o template -t odpscmd"
    return None


def resolve_odps_settings(
    config,
    auth_override=None,
    *,
    derive_endpoint=True,
) -> tuple[dict[str, str | None], dict[str, str], list[str]]:
    """Resolve ODPS settings from config and environment variables.

    Returns (settings, sources, suppressed_env_vars).

    suppressed_env_vars lists env var names that were present but ignored
    because an explicit auth provider is configured in the config file.
    When a provider is explicitly configured, env vars do not override any
    auth settings — use ``auth login --from-env`` or ``session set`` instead.
    """
    auth = auth_override or config.auth
    values = auth.to_mapping()
    settings: dict[str, str | None] = {
        "provider": values.get("provider"),
        "access_id": values.get("access_id"),
        "secret_access_key": values.get("secret_access_key"),
        "security_token": values.get("security_token"),
        "token_expires_at": values.get("token_expires_at"),
        "project": values.get("project"),
        "endpoint": values.get("endpoint"),
        "region_name": values.get("region_name"),
        "tunnel_endpoint": values.get("tunnel_endpoint"),
        "catalog_endpoint": values.get("catalog_endpoint"),
        "ncs_process_command": values.get("ncs", {}).get("process_command") if isinstance(values.get("ncs"), dict) else None,
        "ncs_account_type": values.get("ncs", {}).get("account_type") if isinstance(values.get("ncs"), dict) else None,
        "ncs_employee_id": values.get("ncs", {}).get("employee_id") if isinstance(values.get("ncs"), dict) else None,
        "ncs_account_name": values.get("ncs", {}).get("account_name") if isinstance(values.get("ncs"), dict) else None,
        "ncs_app_name": values.get("ncs", {}).get("app_name") if isinstance(values.get("ncs"), dict) else None,
        "ncs_process_timeout": str(values.get("ncs", {}).get("process_timeout")) if isinstance(values.get("ncs"), dict) and values.get("ncs", {}).get("process_timeout") is not None else None,
        "external_process_command": values.get("external", {}).get("process_command") if isinstance(values.get("external"), dict) else None,
        "external_process_timeout": str(values.get("external", {}).get("process_timeout")) if isinstance(values.get("external"), dict) and values.get("external", {}).get("process_timeout") is not None else None,
    }

    # ------------------------------------------------------------------
    # NCS → External migration (runtime, transparent)
    # ------------------------------------------------------------------
    # Old configs with `provider: ncs` are normalized to `external` so
    # that a single code path (ExternalCredentialProvider + kv_store
    # cache) handles both.  This block runs before any downstream
    # provider inference, so nothing else needs to know about "ncs".
    _provider_raw = (settings.get("provider") or "").strip().lower()
    if _provider_raw == "ncs":
        ncs_cmd = settings.get("ncs_process_command")
        # If ncs_process_command is absent but we have account_type +
        # identifier, derive the command (same logic as the old
        # build_ncs_process_command_from_config).
        if not ncs_cmd and settings.get("ncs_account_type"):
            ncs_cmd = _build_ncs_process_command_from_settings(settings)
        if ncs_cmd:
            settings["external_process_command"] = ncs_cmd
            ncs_timeout = settings.get("ncs_process_timeout")
            if ncs_timeout and not settings.get("external_process_timeout"):
                settings["external_process_timeout"] = ncs_timeout
        settings["provider"] = "external"

    sources: dict[str, str] = {
        key: "config_file" if value else "unset"
        for key, value in settings.items()
    }

    env_settings = load_odps_env()
    suppressed_env_vars: list[str] = []

    if sources.get("provider") == "config_file":
        # User explicitly configured an auth provider via `auth login`.
        # Env vars must not silently override the saved
        # config — only env-var-based auth (Path B) is supposed to use them.
        # Collect which env vars are set so callers can surface a warning.
        for field, env_value in env_settings.items():
            if env_value:
                suppressed_env_vars.append(field)
    else:
        for field, env_value in env_settings.items():
            if env_value and field != "region_name":
                settings[field] = env_value
                sources[field] = "environment"

    # Resolve the connection and signed OpenAPI calls from the same region.
    if not settings["region_name"] and getattr(config, "default_region", None):
        settings["region_name"] = config.default_region
        sources["region_name"] = (
            "environment" if config.default_region == env_settings.get("region_name") else "config_file"
        )
    if settings["region_name"] == env_settings.get("region_name") and "region_name" in suppressed_env_vars:
        suppressed_env_vars.remove("region_name")

    if auth_override is None and getattr(config, "command_project", None):
        settings["project"] = config.command_project
        sources["project"] = "command_line"

    # The wrapper passes the selected Alibaba Cloud profile's region. Derive
    # the public data-plane endpoint only when no endpoint was selected.
    if derive_endpoint and not settings.get("endpoint") and settings.get("region_name"):
        from .catalog_bootstrap import region_to_endpoint

        settings["endpoint"] = region_to_endpoint(settings["region_name"])
        if settings["endpoint"]:
            sources["endpoint"] = sources.get("region_name", "config_file")

    return settings, sources, suppressed_env_vars


def odps_identity_source(sources: dict[str, str]) -> str:
    required_sources = {
        value for key, value in sources.items()
        if key in {"access_id", "secret_access_key", "security_token", "project", "endpoint"} and value != "unset"
    }
    if required_sources == {"environment"}:
        return "environment"
    if required_sources == {"config_file"}:
        return "config_file"
    if required_sources:
        return "mixed"
    return "unknown"


def missing_odps_settings(
    settings: dict[str, str | None],
    *,
    auth_type: str = "access_key",
    require_project: bool = True,
) -> list[str]:
    connection = ["project", "endpoint"] if require_project else ["endpoint"]
    required = ["access_id", "secret_access_key", *connection]
    if auth_type == "proxy":
        return [name for name in connection if not settings.get(name)]
    if auth_type == "sts_token":
        required.append("security_token")
    if auth_type == "external":
        missing = [name for name in connection if not settings.get(name)]
        if not settings.get("external_process_command"):
            missing.append("external_process_command")
        return missing
    return [name for name in required if not settings.get(name)]


def build_odps_identity_payload(
    *,
    client: Any | None,
    settings: dict[str, str | None],
    identity_source: str,
    auth_type: str = "access_key",
    token_expires_at: str | None = None,
    project: str | None = None,
    owner_display_name: str | None = None,
    authenticated: bool = True,
    configured: bool = True,
    validation_status: str = "verified",
) -> tuple[dict[str, Any], list[str]]:
    target_project = project or settings.get("project")
    access_id = (
        getattr(getattr(client, "account", None), "access_id", None)
        if client is not None
        else None
    ) or settings.get("access_id")
    masked_access_id = mask_access_id(access_id) if access_id else None

    # Prefer the owner display name when available from the whoami API.
    # Fall back to a masked access key id when the display name is unavailable.
    principal_display = owner_display_name or masked_access_id

    warnings = []
    if not owner_display_name and access_id:
        warnings.append("Principal display name was unavailable; falling back to a masked access key id.")
    if identity_source == "mixed":
        warnings.append("Connection settings came from both environment variables and config files; environment values take precedence.")

    payload = {
        "authenticated": authenticated,
        "configured": configured,
        "validation_status": validation_status,
        "backend": "odps",
        "auth_type": auth_type,
        "identity_source": identity_source,
        "principal_display": principal_display,
        "principal_masked": masked_access_id,
        "project": target_project,
        "region": settings.get("region_name"),
        "endpoint": settings.get("endpoint"),
        "project_owner": owner_display_name,
    }
    if token_expires_at:
        payload["token_expires_at"] = token_expires_at

    return payload, warnings


def mask_access_id(value: str | None) -> str | None:
    if not value:
        return None
    if len(value) <= 8:
        return "*" * len(value)
    return f"{value[:4]}***{value[-4:]}"
