"""Discovery operations."""

import os
import sys
from typing import Any

from .. import __version__
from ..auth.providers import infer_auth_provider
from ..auth.settings import resolve_odps_settings
from ..models import (
    AgentHints,
    Envelope,
    action,
)
from ..runtime.invocation import current_cli_entry_point


def agent_context(self) -> 'Envelope':
    """Return environment context for Agent readiness check.

    This command is intentionally local-only. It reports configuration
    readiness without claiming that credentials or the backend were
    checked; use ``agent doctor --online`` for a live probe.
    """
    # Determine local configuration readiness. Constructing a PyODPS client
    # or reading ``client.project`` does not prove authentication or network
    # reachability, so this command deliberately never labels either as
    # checked. ``agent doctor --online`` owns that live claim.
    auth_cfg = self.config.auth
    # `aliyun maxc` may pass this non-secret hint after validating its
    # selected profile locally. It deliberately does not contain or cause
    # credential resolution: context remains offline, while avoiding a
    # false "not_configured" result when the wrapper owns authentication.
    aliyun_profile_configured = (
        os.environ.get("ALIBABA_CLOUD_MAXC_PROFILE_CONFIGURED") == "1"
    )
    effective_settings, _setting_sources, suppressed_env = resolve_odps_settings(
        self.config
    )
    inferred_provider = infer_auth_provider(self.config, effective_settings)
    auth_signal = bool(
        auth_cfg.provider
        or auth_cfg.oauth.is_configured()
        or auth_cfg.external.is_configured()
        or auth_cfg.ncs.is_configured()
        or effective_settings.get("access_id")
        or effective_settings.get("secret_access_key")
        or effective_settings.get("security_token")
        or effective_settings.get("external_process_command")
        or aliyun_profile_configured
    )
    provider = inferred_provider if auth_signal else ""

    access_id = effective_settings.get("access_id")
    secret = effective_settings.get("secret_access_key")
    security_token = effective_settings.get("security_token")
    has_project = bool(effective_settings.get("project") or self.config.default_project)
    # A region is useful routing metadata, but it is not itself a usable
    # MaxCompute service endpoint. Do not report readiness until the same
    # endpoint requirement used by backend construction is satisfied.
    has_endpoint = bool(effective_settings.get("endpoint"))
    if provider == "access_key":
        has_creds = bool(access_id and secret) or aliyun_profile_configured
    elif provider in {"sts", "sts_token"}:
        has_creds = bool(access_id and secret and security_token)
    elif provider == "ncs":
        has_creds = auth_cfg.ncs.is_configured()
    elif provider == "external":
        has_creds = bool(effective_settings.get("external_process_command"))
    elif provider == "oauth":
        has_creds = auth_cfg.oauth.is_configured()
    elif provider == "proxy":
        has_creds = True
    else:
        has_creds = False

    if auth_signal and has_creds and has_project and has_endpoint:
        auth_status = "configured"
    elif auth_signal:
        auth_status = "incomplete"
    else:
        auth_status = "not_configured"
    backend_reachable = None

    # Determine backend capabilities
    capabilities = {
        "remote_jobs": getattr(self.backend, "supports_remote_jobs", True) if self.backend else True,
        "cost_check": getattr(self.backend, "supports_cost_check", True) if self.backend else True,
        # This is local routing information only, not a DataWorks access check.
        "lineage": bool(os.environ.get("MAXCOMPUTE_DATAWORKS_ENDPOINT") if self.config.mode == "internal"
                        else effective_settings.get("region_name")),
        # Reported from configuration only; probing the MCP endpoint would make
        # this local command reach the network.
        "knowledge_base": bool(self.config.mcp.enabled),
    }

    # Keep agent.context strictly local. Report Catalog search capability
    # from explicit configuration or the local routing cache; discovering
    # an endpoint through PyODPS may perform network I/O and belongs to a
    # real Catalog operation, not a readiness summary.
    if self.backend is not None:
        capabilities["catalog_search"] = bool(
            getattr(self.backend, "catalog_available", False)
        )
    else:
        capabilities["catalog_search"] = bool(
            self.config.auth.catalog_endpoint
        )

    ac_data = {
        "version": __version__,
        "min_cli_version": __version__,
        "min_python_version": "3.9",
        "python_version": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
        "entry_point": current_cli_entry_point(),
        "project": self.config.default_project,
        "region": effective_settings.get("region_name"),
        "backend": "odps",
        "backend_reachable": backend_reachable,
        "network_checked": False,
        "auth_status": auth_status,
        "project_context": self.config.project_context,
        "cost_threshold_cu": self.config.cost_threshold_cu,
        "sensitive_columns": self.config.sensitive_columns,
        "capabilities": capabilities,
    }
    ac_metadata = {
            "config_sources": [str(path) for path in self.config.sources],
            "state_dir": str(self.config.state_dir),
            "job_mode": "remote" if self.remote_jobs else "local" if self.backend is not None else "unknown",
        }
    envelope = Envelope(
        command="agent.context",
        status="success",
        data=ac_data,
        metadata=ac_metadata,
        agent_hints=AgentHints(
            actions=[
                action("agent.skill", data=ac_data, metadata=ac_metadata),
                action("meta.search", data=ac_data, metadata=ac_metadata),
                action("meta.list-tables", data=ac_data, metadata=ac_metadata),
            ],
            warnings=(
                [
                    "Environment-based MaxCompute settings are present but ignored because a saved auth provider owns the connection."
                ]
                if suppressed_env
                else []
            ),
        ),
    )
    return envelope


def agent_doctor(self, *, online: 'bool' = False) -> 'Envelope':
    """Run local readiness checks and, optionally, a live identity probe."""
    import os
    import sys

    context = self.agent_context()
    context_data = dict(context.data)
    writable_probe = self.config.state_dir
    while not writable_probe.exists() and writable_probe != writable_probe.parent:
        writable_probe = writable_probe.parent
    state_writable = writable_probe.is_dir() and os.access(writable_probe, os.W_OK)
    checks: list[dict[str, Any]] = [
        {
            "id": "python.version",
            "status": "pass" if sys.version_info >= (3, 9) else "fail",
            "detail": context_data["python_version"],
            "required": ">=3.9",
        },
        {
            "id": "config.loaded",
            "status": "pass" if self.config.sources else "warn",
            "detail": [str(path) for path in self.config.sources],
        },
        {
            "id": "state.writable",
            "status": "pass" if state_writable else "fail",
            "detail": {
                "target": str(self.config.state_dir),
                "checked_existing_parent": str(writable_probe),
            },
        },
        {
            "id": "auth.configured",
            "status": (
                "pass"
                if context_data["auth_status"] in {"configured", "authenticated"}
                else "fail"
            ),
            "detail": context_data["auth_status"],
        },
    ]

    identity: dict[str, Any] | None = None
    if online:
        whoami = self.auth_whoami()
        raw_identity = (
            whoami.data.get("identity")
            if isinstance(whoami.data, dict)
            else None
        )
        if isinstance(raw_identity, dict):
            identity = raw_identity
        elif isinstance(whoami.data, dict):
            # App methods hold pre-serialization data. auth.whoami is
            # wrapped under data.identity only when Envelope.to_dict()
            # normalizes the public JSON shape.
            identity = dict(whoami.data)
        else:
            identity = {}
        authenticated = bool(identity.get("authenticated"))
        checks.append({
            "id": "backend.identity",
            "status": "pass" if authenticated else "fail",
            "detail": {
                "authenticated": authenticated,
                "validation_status": identity.get("validation_status"),
                "auth_type": identity.get("auth_type"),
                "project": identity.get("project"),
            },
        })

    ready = all(check["status"] != "fail" for check in checks)
    local_ready = all(
        check["status"] != "fail"
        for check in checks
        if check["id"] != "backend.identity"
    )
    online_ready = bool(online and ready)
    failed_check_ids = [
        check["id"] for check in checks if check["status"] == "fail"
    ]
    if ready and not online:
        actions = [action("agent.doctor", data={"online": True})]
    elif ready:
        actions = [action("meta.list-tables", data=context_data)]
    elif "auth.configured" in failed_check_ids:
        actions = [action("auth.login")]
    elif online and "backend.identity" in failed_check_ids:
        actions = [action("auth.whoami"), action("agent.context")]
    else:
        actions = [action("agent.context")]
    envelope = Envelope(
        command="agent.doctor",
        status="success",
        data={
            "ready": ready,
            "local_ready": local_ready,
            "online_ready": online_ready,
            "readiness": (
                "online_ready"
                if online_ready
                else "locally_ready"
                if local_ready
                else "not_ready"
            ),
            "online": online,
            "failed_check_ids": failed_check_ids,
            "checks": checks,
            "context": context_data,
            "identity": identity,
        },
        metadata={"config_sources": [str(path) for path in self.config.sources]},
        agent_hints=AgentHints(actions=actions),
    )
    if online:
        self.log("agent.doctor", envelope.status, envelope.metadata)
    return envelope
