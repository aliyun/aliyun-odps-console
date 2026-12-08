"""Session operations."""

import os
from pathlib import Path
from typing import Any

from ..config import (
    default_global_config_path,
    migrate_legacy_session_override,
    update_config_mapping,
)
from ..exceptions import (
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    action,
)


def session_set(
    self,
    project: 'str | None' = None,
    schema: 'str | None' = None,
    *,
    target_config_path: 'Path | None' = None,
) -> 'Envelope':
    """Set default project and/or schema by writing to ~/.maxc/config.yaml.

    Mirrors `gcloud config set project` / `kubectl config use-context`: the
    change persists in the global config file. If a higher-precedence config
    (e.g., ./.maxc/config.yaml) shadows the value, a warning is emitted but
    the write still happens — the in-memory value is updated for the current
    invocation.

    When ``target_config_path`` is given (i.e. the user passed ``--config``),
    the write goes to that file instead, so a subsequent ``session show
    --config <same>`` round-trips correctly.
    """
    target_path = target_config_path or default_global_config_path()

    changes: list[str] = []
    warnings: list[str] = []

    if project:
        if self.backend is not None:
            try:
                self.backend.get_project_info(project)
            except Exception as exc:
                raise ValidationError(
                    f"Unable to access project `{project}`: {exc}",
                    suggestion="Verify the project name and that the current identity has access.",
                ) from exc
        changes.append(f"project set to `{project}`")
        if self.config.auth.project and project != self.config.auth.project:
            warnings.append(
                f"Project (`{project}`) differs from the project saved in auth config "
                f"(`{self.config.auth.project}`). Operations will use `{project}`, but credentials "
                f"were configured for `{self.config.auth.project}`. Run `auth whoami` to verify access."
            )

    if schema:
        changes.append(f"schema set to `{schema}`")
    elif schema is not None:
        changes.append("schema cleared")

    def update_session(config_payload: 'dict[str, Any]') -> 'None':
        if project:
            config_payload["default_project"] = project
        if schema:
            config_payload["default_schema"] = schema
        elif schema is not None:
            config_payload.pop("default_schema", None)
        return None

    migrate_legacy_session_override(target_path)
    update_config_mapping(target_path, update_session)

    if project:
        self.config.default_project = project
        if self.backend is not None:
            self.backend.project = project
    if schema:
        self.config.default_schema = schema
    elif schema is not None:
        self.config.default_schema = None

    shadowing = self._find_shadowing_sources(
        target_path,
        keys=[k for k, v in [("default_project", project), ("default_schema", schema)] if v],
    )
    for src_path, key in shadowing:
        warnings.append(
            f"`{key}` is also set in `{src_path}` (higher precedence than `{target_path}`); "
            f"that file will continue to shadow this change. Edit it directly or remove the entry."
        )

    ss_data = {
        "project": self.config.default_project,
        "schema": self.config.default_schema,
        "config_path": str(target_path),
        "changes": changes,
    }
    ss_metadata: dict[str, Any] = {}
    envelope = Envelope(
        command="session.set",
        status="success",
        data=ss_data,
        metadata=ss_metadata,
        agent_hints=AgentHints(
            actions=[
                action("meta.list-tables", data=ss_data, metadata=ss_metadata),
                action("meta.list-schemas", data=ss_data, metadata=ss_metadata),
                action("session.show", data=ss_data, metadata=ss_metadata),
            ],
            warnings=warnings,
        ),
    )
    self.log("session.set", envelope.status, {"changes": changes})
    return envelope


def session_unset(
    self, *, target_config_path: 'Path | None' = None
) -> 'Envelope':
    """Remove default_project / default_schema from ~/.maxc/config.yaml.

    Project-level config files in the working directory are NOT modified, since
    they may be checked into version control. Edit those by hand if needed.

    When ``target_config_path`` is given (``--config``), unset operates on
    that file instead of the global one.
    """
    target_path = target_config_path or default_global_config_path()
    migrate_legacy_session_override(target_path)
    cleared: list[str] = []

    if target_path.exists():
        def clear_session(payload: 'dict[str, Any]') -> 'bool | None':
            for key in ("default_project", "default_schema"):
                if key in payload:
                    payload.pop(key)
                    cleared.append(key)
            return None if cleared else False

        update_config_mapping(target_path, clear_session)

    su_data = {
        "cleared": cleared,
        "config_path": str(target_path),
    }
    su_metadata: dict[str, Any] = {}
    envelope = Envelope(
        command="session.unset",
        status="success",
        data=su_data,
        metadata=su_metadata,
        agent_hints=AgentHints(
            actions=[
                action("session.show", data=su_data, metadata=su_metadata),
                action("session.set", data=su_data, metadata=su_metadata),
            ],
        ),
    )
    self.log("session.unset", envelope.status, {})
    return envelope


def session_show(
    self, *, target_config_path: 'Path | None' = None
) -> 'Envelope':
    """Show current session settings with source information.

    When ``target_config_path`` is given (``--config``), the reported
    ``config_path`` reflects that file, matching what ``session set
    --config <same>`` would write to.
    """
    config_path = target_config_path or default_global_config_path()

    env_project = os.environ.get("MAXCOMPUTE_PROJECT") or os.environ.get("ODPS_PROJECT")
    has_explicit_auth_provider = bool(self.config.auth.provider)
    if env_project and not has_explicit_auth_provider:
        project_source = "environment"
    else:
        project_source = "config_file"
    schema_source = "config_file"

    project_info = None
    project_info_warning = None
    if self.backend is not None:
        try:
            raw_info = self.backend.get_project_info(self.config.default_project)
            project_info = {k: (str(v) if v is not None else None) for k, v in raw_info.items()}
        except Exception:
            project_info_warning = "Could not fetch project info from backend"

    show_data = {
            "project": {
                "value": self.config.default_project,
                "source": project_source,
            },
            "schema": {
                "value": self.config.default_schema,
                "source": schema_source,
            },
            "config_path": str(config_path) if config_path.exists() else None,
            "project_info": project_info,
            "config_sources": [str(p) for p in self.config.sources],
        }
    show_metadata: dict[str, Any] = {}
    envelope = Envelope(
        command="session.show",
        status="success",
        data=show_data,
        metadata=show_metadata,
        agent_hints=AgentHints(
            actions=[
                action("meta.list-tables", data=show_data, metadata=show_metadata),
            ],
            warnings=[project_info_warning] if project_info_warning else [],
        ),
    )
    self.log("session.show", envelope.status, {})
    return envelope
