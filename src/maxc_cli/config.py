
import os
import re
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

import yaml

from .exceptions import ValidationError
from .state.files import resolve_path
from .state.permissions import (
    close_private_directory,
    fsync_private_directory,
    lock_file_descriptor,
    open_private_directory,
    open_private_file,
    open_private_file_at,
    replace_private_file_at,
    unlink_private_file_at,
)


@dataclass
class TableColumn:
    name: 'str'
    type: 'str'
    comment: 'str' = ""

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any]') -> "TableColumn":
        return cls(
            name=str(payload["name"]),
            type=str(payload.get("type", "string")),
            comment=str(payload.get("comment", "")),
        )


@dataclass
class TableDefinition:
    name: 'str'
    description: 'str'
    columns: 'list[TableColumn]' = field(default_factory=list)
    sample_rows: 'list[dict[str, Any]]' = field(default_factory=list)
    partitions: 'list[str]' = field(default_factory=list)
    upstream_tables: 'list[str]' = field(default_factory=list)
    downstream_tables: 'list[str]' = field(default_factory=list)
    partition_columns: 'list[TableColumn]' = field(default_factory=list)
    owner: 'str | None' = None
    created_at: 'str | None' = None
    updated_at: 'str | None' = None
    table_type: 'str | None' = None
    size_bytes: 'int | None' = None
    extra_metadata: 'dict[str, Any]' = field(default_factory=dict)
    last_metadata_modified_at: 'str | None' = None

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any]') -> "TableDefinition":
        return cls(
            name=str(payload["name"]),
            description=str(payload.get("description", "")),
            columns=[TableColumn.from_mapping(item) for item in payload.get("columns", [])],
            sample_rows=list(payload.get("sample_rows", [])),
            partitions=[str(item) for item in payload.get("partitions", [])],
            upstream_tables=[str(item) for item in payload.get("upstream_tables", [])],
            downstream_tables=[str(item) for item in payload.get("downstream_tables", [])],
            partition_columns=[
                TableColumn.from_mapping(item)
                for item in payload.get("partition_columns", [])
            ],
            owner=str(payload["owner"]) if payload.get("owner") is not None else None,
            created_at=(
                str(payload["created_at"]) if payload.get("created_at") is not None else None
            ),
            updated_at=(
                str(payload["updated_at"]) if payload.get("updated_at") is not None else None
            ),
            table_type=(
                str(payload["table_type"]) if payload.get("table_type") is not None else None
            ),
            size_bytes=(
                int(payload["size_bytes"]) if payload.get("size_bytes") is not None else None
            ),
            extra_metadata=dict(payload.get("extra_metadata", {})),
            last_metadata_modified_at=(
                str(payload["last_metadata_modified_at"]) if payload.get("last_metadata_modified_at") is not None else None
            ),
        )


@dataclass
class AgentConfig:
    auto_approve_cost_cu: 'float' = 10
    safety_mode: 'str' = "strict"
    audit_log: 'Path | None' = None


# BackendConfig removed - only ODPS backend is supported


@dataclass
class ExternalAuthConfig:
    """Generic external credential provider configuration.

    Runs an arbitrary command that outputs credential JSON to stdout.
    Compatible with the ODPS Console ``account_provider=external`` format.

    The command must output JSON with at least ``AccessKeyId`` and
    ``AccessKeySecret``.  ``SecurityToken`` and ``Expiration`` (ISO 8601)
    are optional but recommended for temporary credentials.
    """

    process_command: 'str | None' = None
    process_timeout: 'int' = 60

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any] | None') -> "ExternalAuthConfig":
        payload = payload or {}
        return cls(
            process_command=_optional_string(
                payload.get("process_command") or payload.get("command")
            ),
            process_timeout=int(payload.get("process_timeout", 60)),
        )

    def to_mapping(self) -> 'dict[str, Any]':
        payload: dict[str, Any] = {}
        if self.process_command:
            payload["process_command"] = self.process_command
        if payload:
            payload["process_timeout"] = self.process_timeout
        return payload

    def is_configured(self) -> 'bool':
        return bool(self.process_command)


@dataclass
class NcsAuthConfig:
    account_type: 'str | None' = None
    employee_id: 'str | None' = None
    account_name: 'str | None' = None
    app_name: 'str | None' = None
    process_command: 'str | None' = None
    process_timeout: 'int' = 20

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any] | None') -> "NcsAuthConfig":
        payload = payload or {}
        return cls(
            account_type=_optional_string(payload.get("account_type")),
            employee_id=_optional_string(payload.get("employee_id")),
            account_name=_optional_string(payload.get("account_name")),
            app_name=_optional_string(payload.get("app_name")),
            process_command=_optional_string(
                payload.get("process_command") or payload.get("command")
            ),
            process_timeout=int(payload.get("process_timeout", 20)),
        )

    def to_mapping(self) -> 'dict[str, Any]':
        payload: dict[str, Any] = {}
        if self.account_type:
            payload["account_type"] = self.account_type
        if self.employee_id:
            payload["employee_id"] = self.employee_id
        if self.account_name:
            payload["account_name"] = self.account_name
        if self.app_name:
            payload["app_name"] = self.app_name
        if self.process_command:
            payload["process_command"] = self.process_command
        if payload:
            payload["process_timeout"] = self.process_timeout
        return payload

    def is_configured(self) -> 'bool':
        return bool(
            self.process_command
            or self.employee_id
            or self.account_name
            or self.app_name
        )


@dataclass
class OAuthAuthConfig:
    """Browser OAuth login state (aliyun CLI ``--mode OAuth`` equivalent).

    Holds the OAuth token pair; the exchanged temporary STS triple is cached
    in the regular ``access_id``/``secret_access_key``/``security_token`` +
    ``token_expires_at`` fields of AuthConfig, mirroring how aliyun CLI writes
    exchanged credentials back into the profile.
    """

    site_type: 'str | None' = None  # "CN" or "INTL"
    access_token: 'str | None' = None
    refresh_token: 'str | None' = None
    access_token_expire: 'int | None' = None  # unix seconds

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any] | None') -> "OAuthAuthConfig":
        payload = payload or {}
        expire = payload.get("access_token_expire")
        return cls(
            site_type=_optional_string(payload.get("site_type")),
            access_token=_optional_string(payload.get("access_token")),
            refresh_token=_optional_string(payload.get("refresh_token")),
            access_token_expire=int(expire) if expire is not None else None,
        )

    def to_mapping(self) -> 'dict[str, Any]':
        payload: dict[str, Any] = {}
        if self.site_type:
            payload["site_type"] = self.site_type
        if self.access_token:
            payload["access_token"] = self.access_token
        if self.refresh_token:
            payload["refresh_token"] = self.refresh_token
        if self.access_token_expire is not None:
            payload["access_token_expire"] = self.access_token_expire
        return payload

    def is_configured(self) -> 'bool':
        return bool(self.access_token or self.refresh_token)


@dataclass
class AuthConfig:
    provider: 'str | None' = None
    access_id: 'str | None' = None
    secret_access_key: 'str | None' = None
    security_token: 'str | None' = None
    token_expires_at: 'str | None' = None
    project: 'str | None' = None
    endpoint: 'str | None' = None
    region_name: 'str | None' = None
    tunnel_endpoint: 'str | None' = None
    catalog_endpoint: 'str | None' = None
    ncs: 'NcsAuthConfig' = field(default_factory=NcsAuthConfig)
    external: 'ExternalAuthConfig' = field(default_factory=ExternalAuthConfig)
    oauth: 'OAuthAuthConfig' = field(default_factory=OAuthAuthConfig)

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any]') -> "AuthConfig":
        return cls(
            provider=_optional_string(payload.get("provider")),
            access_id=_optional_string(
                payload.get("access_id") or payload.get("access_key_id")
            ),
            secret_access_key=_optional_string(
                payload.get("secret_access_key") or payload.get("access_key_secret")
            ),
            security_token=_optional_string(
                payload.get("security_token") or payload.get("sts_token")
            ),
            token_expires_at=_optional_string(payload.get("token_expires_at")),
            project=_optional_string(payload.get("project")),
            endpoint=_optional_string(payload.get("endpoint")),
            region_name=_optional_string(
                payload.get("region_name") or payload.get("region")
            ),
            tunnel_endpoint=_optional_string(payload.get("tunnel_endpoint")),
            catalog_endpoint=_optional_string(payload.get("catalog_endpoint")),
            ncs=NcsAuthConfig.from_mapping(payload.get("ncs") if isinstance(payload.get("ncs"), dict) else None),
            external=ExternalAuthConfig.from_mapping(payload.get("external") if isinstance(payload.get("external"), dict) else None),
            oauth=OAuthAuthConfig.from_mapping(payload.get("oauth") if isinstance(payload.get("oauth"), dict) else None),
        )

    def to_mapping(self) -> 'dict[str, Any]':
        payload: dict[str, Any] = {}
        if self.provider:
            payload["provider"] = self.provider
        if self.access_id:
            payload["access_id"] = self.access_id
        if self.secret_access_key:
            payload["secret_access_key"] = self.secret_access_key
        if self.security_token:
            payload["security_token"] = self.security_token
        if self.token_expires_at:
            payload["token_expires_at"] = self.token_expires_at
        if self.project:
            payload["project"] = self.project
        if self.endpoint:
            payload["endpoint"] = self.endpoint
        if self.region_name:
            payload["region_name"] = self.region_name
        if self.tunnel_endpoint:
            payload["tunnel_endpoint"] = self.tunnel_endpoint
        if self.catalog_endpoint:
            payload["catalog_endpoint"] = self.catalog_endpoint
        if self.ncs.is_configured():
            payload["ncs"] = self.ncs.to_mapping()
        if self.external.is_configured():
            payload["external"] = self.external.to_mapping()
        if self.oauth.is_configured():
            payload["oauth"] = self.oauth.to_mapping()
        return payload


@dataclass
class McqaConfig:
    enabled: 'bool' = False
    version: 'str' = "v2"
    quota_name: 'str | None' = None
    fallback: 'bool' = True

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any] | None') -> "McqaConfig":
        payload = payload or {}
        return cls(
            enabled=bool(payload.get("enabled", False)),
            version=str(payload.get("version", "v2")),
            quota_name=_optional_string(payload.get("quota_name") or payload.get("quota")),
            fallback=bool(payload.get("fallback", True)),
        )

    def to_mapping(self) -> 'dict[str, Any]':
        payload: dict[str, Any] = {
            "enabled": self.enabled,
            "version": self.version,
            "fallback": self.fallback,
        }
        if self.quota_name:
            payload["quota_name"] = self.quota_name
        return payload


@dataclass
class McpConfig:
    """Access to the MaxCompute public MCP server.

    The enabled flag controls KB and MCP proxy commands. Job diagnosis selects
    the Gateway explicitly with --stream.
    """

    enabled: 'bool' = False
    endpoint: 'str | None' = None
    timeout_seconds: 'int' = 90
    endpoint_from_workspace: 'bool' = False

    @classmethod
    def from_mapping(cls, payload: 'dict[str, Any] | None') -> "McpConfig":
        payload = payload or {}
        timeout = payload.get("timeout_seconds", 90)
        try:
            timeout_seconds = int(timeout)
        except (TypeError, ValueError) as exc:
            raise ValidationError("`mcp.timeout_seconds` must be an integer.") from exc
        if timeout_seconds <= 0:
            raise ValidationError("`mcp.timeout_seconds` must be positive.")
        return cls(
            enabled=bool(payload.get("enabled", False)),
            endpoint=_optional_string(payload.get("endpoint")),
            timeout_seconds=timeout_seconds,
        )

    def to_mapping(self) -> 'dict[str, Any]':
        payload: dict[str, Any] = {
            "enabled": self.enabled,
            "timeout_seconds": self.timeout_seconds,
        }
        if self.endpoint:
            payload["endpoint"] = self.endpoint
        return payload


@dataclass
class MaxCConfig:
    default_project: 'str'
    default_schema: 'str | None'
    default_format: 'str'
    default_region: 'str'
    project_context: 'str'
    cost_threshold_cu: 'float'
    sensitive_columns: 'list[str]'
    masking_enabled: 'bool'
    agent: 'AgentConfig'
    auth: 'AuthConfig'
    state_dir: 'Path'
    cache_dir: 'Path'
    catalog: 'dict[str, TableDefinition]'
    sources: 'list[Path]'
    mcqa: 'McqaConfig' = field(default_factory=McqaConfig)
    mcp: 'McpConfig' = field(default_factory=McpConfig)
    mode: 'str' = "public"
    result_read_timeout: 'int' = 300
    # Only set in memory for this invocation, never loaded or saved from YAML.
    command_project: 'str | None' = None


def _optional_string(value: 'Any') -> 'str | None':
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _load_yaml_file(path: 'Path') -> 'dict[str, Any]':
    if not os.path.lexists(path):
        return {}
    if path.is_dir():
        return {}
    try:
        if _is_default_global_config(path):
            descriptor = open_private_file(path, os.O_RDONLY)
            with os.fdopen(descriptor, "r", encoding="utf-8") as handle:
                text = handle.read()
        else:
            text = path.read_text(encoding="utf-8")
        payload = yaml.safe_load(text) or {}
    except OSError as exc:
        raise ValidationError(
            f"Configuration file is unsafe or unreadable: {path}",
            suggestion=(
                "Use a regular owner-owned file. The default ~/.maxc/config.yaml "
                "must not be a symbolic link and is repaired to mode 0600 when loaded."
            ),
        ) from exc
    except yaml.YAMLError as exc:
        raise ValidationError(
            f"Configuration file contains invalid YAML: {path}",
            suggestion=f"Fix the syntax in {path}, or delete it and re-run `maxc auth login` to create a fresh config.",
        ) from exc
    if not isinstance(payload, dict):
        raise ValidationError(f"Invalid configuration file format: {path}")
    return payload


def default_global_config_path() -> 'Path':
    return Path.home() / ".maxc" / "config.yaml"


def _is_default_global_config(path: 'Path') -> 'bool':
    return Path(os.path.abspath(os.fspath(path))) == Path(
        os.path.abspath(os.fspath(default_global_config_path()))
    )


def _legacy_session_override_mapping() -> 'dict[str, Any]':
    """Read the pre-0.3 session override without mutating user state."""
    override_path = Path.home() / ".maxc" / "session_override.yaml"
    marker_path = Path.home() / ".maxc" / ".session_override_migrated"
    if marker_path.exists() or not override_path.exists() or override_path.is_dir():
        return {}
    try:
        override = yaml.safe_load(override_path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError):
        return {}
    if not isinstance(override, dict):
        return {}
    mapped: dict[str, Any] = {}
    if override.get("project"):
        mapped["default_project"] = str(override["project"])
    if override.get("schema"):
        mapped["default_schema"] = str(override["schema"])
    return mapped


def migrate_legacy_session_override(target_path: 'Path | None' = None) -> 'None':
    """One-shot migration: fold legacy ~/.maxc/session_override.yaml into ~/.maxc/config.yaml.

    The session_override mechanism was removed; existing users may still have a
    file on disk with project/schema selections. On the first explicit config
    write after upgrade we merge those into the global config file (preserving
    their effective values) and delete the override. Read-only commands merely
    overlay the legacy values in memory. A marker file records that migration
    ran, so a stale ``session_override.yaml`` that appears later (parallel
    install, manual creation) is cleaned up without re-folding values.
    """
    target = Path(target_path or default_global_config_path())
    if not _is_default_global_config(target):
        return

    override_path = Path.home() / ".maxc" / "session_override.yaml"
    marker_path = Path.home() / ".maxc" / ".session_override_migrated"

    if marker_path.exists():
        if override_path.exists() and not override_path.is_dir():
            try:
                override_path.unlink()
            except OSError:
                pass
        return

    # A fresh installation has no legacy state to migrate. Do not create a
    # marker (or even ~/.maxc) merely because a read-only command loaded the
    # configuration.
    if not override_path.exists() or override_path.is_dir():
        return

    try:
        override = yaml.safe_load(override_path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise ValidationError(
            f"Legacy session override `{override_path}` could not be parsed: {exc}",
            suggestion=(
                "Repair or back up the YAML file, then retry the explicit config "
                "write. The legacy file was preserved."
            ),
        ) from exc
    if not isinstance(override, dict):
        raise ValidationError(
            f"Legacy session override `{override_path}` must contain a YAML mapping, "
            f"not {type(override).__name__}.",
            suggestion=(
                "Convert it to project/schema mapping form or back it up and remove "
                "it manually. The legacy file was preserved."
            ),
        )

    def apply_legacy(config_payload: 'dict[str, Any]') -> 'None':
        if override.get("project"):
            config_payload["default_project"] = str(override["project"])
        if override.get("schema"):
            config_payload["default_schema"] = str(override["schema"])
        return None

    # The config replacement is durable before either migration marker or
    # source deletion. A parse/write failure therefore never consumes the only
    # copy of legacy state.
    update_config_mapping(target, apply_legacy)

    marker_directory = None
    try:
        marker_directory = open_private_directory(marker_path.parent)
        marker_descriptor = open_private_file_at(
            marker_directory,
            marker_path.name,
            os.O_WRONLY | os.O_TRUNC,
            create=True,
            display_path=marker_path,
        )
        try:
            os.write(marker_descriptor, b"migrated\n")
            os.fsync(marker_descriptor)
        finally:
            os.close(marker_descriptor)
        fsync_private_directory(marker_directory)
    except OSError as exc:
        raise ValidationError(
            f"Migrated legacy session values but could not persist `{marker_path}`: {exc}",
            suggestion=(
                "Fix permissions and retry. The original legacy override was preserved."
            ),
        ) from exc
    finally:
        if marker_directory is not None:
            close_private_directory(marker_directory)

    try:
        override_path.unlink()
    except FileNotFoundError:
        # A concurrent migration completed the same durable transition.
        pass
    except OSError as exc:
        raise ValidationError(
            f"Migrated legacy session values but could not remove `{override_path}`: {exc}",
            suggestion=(
                "The new config is durable. Fix permissions and retry so the stale "
                "legacy file can be removed safely."
            ),
        ) from exc


def load_config_mapping(path: 'Path') -> 'dict[str, Any]':
    return _load_yaml_file(path)


@contextmanager
def config_file_lock(path: 'Path') -> 'Generator[None, None, None]':
    """Serialize all read-modify-replace operations for one config file."""
    directory = open_private_directory(path.parent)
    lock_name = f".{path.name}.lock"
    descriptor = open_private_file_at(
        directory,
        lock_name,
        os.O_RDWR | os.O_APPEND,
        create=True,
        display_path=path.parent / lock_name,
    )
    try:
        with lock_file_descriptor(descriptor):
            yield
    finally:
        os.close(descriptor)
        close_private_directory(directory)


def _save_config_mapping_unlocked(path: 'Path', payload: 'dict[str, Any]') -> 'None':
    """Replace a config atomically; caller must hold :func:`config_file_lock`."""
    directory = open_private_directory(path.parent)
    temporary_name = f".{path.name}.{uuid4().hex}.tmp"
    temporary_exists = False
    try:
        descriptor = open_private_file_at(
            directory,
            temporary_name,
            os.O_WRONLY | os.O_EXCL,
            create=True,
            display_path=path.parent / temporary_name,
        )
        temporary_exists = True
        with os.fdopen(descriptor, "w", encoding="utf-8") as temporary:
            yaml.safe_dump(
                payload,
                temporary,
                allow_unicode=True,
                sort_keys=False,
            )
            temporary.flush()
            os.fsync(temporary.fileno())
        replace_private_file_at(
            directory,
            temporary_name,
            path.name,
        )
        temporary_exists = False
        fsync_private_directory(directory)
    finally:
        if temporary_exists:
            try:
                unlink_private_file_at(directory, temporary_name)
            except FileNotFoundError:
                pass
        close_private_directory(directory)


def save_config_mapping(path: 'Path', payload: 'dict[str, Any]') -> 'None':
    """Persist configuration atomically with owner-only file permissions.

    Authentication configuration can contain credentials.  Writing directly
    to the destination risks leaving a truncated YAML file if the process is
    interrupted.  A same-directory temporary file keeps ``os.replace`` atomic
    and also ensures a newly created file is never briefly world-readable.
    """
    with config_file_lock(path):
        _save_config_mapping_unlocked(path, payload)


def update_config_mapping(
    path: 'Path',
    updater: 'Callable[[dict[str, Any]], dict[str, Any] | bool | None]',
) -> 'dict[str, Any]':
    """Atomically load, update, and replace a configuration mapping."""
    with config_file_lock(path):
        payload = load_config_mapping(path) if os.path.lexists(path) else {}
        updated = updater(payload)
        if updated is False:
            return payload
        if updated is not None:
            if not isinstance(updated, dict):
                raise TypeError("Config updater must return a mapping, False, or None")
            payload = updated
        _save_config_mapping_unlocked(path, payload)
        return payload


def persist_login_config(
    target_path: 'Path',
    *,
    auth: 'AuthConfig',
) -> 'dict[str, Any]':
    def apply_login(payload: 'dict[str, Any]') -> 'None':
        payload["auth"] = auth.to_mapping()
        if auth.project:
            payload["default_project"] = auth.project
        if auth.region_name:
            payload["default_region"] = auth.region_name
        return None

    return update_config_mapping(target_path, apply_login)


def discover_config_files(cwd: 'Path', explicit_path: 'Path | None' = None) -> 'list[Path]':
    if explicit_path is not None:
        if not explicit_path.exists():
            raise ValidationError(f"Configuration file does not exist: {explicit_path}")
        return [Path(os.path.abspath(os.fspath(explicit_path)))]

    candidates = [
        Path.home() / ".maxc" / "config.yaml",
        cwd / ".maxc" / "config.yaml",
        cwd / ".maxc.yaml",
        cwd / ".maxc",
    ]
    paths: list[Path] = []
    for candidate in candidates:
        if candidate.exists() and not candidate.is_dir():
            paths.append(Path(os.path.abspath(os.fspath(candidate))))
    return paths


def _reject_untrusted_workspace_auth(
    source: 'Path',
    payload: 'dict[str, Any]',
) -> 'None':
    """Prevent an auto-discovered repository from selecting credential code.

    External/NCS providers execute local helper processes, and all auth
    providers can change which credentials and endpoints a command uses. A
    repository file is not an authorization boundary: merely entering a clone
    must never activate those settings. Users can keep auth in the owner-only
    global config, or select a trusted standalone config with ``--config``
    or ``MAXC_CONFIG``.
    """
    auth_payload = payload.get("auth")
    if auth_payload in (None, {}):
        return
    raise ValidationError(
        f"Automatically discovered workspace config cannot define `auth`: {source}",
        suggestion=(
            "Move authentication settings to ~/.maxc/config.yaml. To load a trusted "
            "standalone file, pass --config or set MAXC_CONFIG."
        ),
    )


_NCS_COMMAND_RE = re.compile(r"(?:^|[\s/\\'\"])ncs(?=$|[\s'\"])", re.IGNORECASE)


def _logs_in_with_ncs(auth: 'AuthConfig') -> bool:
    """NCS issues credentials for the internal deployment, so its login implies internal mode."""
    if (auth.provider or "").strip().lower() == "ncs":
        return True
    return any(
        command and _NCS_COMMAND_RE.search(command)
        for command in (auth.external.process_command, auth.ncs.process_command)
    )


def load_config(
    cwd: 'Path', explicit_path: 'Path | None' = None, *, user_only: bool = False
) -> 'MaxCConfig':
    merged: dict[str, Any] = {}
    mcp_endpoint_from_workspace = False
    global_source = Path(os.path.abspath(os.fspath(default_global_config_path())))
    sources = (
        [global_source] if user_only and explicit_path is None
        else discover_config_files(cwd, explicit_path)
    )
    legacy_override = (
        _legacy_session_override_mapping() if explicit_path is None and not user_only else {}
    )
    if legacy_override and global_source not in sources:
        # Model the legacy override as part of the user-level config so a
        # higher-precedence workspace config keeps its established precedence.
        merged = deep_merge(merged, legacy_override)
    for source in sources:
        source_payload = _load_yaml_file(source)
        if source == global_source and legacy_override:
            source_payload = deep_merge(source_payload, legacy_override)
        if explicit_path is None and source != global_source:
            _reject_untrusted_workspace_auth(source, source_payload)
            workspace_mcp = source_payload.get("mcp")
            if isinstance(workspace_mcp, dict) and "endpoint" in workspace_mcp:
                mcp_endpoint_from_workspace = True
        merged = deep_merge(merged, source_payload)

    env_project = (
        os.environ.get("MAXCOMPUTE_PROJECT")
        or os.environ.get("ODPS_PROJECT")
        or None
    )
    auth_payload = merged.get("auth", {}) or {}
    if not isinstance(auth_payload, dict):
        raise ValidationError("The `auth` configuration must be a mapping.")
    auth = AuthConfig.from_mapping(auth_payload)

    mcqa_payload = merged.get("mcqa", {}) or {}
    if not isinstance(mcqa_payload, dict):
        raise ValidationError("The `mcqa` configuration must be a mapping.")
    mcqa = McqaConfig.from_mapping(mcqa_payload)

    mcp_payload = merged.get("mcp", {}) or {}
    if not isinstance(mcp_payload, dict):
        raise ValidationError("The `mcp` configuration must be a mapping.")
    mcp = McpConfig.from_mapping(mcp_payload)
    mcp.endpoint_from_workspace = mcp_endpoint_from_workspace

    configured_mode = str(merged.get("mode") or "").strip().lower()
    if not configured_mode:
        mode = "internal" if _logs_in_with_ncs(auth) else "public"
    elif configured_mode in {"public", "internal"}:
        mode = configured_mode
    else:
        raise ValidationError("The `mode` configuration must be `public` or `internal`.")

    # Priority: env var > config file > auth > default.
    # Exception: when auth.provider is explicitly configured, auth.project takes
    # priority over env vars — env vars must not silently reroute to a different
    # project when the user has committed to a specific auth configuration.
    has_explicit_auth_provider = bool(auth.provider)
    default_project_value = merged.get("default_project")
    if env_project and not has_explicit_auth_provider:
        default_project = env_project
    elif default_project_value is not None:
        default_project = str(default_project_value)
    elif auth.project:
        default_project = auth.project
    elif env_project:
        # Fallback: env var still used when no auth.project is available
        default_project = env_project
    else:
        # An absent project is different from a project literally named
        # "demo_project". Keep it empty so preflight and recovery can ask for
        # a real project instead of issuing requests against an invented one.
        default_project = ""

    default_schema = _optional_string(merged.get("default_schema"))

    default_format = str(merged.get("default_format", "json"))
    configured_region = _optional_string(merged.get("default_region"))
    env_region = os.environ.get("MAXCOMPUTE_REGION")
    # The Alibaba Cloud CLI also exports its profile region as MAXCOMPUTE_REGION.
    # In that entry point it must not override a region from a MaxC config file.
    if os.environ.get("MAXC_CLI_NAME") == "aliyun maxc":
        maxc_region = configured_region or env_region
    else:
        maxc_region = env_region or configured_region
    default_region = auth.region_name or maxc_region or os.environ.get("ALIBABA_CLOUD_REGION") or ""
    result_read_timeout = merged.get("result_read_timeout", 300)
    if isinstance(result_read_timeout, bool) or not isinstance(result_read_timeout, int) or result_read_timeout <= 0:
        raise ValidationError("The `result_read_timeout` configuration must be a positive integer in seconds.")
    project_context = str(merged.get("project_context", "")).strip()
    cost_threshold_cu = float(merged.get("cost_threshold_cu", 50))
    masking_cfg = merged.get("masking", {}) or {}
    masking_enabled = bool(masking_cfg.get("enabled", False))
    sensitive_columns = [str(item) for item in merged.get("sensitive_columns", [])]
    sensitive_columns += [str(item) for item in masking_cfg.get("sensitive_patterns", [])]

    agent_payload = merged.get("agent", {}) or {}
    if not isinstance(agent_payload, dict):
        raise ValidationError("The `agent` configuration must be a mapping.")
    state_dir = resolve_path(
        merged.get("state_dir", "~/.maxc/state"),
        base_dir=cwd,
    )
    cache_dir = resolve_path(
        merged.get("cache_dir", "~/.maxc/cache"),
        base_dir=cwd,
    )
    audit_log = resolve_path(
        agent_payload.get("audit_log", str(state_dir / "audit.log")),
        base_dir=cwd,
    )
    agent = AgentConfig(
        auto_approve_cost_cu=float(agent_payload.get("auto_approve_cost_cu", 10)),
        safety_mode=str(agent_payload.get("safety_mode", "strict")),
        audit_log=audit_log,
    )

    tables = {}
    catalog_payload = merged.get("catalog", {}) or {}
    table_items = catalog_payload.get("tables", []) if isinstance(catalog_payload, dict) else []
    for item in table_items:
        table = TableDefinition.from_mapping(item)
        tables[table.name] = table


    return MaxCConfig(
        default_project=default_project,
        default_schema=default_schema,
        default_format=default_format,
        default_region=default_region,
        project_context=project_context,
        cost_threshold_cu=cost_threshold_cu,
        sensitive_columns=sensitive_columns,
        masking_enabled=masking_enabled,
        agent=agent,
        auth=auth,
        mcqa=mcqa,
        mcp=mcp,
        mode=mode,
        result_read_timeout=result_read_timeout,
        state_dir=state_dir,
        cache_dir=cache_dir,
        catalog=tables,
        sources=sources,
    )


def deep_merge(base: 'dict[str, Any]', override: 'dict[str, Any]') -> 'dict[str, Any]':
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged
