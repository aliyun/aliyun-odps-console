
import hashlib
import json
import logging
import os
import shlex
import shutil
import subprocess
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from ..config import AuthConfig, MaxCConfig, load_config_mapping
from ..exceptions import FeatureUnavailableError, ValidationError
from .settings import missing_odps_settings, odps_identity_source, resolve_odps_settings

logger = logging.getLogger(__name__)


def _oauth_persist_path(config: 'MaxCConfig') -> 'Path | None':
    """Return the highest-precedence source that owns the active OAuth state."""
    sources = list(getattr(config, "sources", None) or [])
    provider_fallback: Path | None = None
    for source in reversed(sources):
        try:
            payload = load_config_mapping(source)
        except Exception:
            continue
        raw_auth = payload.get("auth")
        if not isinstance(raw_auth, dict):
            continue
        if str(raw_auth.get("provider") or "").strip().lower() == "oauth":
            provider_fallback = source
        raw_oauth = raw_auth.get("oauth")
        if isinstance(raw_oauth, dict) and any(
            raw_oauth.get(field)
            for field in ("access_token", "refresh_token", "site_type")
        ):
            return source
    if provider_fallback is not None:
        return provider_fallback
    return sources[-1] if sources else None


@dataclass
class ResolvedAuthConnection:
    auth_type: 'str'
    provider: 'str'
    project: 'str | None'
    endpoint: 'str'
    region_name: 'str | None'
    tunnel_endpoint: 'str | None'
    catalog_endpoint: 'str | None'
    access_id: 'str | None'
    secret_access_key: 'str | None'
    security_token: 'str | None'
    token_expires_at: 'str | None'
    identity_source: 'str'
    settings: 'dict[str, str | None]'
    setting_sources: 'dict[str, str]'
    suppressed_env_vars: 'list[str]'
    account: 'Any | None' = None

    _MINIMUM_PYODPS = "0.12.0"

    def openapi_account(self):
        """Resolve signing material without starting a PyODPS session."""
        if self.provider == "external":
            # CredentialProviderAccount normally loads this on the first FE request.
            from odps.accounts import StsAccount

            credential = self.account.provider.get_credential()
            return StsAccount(credential.get_access_key_id(), credential.get_access_key_secret(),
                              credential.get_security_token())
        return self.account if self.account is not None else self

    def create_client(self):
        from ..backends.enterprise_tls import configure_enterprise_tls_env
        from ..backends.request_context import configure_user_agent

        # requests resolves SSL_CERT_FILE when a Session is constructed, so
        # this must run before ODPS builds its REST and tunnel clients.
        configure_enterprise_tls_env()
        configure_user_agent()
        try:
            from odps import ODPS

            from ..backends.fe.request import TableDataRestClient
        except ImportError as exc:
            raise FeatureUnavailableError("pyodps is not installed in the current environment.") from exc

        self._check_pyodps_version()

        kwargs = {
            "project": self.project,
            "endpoint": self.endpoint,
            "region_name": self.region_name or None,
            "rest_client_cls": TableDataRestClient,
        }
        if self.tunnel_endpoint:
            kwargs["tunnel_endpoint"] = self.tunnel_endpoint
        if self.catalog_endpoint:
            kwargs["catalog_endpoint"] = self.catalog_endpoint
        if self.account is not None:
            return ODPS(self.account, **kwargs)
        return ODPS(
            access_id=self.access_id,
            secret_access_key=self.secret_access_key,
            **kwargs,
        )

    @classmethod
    def _check_pyodps_version(cls):
        import odps

        try:
            from packaging.version import Version
        except ImportError:
            return
        try:
            installed = Version(odps.__version__.split("+")[0])
        except Exception:
            return
        if installed < Version(cls._MINIMUM_PYODPS):
            raise FeatureUnavailableError(
                f"pyodps {odps.__version__} is too old (need >={cls._MINIMUM_PYODPS}). "
                f"Run: pip install --upgrade pyodps"
            )

    def create_catalog_client(self, odps_client=None):
        """Create a pyodps_catalog Client for Catalog API access (optional).

        This is an **optional** advanced path.  The primary Catalog API
        path in maxc-cli uses ``ODPS.catalog_rest`` directly (no extra
        deps).  This method is kept for callers that prefer the typed
        SDK client.

        Catalog endpoint resolution order:
        1. Explicit ``catalog_endpoint`` in config / env var
        2. Auto-routing via pyodps: ``odps_client.catalog_endpoint``
           (internally calls ``GET {odps_endpoint}/catalogapi`` then
           falls back to region-based default)
        3. Return None if neither is available

        Args:
            odps_client: Optional ODPS instance.  When provided (and no
                explicit catalog_endpoint is configured), its
                ``catalog_endpoint`` property is used — this triggers
                pyodps built-in auto-routing (GET /catalogapi → region
                fallback → cached).

        Returns:
            pyodps_catalog.Client instance, or None if the SDK is not
            installed or catalog endpoint is unavailable.
        """
        if self.provider == "proxy":
            return None
        try:
            from maxcompute_tea_openapi import models as open_api_models
            from pyodps_catalog.client import Client as CatalogClient
        except ImportError:
            return None

        endpoint = self.catalog_endpoint

        # Auto-routing: delegate to pyodps ODPS.catalog_endpoint
        # which calls GET {odps_endpoint}/catalogapi internally,
        # then falls back to region-based default pattern.
        if not endpoint and odps_client is not None:
            try:
                endpoint = odps_client.catalog_endpoint
            except Exception:
                endpoint = None

        if not endpoint:
            return None

        config = open_api_models.Config(
            access_key_id=self.access_id or "",
            access_key_secret=self.secret_access_key or "",
            endpoint=endpoint,
        )
        if self.security_token:
            config.security_token = self.security_token
        return CatalogClient(config)


def auth_settings_available(config: 'MaxCConfig') -> 'bool':
    settings, _, _suppressed = resolve_odps_settings(config)
    provider = infer_auth_provider(config, settings)
    try:
        if provider == "proxy":
            return not missing_odps_settings(settings, auth_type="proxy")
        if provider == "sts_token":
            return not missing_odps_settings(settings, auth_type="sts_token")
        if provider == "external":
            return not missing_odps_settings(settings, auth_type="external")
        if provider == "oauth":
            return config.auth.oauth.is_configured() and not missing_odps_settings(
                settings, auth_type="access_key"
            )
        return not missing_odps_settings(settings, auth_type="access_key")
    except ValidationError:
        return False


def resolve_auth_connection(
    config: 'MaxCConfig',
    *,
    auth_override: 'AuthConfig | None' = None,
    cache: 'Any | None' = None,
    background_timeout: 'float | None' = None,
    require_project: bool = True,
) -> 'ResolvedAuthConnection':
    settings, sources, suppressed_env_vars = resolve_odps_settings(config, auth_override=auth_override)
    provider = infer_auth_provider(config, settings, auth_override=auth_override)

    if provider == "proxy":
        missing = missing_odps_settings(settings, auth_type="proxy", require_project=require_project)
        if missing:
            raise ValidationError(
                f"Proxy authentication is missing required fields: {', '.join(missing)}.",
                suggestion="Run `auth login-proxy --project <project> --odps-endpoint <endpoint>`.",
            )
        from .proxy import ProxyAccount

        # Never retain stale credentials or helper configuration in this mode.
        connection_fields = {"provider", "project", "endpoint", "region_name",
                             "tunnel_endpoint", "catalog_endpoint"}
        settings = {key: value if key in connection_fields else None
                    for key, value in settings.items()}
        return ResolvedAuthConnection(
            auth_type="proxy", provider="proxy",
            project=settings["project"], endpoint=settings["endpoint"],
            region_name=settings.get("region_name"),
            tunnel_endpoint=settings.get("tunnel_endpoint"),
            catalog_endpoint=settings.get("catalog_endpoint"),
            access_id=None, secret_access_key=None, security_token=None,
            token_expires_at=None, identity_source="egress_proxy",
            settings=settings, setting_sources=sources,
            suppressed_env_vars=suppressed_env_vars, account=ProxyAccount(),
        )

    if provider == "external":
        missing = missing_odps_settings(settings, auth_type="external", require_project=require_project)
        if missing:
            raise ValidationError(
                f"External authentication is missing required fields: {', '.join(missing)}.",
                suggestion="Provide project, endpoint, and external.process_command in config before using the external provider.",
            )
        account = build_external_account(settings, cache=cache, background_timeout=background_timeout)
        return ResolvedAuthConnection(
            auth_type="external",
            provider="external",
            project=settings["project"] or config.default_project,
            endpoint=settings["endpoint"] or "",
            region_name=settings.get("region_name"),
            tunnel_endpoint=settings.get("tunnel_endpoint"),
            catalog_endpoint=settings.get("catalog_endpoint"),
            access_id=None,
            secret_access_key=None,
            security_token=None,
            token_expires_at=None,
            identity_source=odps_identity_source(sources),
            settings=settings,
            setting_sources=sources,
            suppressed_env_vars=suppressed_env_vars,
            account=account,
        )

    if provider == "sts_token":
        missing = missing_odps_settings(settings, auth_type="sts_token", require_project=require_project)
        if missing:
            raise ValidationError(
                f"STS authentication is missing required fields: {', '.join(missing)}.",
                suggestion=(
                    "Pass `--project <project>` on the data command; "
                    "or specify `maxc auth login --reuse-auth --project <project> "
                    "--odps-endpoint <endpoint>`."
                    if set(missing) <= {"project", "endpoint"}
                    else "Provide access_id, secret_access_key, security_token, project, and endpoint."
                ),
                context={"missing_fields": missing},
            )
        try:
            from odps.accounts import StsAccount
        except ImportError as exc:
            raise FeatureUnavailableError("pyodps is not installed in the current environment.") from exc

        account = StsAccount(
            settings["access_id"],
            settings["secret_access_key"],
            settings["security_token"],
        )
        return ResolvedAuthConnection(
            auth_type="sts_token",
            provider="sts_token",
            project=settings["project"] or config.default_project,
            endpoint=settings["endpoint"] or "",
            region_name=settings.get("region_name"),
            tunnel_endpoint=settings.get("tunnel_endpoint"),
            catalog_endpoint=settings.get("catalog_endpoint"),
            access_id=settings.get("access_id"),
            secret_access_key=settings.get("secret_access_key"),
            security_token=settings.get("security_token"),
            token_expires_at=settings.get("token_expires_at"),
            identity_source=odps_identity_source(sources),
            settings=settings,
            setting_sources=sources,
            suppressed_env_vars=suppressed_env_vars,
            account=account,
        )

    if provider == "oauth":
        # Lazy import keeps the base import graph free of webbrowser/socket.
        from .oauth import ensure_oauth_sts

        auth = auth_override or config.auth
        # Persist refreshed/rotated tokens only when resolving from the real
        # config file (not for in-memory auth_override probes).
        if background_timeout is None:
            persist_path = _oauth_persist_path(config) if auth_override is None else None
            sts = ensure_oauth_sts(auth, config_path=persist_path)
        else:
            sts = ensure_oauth_sts(auth, allow_refresh=False)

        required = ("project", "endpoint") if require_project else ("endpoint",)
        oauth_settings = {**settings, "project": settings.get("project") or config.default_project}
        missing = [name for name in required if not oauth_settings.get(name)]
        if missing:
            raise ValidationError(
                "OAuth login is incomplete: project or endpoint missing.",
                suggestion="Pass `--project <project>` on the data command, or use `maxc auth login --reuse-auth` to configure a default.",
                context={"missing_fields": missing},
            )
        try:
            from odps.accounts import StsAccount
        except ImportError as exc:
            raise FeatureUnavailableError("pyodps is not installed in the current environment.") from exc

        account = StsAccount(sts.access_key_id, sts.access_key_secret, sts.security_token)
        return ResolvedAuthConnection(
            auth_type="oauth",
            provider="oauth",
            project=settings["project"] or config.default_project,
            endpoint=settings["endpoint"] or "",
            region_name=settings.get("region_name"),
            tunnel_endpoint=settings.get("tunnel_endpoint"),
            catalog_endpoint=settings.get("catalog_endpoint"),
            access_id=sts.access_key_id,
            secret_access_key=sts.access_key_secret,
            security_token=sts.security_token,
            token_expires_at=sts.expiration_iso,
            identity_source="oauth",
            settings=settings,
            setting_sources=sources,
            suppressed_env_vars=suppressed_env_vars,
            account=account,
        )

    missing = missing_odps_settings(settings, auth_type="access_key", require_project=require_project)
    if missing:
        raise ValidationError(
            f"MaxCompute connection settings are incomplete: {', '.join(missing)}.",
            suggestion=(
                "Pass `--project <project>` on the data command; "
                "or specify --project <project> --odps-endpoint <endpoint>."
                if set(missing) <= {"project", "endpoint"}
                else "Run `maxc auth login` or set the required environment variables."
            ),
            context={"missing_fields": missing},
        )
    return ResolvedAuthConnection(
        auth_type="access_key",
        provider="access_key",
        project=settings["project"] or config.default_project,
        endpoint=settings["endpoint"] or "",
        region_name=settings.get("region_name"),
        tunnel_endpoint=settings.get("tunnel_endpoint"),
        catalog_endpoint=settings.get("catalog_endpoint"),
        access_id=settings.get("access_id"),
        secret_access_key=settings.get("secret_access_key"),
        security_token=None,
        token_expires_at=settings.get("token_expires_at"),
        identity_source=odps_identity_source(sources),
        settings=settings,
        setting_sources=sources,
        suppressed_env_vars=suppressed_env_vars,
    )


def infer_auth_provider(
    config: 'MaxCConfig',
    settings: 'dict[str, str | None]',
    *,
    auth_override: 'AuthConfig | None' = None,
) -> 'str':
    auth = auth_override or config.auth
    explicit = (auth.provider or settings.get("provider") or "").strip().lower()
    if explicit in {"access_key", "sts_token", "sts", "external", "oauth", "proxy"}:
        if explicit == "sts":
            return "sts_token"
        return explicit
    # "ncs" is normalized to "external" in resolve_odps_settings, but
    # handle it here as a safety net for direct callers.
    if explicit == "ncs":
        return "external"
    # OAuth login caches the exchanged STS triple on the same AuthConfig, so
    # this check must run before the security_token heuristic below.
    if auth.oauth.is_configured():
        return "oauth"
    if settings.get("security_token"):
        return "sts_token"
    if auth.external.is_configured() or settings.get("external_process_command"):
        return "external"
    # Old NCS config fields — if only ncs fields are present (and no
    # explicit external_process_command), treat as external.
    if auth.ncs.is_configured() or settings.get("ncs_process_command"):
        return "external"
    return "access_key"


@dataclass
class SimpleTempCredential:
    access_key_id: 'str'
    access_key_secret: 'str'
    security_token: 'str | None'
    expires_at: 'datetime | None' = field(default=None)

    def get_access_key_id(self) -> 'str':
        return self.access_key_id

    def get_access_key_secret(self) -> 'str':
        return self.access_key_secret

    def get_security_token(self) -> 'str | None':
        return self.security_token


def parse_ncs_credential_output(stdout: 'str') -> 'dict[str, str]':
    text = stdout.strip()
    if not text:
        raise ValidationError("ncs returned an empty credential payload.")

    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        payload = None

    if isinstance(payload, dict):
        normalized = _normalize_credential_mapping(payload)
        if normalized:
            return normalized

    mapping: dict[str, str] = {}
    for line in text.splitlines():
        candidate = line.strip()
        if not candidate or candidate.startswith("#"):
            continue
        if candidate.startswith("export "):
            candidate = candidate[len("export ") :]
        if "=" not in candidate:
            continue
        key, value = candidate.split("=", 1)
        mapping[key.strip()] = value.strip().strip('"').strip("'")

    normalized = _normalize_credential_mapping(mapping)
    if normalized:
        return normalized

    raise ValidationError(
        "Unable to parse credentials returned by ncs.",
        suggestion="Ensure the ncs process command prints access key id, secret, and security token values.",
    )


def _normalize_credential_mapping(payload: 'dict[str, Any]') -> 'dict[str, str] | None':
    candidates = {
        "access_key_id": [
            "AccessKeyId",
            "accessKeyId",
            "access_key_id",
            "ACCESS_KEY_ID",
            "ODPS_STS_ACCESS_KEY_ID",
            "ALIBABA_CLOUD_ACCESS_KEY_ID",
        ],
        "access_key_secret": [
            "AccessKeySecret",
            "accessKeySecret",
            "access_key_secret",
            "ACCESS_KEY_SECRET",
            "ODPS_STS_ACCESS_KEY_SECRET",
            "ALIBABA_CLOUD_ACCESS_KEY_SECRET",
        ],
        "security_token": [
            "SecurityToken",
            "securityToken",
            "security_token",
            "SECURITY_TOKEN",
            "ODPS_STS_TOKEN",
            "ALIBABA_CLOUD_SECURITY_TOKEN",
        ],
        "expires_at": [
            "Expiration",
            "expiration",
            "expires_at",
            "ExpiredTime",
            "expiredTime",
        ],
    }

    normalized: dict[str, str] = {}
    for target, keys in candidates.items():
        for key in keys:
            value = payload.get(key)
            if value:
                normalized[target] = str(value).strip()
                break

    if {"access_key_id", "access_key_secret"} <= set(normalized):
        return normalized
    return None


def list_ncs_accounts(account_type: 'str') -> 'dict[str, Any]':
    normalized = account_type.strip().lower()
    ncs_path = shutil.which("ncs")
    if ncs_path is None:
        raise FeatureUnavailableError(
            "ncs CLI is not installed or not available on PATH.",
            suggestion="Install ncs before listing ncs-backed MaxCompute accounts.",
        )

    commands = {
        "user": [
            ncs_path,
            "list",
            "authorizations",
            "odpsuser",
            "-o",
            "custom-columns=BUC_USER_ID:.extension.bucUserId,BUC_USER_TYPE:.extension.bucUserType,BUC_ACCOUNT_NAME:.extension.bucDomainAccount",
        ],
        "account": [
            ncs_path,
            "list",
            "authorizations",
            "odpsaccount",
            "--scenario",
            "app",
            "-o",
            "custom-columns=accountName:.extension.accountName",
        ],
        "app": [
            ncs_path,
            "list",
            "authorizations",
            "odpsapp",
            "-o",
            "custom-columns=AppName:.extension.appName",
        ],
    }
    if normalized not in commands:
        raise ValidationError("ncs account type must be one of: user, account, app.")

    result = subprocess.run(
        commands[normalized],
        shell=False,
        capture_output=True,
        text=True,
        timeout=20,
    )
    if result.returncode != 0:
        raise FeatureUnavailableError(
            "ncs failed while listing available accounts.",
            suggestion=(result.stderr or "Check the ncs CLI setup.").strip(),
        )

    lines = [line.rstrip() for line in result.stdout.splitlines() if line.strip()]
    return {
        "account_type": normalized,
        "raw_lines": lines,
        "raw_output": result.stdout,
    }


def build_auth_options(config_path: 'Path | None' = None) -> 'list[dict[str, Any]]':
    options = [
        {
            "type": "oauth",
            "description": "Authenticate in the browser via Alibaba Cloud OAuth (Authorization Code + PKCE); credentials refresh automatically. Requires a RAM admin to have installed the official-cli OAuth application.",
            "command": "auth login --oauth",
        },
        {
            "type": "access_key",
            "description": "Authenticate with a long-lived access key.",
            "command": "auth login --from-env",
        },
        {
            "type": "sts_token",
            "description": "Authenticate with a temporary STS token.",
            "command": "auth login --security-token <token> --access-id <id> --secret-access-key <secret> --project <project> --endpoint <endpoint>",
        },
        {
            "type": "external",
            "description": "Authenticate through an external command (e.g. ncs).",
            "command": "auth login-external --process-command \"ncs create credential odpsuser --employee-id <id> -o template -t odpscmd\" --project <project> --endpoint <endpoint>",
            "requirements": ["ncs CLI or other credential command"],
        },
    ]
    if config_path is not None:
        for item in options:
            item["config_path"] = str(config_path)
    return options


# ---------------------------------------------------------------------------
# External credential provider  (generic process-command based)
# ---------------------------------------------------------------------------


class ExternalCredentialProvider:
    """Credential provider that runs an external command to obtain
    temporary credentials.

    This is the Python equivalent of the ODPS Console
    ``ExternalCredentialsProvider`` (Java).  The command must output JSON
    to stdout with at least ``AccessKeyId`` and ``AccessKeySecret``.
    ``SecurityToken`` and ``Expiration`` (ISO 8601) are optional but
    recommended for temporary credentials.

    Example output::

        {
            "AccessKeyId": "LTAI...",
            "AccessKeySecret": "abc...",
            "SecurityToken": "CAIS...",
            "Expiration": "2026-04-15T12:00:00Z"
        }

    The provider caches credentials both in-process and in the local
    kv_store (SQLite).  Because each ``maxc`` invocation is a new
    process, the in-process cache only helps within a single command;
    the kv_store cache avoids repeated ``process_command`` executions
    across invocations while the credential is still valid.

    The credential is refreshed 60 seconds before its ``Expiration``
    (if provided).  Credentials without an ``Expiration`` are **not**
    cached to kv_store — they could be long-lived AKs and caching
    them would risk staleness.
    """

    _EXPIRY_BUFFER_SECONDS = 60
    _KV_KEY_PREFIX = "ext_creds"

    def __init__(
        self,
        *,
        command: 'str',
        timeout: 'float' = 60,
        cache: 'Any | None' = None,
        noninteractive: bool = False,
    ) -> 'None':
        self.command = command
        self.timeout = min(timeout, 600)  # cap at 600 s, same as Java
        self.noninteractive = noninteractive
        self._cached: SimpleTempCredential | None = None
        self._lock = threading.Lock()
        self._cache = cache  # LocalCache instance (has get_kv / set_kv)
        self._kv_key = f"{self._KV_KEY_PREFIX}:{hashlib.sha256(command.encode()).hexdigest()[:16]}"

    def __deepcopy__(self, memo):
        # SDK option contexts must share credential refresh state and its lock.
        return self

    def _is_expired(self) -> 'bool':
        if self._cached is None:
            return True
        if self._cached.expires_at is None:
            return True
        cutoff = self._cached.expires_at - timedelta(seconds=self._EXPIRY_BUFFER_SECONDS)
        return datetime.now(timezone.utc) >= cutoff

    def _try_kv_store_hit(self) -> 'SimpleTempCredential | None':
        """Try to restore a credential from kv_store."""
        if self._cache is None:
            return None
        try:
            raw = self._cache.get_kv(self._kv_key)
            if not raw:
                return None
            payload = json.loads(raw)
            expires_at_str = payload.get("expires_at")
            if not expires_at_str:
                return None  # no expiry → don't trust kv cache
            expires_at = datetime.fromisoformat(expires_at_str.replace("Z", "+00:00"))
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            cutoff = expires_at - timedelta(seconds=self._EXPIRY_BUFFER_SECONDS)
            if datetime.now(timezone.utc) >= cutoff:
                return None  # expired
            return SimpleTempCredential(
                access_key_id=payload["access_key_id"],
                access_key_secret=payload["access_key_secret"],
                security_token=payload.get("security_token"),
                expires_at=expires_at,
            )
        except Exception:
            return None  # corrupt cache → ignore

    def _save_to_kv_store(self, cred: 'SimpleTempCredential') -> 'None':
        """Persist credential to kv_store (only if it has an expiry)."""
        if self._cache is None or cred.expires_at is None:
            return
        try:
            payload = {
                "access_key_id": cred.access_key_id,
                "access_key_secret": cred.access_key_secret,
                "security_token": cred.security_token,
                "expires_at": cred.expires_at.isoformat(),
            }
            self._cache.set_kv(self._kv_key, json.dumps(payload))
        except Exception:
            pass  # kv_store write failure is non-fatal

    def get_credential(self) -> 'SimpleTempCredential':
        try:
            return self._get_credential_inner()
        except Exception as exc:
            logger.warning("ExternalCredentialProvider.get_credential() failed: %s", exc)
            raise

    def _get_credential_inner(self) -> 'SimpleTempCredential':
        # 1. In-process cache (fast path)
        with self._lock:
            if not self._is_expired():
                return self._cached  # type: ignore[return-value]

        # 2. kv_store cache (cross-process)
        kv_hit = self._try_kv_store_hit()
        if kv_hit is not None:
            with self._lock:
                self._cached = kv_hit
            return kv_hit

        # 3. Execute process_command
        raw = self._run_command()
        payload = parse_ncs_credential_output(raw)  # reuse parser — same format

        expires_at: datetime | None = None
        raw_expiry = payload.get("expires_at")
        if raw_expiry:
            try:
                expires_at = datetime.fromisoformat(raw_expiry.replace("Z", "+00:00"))
                if expires_at.tzinfo is None:
                    expires_at = expires_at.replace(tzinfo=timezone.utc)
            except (ValueError, TypeError):
                expires_at = None

        cred = SimpleTempCredential(
            access_key_id=payload["access_key_id"],
            access_key_secret=payload["access_key_secret"],
            security_token=payload.get("security_token"),
            expires_at=expires_at,
        )

        # Persist to kv_store if there's an expiry (temporary credential)
        self._save_to_kv_store(cred)

        with self._lock:
            self._cached = cred
        return cred

    def _run_command(self) -> 'str':
        if not self.command.strip():
            raise ValidationError("External credential command cannot be empty.")
        if os.name == "nt":
            # CreateProcess parses the command line on Windows. Passing the
            # string with shell=False preserves quoted executable paths without
            # involving cmd.exe.
            command: str | list[str] = self.command
        else:
            try:
                command = shlex.split(self.command)
            except ValueError as exc:
                raise ValidationError(
                    "External credential command has invalid quoting.",
                    suggestion=(
                        "Provide one executable and its arguments; shell pipelines "
                        "and redirections are not supported."
                    ),
                ) from exc
            if not command:
                raise ValidationError("External credential command cannot be empty.")
        stdin = {"stdin": subprocess.DEVNULL} if self.noninteractive else {}
        try:
            proc = subprocess.run(
                command,
                shell=False,
                capture_output=True,
                text=True,
                timeout=self.timeout,
                **stdin,
            )
        except subprocess.TimeoutExpired:
            raise ValidationError(
                f"External credential command timed out after {self.timeout}s.",
                suggestion="Increase `external.process_timeout` in config, "
                "or check the command for hangs.",
            )
        except OSError as exc:
            raise ValidationError(
                "External credential helper could not be started.",
                suggestion=(
                    "Verify that the configured executable exists and is runnable. "
                    "Shell pipelines, redirections, and shell built-ins are not supported."
                ),
            ) from exc
        if proc.returncode != 0:
            raise ValidationError(
                f"External credential command exited with code {proc.returncode}.",
                suggestion=(
                    "Run the configured credential helper directly in a secure terminal. "
                    "Its command and stderr are intentionally omitted from CLI output because "
                    "they may contain credentials."
                ),
            )
        return proc.stdout

    # pyodps CredentialProvider interface
    def get_access_id(self) -> 'str':
        return self.get_credential().access_key_id

    def get_access_key(self) -> 'str':
        return self.get_credential().access_key_secret

    def get_security_token(self) -> 'str | None':
        return self.get_credential().security_token

    # Alias: pyodps CredentialProviderAccount falls back to get_credentials()
    # when get_credential() raises, so both must exist.
    get_credentials = get_credential


def build_external_account(
    settings: 'dict[str, str | None]', *, cache: 'Any | None' = None,
    background_timeout: 'float | None' = None,
):
    """Build a pyodps Account backed by an ExternalCredentialProvider."""
    try:
        from odps.accounts import CredentialProviderAccount
    except ImportError as exc:
        raise FeatureUnavailableError("pyodps is not installed in the current environment.") from exc

    command = settings.get("external_process_command", "")
    if not command:
        raise ValidationError(
            "External authentication requires `external.process_command` in config.",
            suggestion="Add `external.process_command` to your config.yaml, "
            "or use `maxc auth login-external --process-command <cmd>`.",
        )

    timeout = int(settings.get("external_process_timeout") or 60)
    provider = ExternalCredentialProvider(
        command=command, cache=cache,
        timeout=min(timeout, background_timeout) if background_timeout is not None else timeout,
        noninteractive=background_timeout is not None,
    )
    return CredentialProviderAccount(provider)
