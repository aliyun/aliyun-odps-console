"""Auth command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser, bounded_int
from ..commands.resource import _add_native_security, _add_ops_command, _add_ops_write_commands
from ..exceptions import ValidationError
from ..presentation.help_format import AliyunRawTextFormatter
from ..presentation.results import _emit_envelope, _is_json_mode

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
    auth_parser = _make_parser(subparsers, "auth", "auth", help="Authentication and permission checks")
    auth_subparsers = _add_required_subparsers(auth_parser, dest="auth_command")

    auth_login = _make_parser(
        auth_subparsers,
        "login",
        "auth.login",
        help="Authenticate to MaxCompute with OAuth, an access key, or STS",
    )
    auth_login.add_argument("--access-id", "--access-key-id", dest="access_id", help="AccessKey ID")
    auth_login.add_argument(
        "--secret-access-key",
        "--access-key-secret",
        dest="secret_access_key",
        help="AccessKey Secret",
    )
    auth_login.add_argument("--security-token", help="STS security token")
    auth_login.add_argument(
        "--project",
        help="Target MaxCompute project (omit to pop an interactive picker over the catalog)",
    )
    auth_login.add_argument("--endpoint", "--odps-endpoint", dest="endpoint", help="MaxCompute endpoint URL (defaults from project/profile region)")
    auth_login.add_argument(
        "--reuse-auth", action="store_true",
        help="Select project/endpoint using existing credentials; save connection settings only",
    )
    auth_login.add_argument("--region", dest="region_name", help="MaxCompute region name")
    auth_login.add_argument("--tunnel-endpoint", help="Tunnel endpoint URL for data transfer")
    auth_login.add_argument(
        "--catalog-endpoint",
        default=None,
        help="Catalog endpoint URL for the bootstrap ODPS (override for non-China regions)",
    )
    auth_login.add_argument("--from-env", action="store_true", help="Use ALIBABA_CLOUD_ACCESS_KEY_ID and ALIBABA_CLOUD_ACCESS_KEY_SECRET, "
                               "plus ALIBABA_CLOUD_SECURITY_TOKEN for STS. Choose one of --from-env, --oauth, "
                               "--reuse-auth or explicit credentials. --site-type and --no-browser require --oauth")
    auth_login.add_argument(
        "--oauth",
        action="store_true",
        help=(
            "Authenticate in the browser via Alibaba Cloud OAuth (Authorization Code + PKCE), "
            "equivalent to `aliyun configure --mode OAuth`. Credentials refresh automatically."
        ),
    )
    auth_login.add_argument(
        "--oauth-continuation",
        help=argparse.SUPPRESS,
    )
    auth_login.add_argument(
        "--login-continuation",
        help=argparse.SUPPRESS,
    )
    auth_login.add_argument(
        "--site-type",
        choices=["CN", "INTL"],
        default=None,
        help="OAuth site type (default: CN)",
    )
    auth_login.add_argument(
        "--no-browser",
        action="store_true",
        help="Do not open the browser automatically; only print the sign-in URL",
    )
    auth_login.add_argument("--no-validate", action="store_true", help="Skip credential validation")
    auth_login.add_argument(
        "--no-picker",
        action="store_true",
        help="Disable the interactive catalog picker (CI escape hatch)",
    )
    auth_login.add_argument(
        "--reselect",
        action="store_true",
        help=(
            "Force the project picker even when a project is already saved in config "
            "(no effect with --project or --no-picker)."
        ),
    )
    auth_login.add_argument("--json", action="store_true", help="Output as JSON envelope")
    auth_login.set_defaults(handler=_handle_auth_login)

    auth_proxy = _make_parser(
        auth_subparsers, "login-proxy", "auth.login-proxy",
        help="Use a trusted egress proxy to inject credentials; do not sign requests locally",
    )
    auth_proxy.add_argument("--project", required=True, help="Target MaxCompute project")
    auth_proxy.add_argument("--odps-endpoint", "--endpoint", dest="endpoint", required=True, help="MaxCompute endpoint URL")
    auth_proxy.add_argument("--odps-region", "--region", dest="region_name", help="MaxCompute region")
    auth_proxy.add_argument("--tunnel-endpoint", help="Tunnel endpoint routed through the egress")
    auth_proxy.add_argument("--no-validate", action="store_true", help="Save without online identity validation")
    auth_proxy.add_argument("--json", action="store_true", help="Output as JSON envelope")
    auth_proxy.set_defaults(handler=_handle_auth_login_proxy)

    auth_login_external = _make_parser(
        auth_subparsers,
        "login-external",
        "auth.login-external",
        help="Authenticate to MaxCompute with an external credential helper",
    )
    auth_login_external.add_argument("--process-command", required=True, help="Executable and arguments, without shell expansion or pipes. Its stdout must be one "
                                      "JSON object containing AccessKeyId, AccessKeySecret and optionally SecurityToken")
    auth_login_external.add_argument("--process-timeout", type=bounded_int(1, 600), default=60, help="Timeout in seconds for the external command (default: 60, max: 600)")
    auth_login_external.add_argument("--project", help="Target MaxCompute project")
    auth_login_external.add_argument("--endpoint", help="MaxCompute endpoint URL")
    auth_login_external.add_argument("--region", dest="region_name", help="MaxCompute region name")
    auth_login_external.add_argument("--tunnel-endpoint", help="Tunnel endpoint URL for data transfer")
    auth_login_external.add_argument("--no-validate", action="store_true", help="Skip credential validation")
    auth_login_external.add_argument("--json", action="store_true", help="Output as JSON envelope")
    auth_login_external.set_defaults(handler=_handle_auth_login_external)

    auth_logout = _make_parser(
        auth_subparsers,
        "logout",
        "auth.logout",
        help="Remove saved MaxCompute credentials and cached temporary credentials",
    )
    auth_logout.add_argument("--json", action="store_true", help="Output as JSON envelope")
    auth_logout.set_defaults(handler=_handle_auth_logout)

    auth_whoami = _make_parser(
        auth_subparsers,
        "whoami",
        "auth.whoami",
        help="Validate and show the current MaxCompute identity",
    )
    auth_whoami.add_argument("--json", action="store_true", help="Output as JSON envelope")
    auth_whoami.set_defaults(handler=_handle_auth_whoami)

    _CAN_I_ACTIONS = [
        "Select", "Describe", "Alter", "Update", "Drop", "Download", "All",
        "Read", "Write", "List",
        "CreateTable", "CreateInstance", "CreateFunction", "CreateResource",
        "Execute", "Delete",
    ]
    _CAN_I_ACTIONS_LOWER = {a.lower(): a for a in _CAN_I_ACTIONS}
    _CAN_I_OBJECT_TYPES = ["Table", "Project", "Schema", "Function", "Resource", "Instance"]
    _CAN_I_OBJECT_TYPES_LOWER = {t.lower(): t for t in _CAN_I_OBJECT_TYPES}

    auth_can_i = _make_parser(
        auth_subparsers, "can-i", "auth.can-i",
        help="Check effective permissions on an ODPS object",
        description=(
            "Use the ODPS permission check for the current user. "
            "Supply --object or --table and --operation. For a control-plane check, specify --source control-plane, --project, a table and Select or Describe.\n"
            "\n"
            "Examples:\n"
            "  maxc permission can-i --source control-plane --project my_proj --table orders --operation Select\n"
            "  maxc permission can-i --table default.orders --operation Select\n"
            "  maxc permission can-i --table sales.orders --operation Select --project my_proj\n"
            "  maxc permission can-i --object sales --type Schema --operation Describe --project my_proj\n"
            "  maxc permission can-i --table default.orders --operation Update --project other_proj\n"
            "  maxc permission can-i --object my_proj --type Project --operation CreateTable\n"
            "  maxc permission can-i --object my_proj --type Project --operation CreateInstance\n"
        ),
        formatter_class=AliyunRawTextFormatter,
    )
    auth_can_i.add_argument("--object", "--table", required=True, dest="object_name",
                            help="Object name to check (table name, or project name when --type=Project)")
    auth_can_i.add_argument(
        "--type",
        default="Table",
        type=lambda s: _CAN_I_OBJECT_TYPES_LOWER.get(s.lower(), s),
        choices=_CAN_I_OBJECT_TYPES,
        help=(
            "Object type (case-insensitive, default: Table). "
            "Table | Project | Schema | Function | Resource | Instance."
        ),
    )
    auth_can_i.add_argument(
        "--operation",
        required=True,
        type=lambda s: _CAN_I_ACTIONS_LOWER.get(s.lower(), s),
        choices=_CAN_I_ACTIONS,
        help=(
            "Permission to check (case-insensitive). "
            "Table: Select, Describe, Alter, Update, Drop, Download, All. "
            "Project: CreateTable, CreateInstance, CreateFunction, CreateResource, List, Read, Write, All. "
            "Function: Read, Write, Delete, Execute, All. "
            "Resource: Read, Write, Delete, All. "
            "Instance: Read, Write, All."
        ),
    )
    auth_can_i.add_argument("--project", help="Project where the object lives (default: current project)")
    auth_can_i.add_argument(
        "--schema",
        help="Schema containing the object (for three-tier projects; may also be supplied as schema.object)",
    )
    auth_can_i.add_argument("--json", action="store_true", help="Output as JSON envelope")
    auth_can_i.set_defaults(handler=_handle_auth_can_i)

    grants = _add_ops_command(auth_subparsers, "grants", "auth.grants", "current_principal_grants_get",
                              "Read the current principal's grants in an exact project")
    grants.add_argument("--project", help="Project whose grants are read (default: current project)")
    _add_native_security(auth_subparsers, "auth")
    for name, operation, summary in (
        ("check-table-acl", "project_acl_get", "Check SELECT or DESCRIBE on an exact table for the current MaxCompute connection"),
        ("user-permissions", "project_user_permissions_get", "Read permissions for one exact project user or a batch of up to 100 pairs"),
        ("table-grants", "table_grants_get", "Read the source grants document for an exact table"),
        ("project-audit", "project_audit_read", "Read project audit inventories and optional bounded ActionTrail evidence"),
        ("role-policy", "project_role_policy_get", "Read the policy of an exact project role"),
        ("trusted-projects", "trusted_projects_list", "List the projects trusted by an exact project"),
        ("audit-details", "audit_details_get", "Read tenant users, tenant role policy, or exact project-role evidence"),
    ):
        _add_ops_command(auth_subparsers, name, "auth." + name, operation, summary)
    _add_ops_write_commands(auth_subparsers, "auth")


def _handle_auth_login(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    # Reject empty-string flags up front. Without this, `_resolve_login_value`
    # silently falls through to env/existing config, which masks user typos like
    # `--access-id ""` (e.g. unset shell variable in a wrapper script).
    for flag, value in (
        ("--access-id", args.access_id),
        ("--secret-access-key", args.secret_access_key),
        ("--security-token", args.security_token),
        ("--project", args.project),
        ("--endpoint", args.endpoint),
        ("--region", args.region_name),
        ("--tunnel-endpoint", args.tunnel_endpoint),
    ):
        if value is not None and value.strip() == "":
            raise ValidationError(
                f"`{flag}` cannot be empty.",
                suggestion=f"Either omit `{flag}` to fall back to environment/config, or pass a non-empty value.",
            )
    explicit_credentials = any(
        value is not None
        for value in (
            args.access_id,
            args.secret_access_key,
            args.security_token,
        )
    )
    if args.reuse_auth and (
        args.oauth or args.from_env or explicit_credentials
        or args.login_continuation or args.oauth_continuation
    ):
        raise ValidationError(
            "`--reuse-auth` cannot be combined with a new identity or auth continuation.",
            suggestion="Use --reuse-auth alone to configure the existing identity's connection.",
        )
    if args.oauth:
        if args.from_env or explicit_credentials:
            raise ValidationError(
                "`--oauth` cannot be combined with AccessKey credential flags or `--from-env`.",
                suggestion=(
                    "Use OAuth by itself, or remove --oauth to import explicit/environment credentials."
                ),
            )
        if args.login_continuation:
            raise ValidationError(
                "`--login-continuation` cannot be combined with `--oauth`.",
                suggestion="Run the exact project-selection action returned by auth login.",
            )
        # Always publish the URL to stderr before waiting. This is required for
        # --no-browser and also provides a reliable fallback when opening the
        # browser fails. stdout remains a clean single Envelope.
        def url_sink(url: str) -> None:
            print(f"Sign-in URL: {url}", file=args.stderr)

        envelope = app.auth_login_oauth(
            site_type=args.site_type or "CN",
            no_browser=args.no_browser,
            on_url=url_sink,
            project=args.project,
            endpoint=args.endpoint,
            region_name=args.region_name,
            tunnel_endpoint=args.tunnel_endpoint,
            catalog_endpoint=args.catalog_endpoint,
            no_validate=args.no_validate,
            target_config_path=args.requested_config_path,
            no_picker=args.no_picker,
            reselect=args.reselect,
            continuation_id=args.oauth_continuation,
        )
        _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
        return
    if args.no_browser or args.site_type is not None:
        incompatible = "--no-browser" if args.no_browser else "--site-type"
        raise ValidationError(
            f"`{incompatible}` is only valid with `--oauth`.",
            suggestion=f"Add --oauth or remove {incompatible}.",
        )
    if args.oauth_continuation:
        raise ValidationError(
            "`--oauth-continuation` requires `--oauth`.",
            suggestion="Run the complete project-selection action returned by auth login.",
        )
    if args.login_continuation and (
        args.access_id
        or args.secret_access_key
        or args.security_token
        or args.from_env
    ):
        raise ValidationError(
            "Do not combine `--login-continuation` with credential flags or --from-env.",
            suggestion="Run the exact project-selection action returned by auth login.",
        )
    envelope = app.auth_login(
        access_id=args.access_id,
        secret_access_key=args.secret_access_key,
        security_token=args.security_token,
        project=args.project,
        endpoint=args.endpoint,
        region_name=args.region_name,
        tunnel_endpoint=args.tunnel_endpoint,
        from_env=args.from_env,
        reuse_auth=args.reuse_auth,
        allow_interactive_picker=not args.reuse_auth or not _is_json_mode(args),
        no_validate=args.no_validate,
        target_config_path=args.requested_config_path,
        catalog_endpoint=args.catalog_endpoint,
        no_picker=args.no_picker,
        reselect=args.reselect,
        continuation_id=args.login_continuation,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_auth_login_proxy(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.auth_login_proxy(
        project=args.project, endpoint=args.endpoint, region_name=args.region_name,
        tunnel_endpoint=args.tunnel_endpoint, no_validate=args.no_validate,
        target_config_path=args.requested_config_path,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_auth_login_external(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.auth_login_external(
        process_command=args.process_command,
        process_timeout=args.process_timeout,
        project=args.project,
        endpoint=args.endpoint,
        region_name=args.region_name,
        tunnel_endpoint=args.tunnel_endpoint,
        no_validate=args.no_validate,
        target_config_path=args.requested_config_path,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_auth_logout(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.auth_logout(target_config_path=args.requested_config_path)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_auth_whoami(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.auth_whoami()
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_auth_can_i(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    if getattr(args, "file", None) or getattr(args, "stdin", False):
        raise ValidationError("JSON requests require --source control-plane.")
    if not args.object_name or not args.operation:
        raise ValidationError("Supply --object or --table and --operation.")
    envelope = app.auth_can_i(
        object_name=args.object_name,
        object_type=args.type,
        operation=args.operation,
        project=args.project,
        schema=args.schema,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
