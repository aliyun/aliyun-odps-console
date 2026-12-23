"""Prepare a per-invocation MCP parser without networking for offline commands."""

from __future__ import annotations

import os
from pathlib import Path
from threading import Thread

from .contracts.mcp_inputs import JOB, SNAPSHOT, TOOLS
from .exceptions import MaxCError
from .state.mcp_inputs import cache_path, discover, needs_refresh, read_cached, update_cache

HELP_TIMEOUT = 2.0


def _manifest_target(argv):
    target = None
    for index, token in enumerate(argv[2:], 2):
        if token == "--command":
            target = argv[index + 1] if index + 1 < len(argv) else ""
        elif token.startswith("--command="):
            target = token.partition("=")[2]
    return ".".join(target.split()) if target is not None else None


def _refresh_metadata(cwd, path, config, cache, cached, target):
    """Bound the entire wait, including Catalog token minting and pagination."""
    from .auth.settings import resolve_odps_settings

    settings, _, _ = resolve_odps_settings(config, derive_endpoint=False)
    if not cache or not settings.get("secret_access_key"):
        return cached
    # Never start an external credential process or interactive login for help.
    if settings.get("provider") in ("external", "ncs") or settings.get("external_process_command"):
        return cached
    if target and target != JOB and not config.mcp.enabled:
        return cached
    targets = (target,) if target else tuple(TOOLS.values())
    if not any(needs_refresh(cache, cached, tool, False) for tool in targets):
        return cached

    fresh = {}

    def fetch():
        try:
            from .app import MaxCApp

            app = MaxCApp(cwd=cwd, config_path=path, load_backend=True, require_project=False)
            # Also enforces the workspace endpoint restriction for help/manifest.
            client = app._mcp_client(require_enabled=False)
            fresh.update(discover(client, None, {}))
        except Exception:
            # Discovery is optional. Do not expose provider errors in CLI output.
            return

    worker = Thread(target=fetch, daemon=True, name="maxc-schema-discovery")
    worker.start()
    worker.join(HELP_TIMEOUT)
    if worker.is_alive():
        return cached
    # Only the caller may publish a cache entry. Late responses are discarded.
    return update_cache(cache, cached, fresh)


def for_invocation(argv, globals_, cwd):
    """Refresh scoped help and manifest on expiry, plus unknown execution options."""
    from .commands.registry import _CONFIG_ENV
    from .config import load_config

    route = ".".join(argv[:2])
    tool = TOOLS.get(route)
    client = None
    manifest = route == "agent.manifest"
    if manifest:
        scope = _manifest_target(argv)
        if scope is not None and scope not in TOOLS:
            return SNAPSHOT, client
        tool = TOOLS.get(scope)
    if not tool and not manifest:
        return SNAPSHOT, client
    explicit = os.getenv(_CONFIG_ENV)
    for i, token in enumerate(globals_):
        if token == "--config" and i + 1 < len(globals_):
            explicit = globals_[i + 1]
        elif token.startswith("--config="):
            explicit = token.partition("=")[2]
    path = Path(explicit).resolve() if explicit else None
    cached = {}
    try:
        config = load_config(cwd, path)
        cache = cache_path(config)
        cached = read_cached(cache)
        flags = {arg.partition("=")[0] for arg in argv[2:] if arg.startswith("-")}
        help_requested = bool(flags & {"--help", "-h"})
        if "--version" in globals_ or (manifest and help_requested):
            return {**SNAPSHOT, **cached}, None
        if manifest or help_requested:
            cached = _refresh_metadata(cwd, path, config, cache, cached, tool)
            return {**SNAPSHOT, **cached}, None
        offline = False
        if tool == JOB:
            offline = (
                offline
                or "--allow-write" not in globals_
                or flags & {"--native-rules", "--diagnosis-id", "--stdin", "--file"}
                or not flags & {"--question", "--stream", "--logview-url"}
            )
        elif not config.mcp.enabled:
            offline = True
        if not offline:
            known = {
                "--" + key.replace("_", "-") for key in cached.get(tool, {}).get("properties", {})
            }
            known.update(
                "--no-" + key.replace("_", "-")
                for key, spec in cached.get(tool, {}).get("properties", {}).items()
                if spec.get("type") == "boolean"
            )
            known |= {"--context-lines", "--constraint", "--related-job", "--stream"}
            if needs_refresh(cache, cached, tool, flags - known):
                from .app import MaxCApp

                project = None
                if tool == JOB:
                    for i, token in enumerate(argv):
                        if token == "--project" and i + 1 < len(argv):
                            project = argv[i + 1]
                        elif token.startswith("--project="):
                            project = token.partition("=")[2]
                app = MaxCApp(
                    cwd=cwd,
                    config_path=path,
                    load_backend=True,
                    project_override=project,
                    require_project=False,
                )
                client = (
                    app._mcp_client(require_enabled=False) if tool == JOB else app._mcp_client()
                )
                cached = discover(client, cache, cached)
    except (MaxCError, OSError, ValueError, RecursionError):
        # The normal execution path reports authentication/configuration failures.
        pass
    return {**SNAPSHOT, **cached}, client
