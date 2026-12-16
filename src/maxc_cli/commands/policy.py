"""Connection and login policy used by command dispatch and discovery."""

_LOCAL_ONLY_COMMANDS = frozenset({
    "meta.vector-index-plan",
    "auth.login",
    "auth.login-external",
    "auth.login-proxy",
    "auth.logout",
    "auth.whoami",
    "session.set",
    "session.show",
    "session.unset",
    "agent.context",
    "agent.doctor",
    "agent.manifest",
    "agent.skill",
    "agent.skill.install",
    "agent.skill.update",
    "agent.skill.uninstall",
    "agent.skill.list",
    "agent.skill.diff",
    "agent.skill.path",
    "meta.semantic.set",
    "meta.semantic.get",
    "meta.semantic.list-missing",
    "meta.semantic.clear",
    "meta.cache.status",
    "meta.cache.clear",
})


def _should_load_backend(command_name: str) -> bool:
    # These signed reads resolve MaxC credentials without opening an ODPS client.
    return (command_name not in _LOCAL_ONLY_COMMANDS and command_name not in {"meta.lineage", "meta.outputs"}
            and not command_name.startswith("dataworks."))


_AUTO_LOGIN_EXEMPT_COMMANDS = frozenset(_LOCAL_ONLY_COMMANDS | {
    "auth.can-i",
    "meta.cache.build",
    # Not in _LOCAL_ONLY_COMMANDS: the stdio bridge does need a backend to mint an
    # MCP bearer. It is exempt here because the redirect prints and prompts on
    # stdout, which for this command is the JSON-RPC channel. Startup reports a
    # missing identity on stderr instead.
    "mcp.serve",
})
