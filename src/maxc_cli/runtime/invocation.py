"""Resolve and display the current MaxC entry point."""

from __future__ import annotations

import os
import re
import sys
from contextvars import ContextVar
from pathlib import Path

_CLI_ENTRY_POINT_RE = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9_.-]*(?: [A-Za-z0-9][A-Za-z0-9_.-]*)*"
)

public_command: ContextVar[str | None] = ContextVar("public_command", default=None)


def public_cli_command(text: str) -> str:
    """Update a command-shaped hint while leaving its arguments untouched."""
    from ..commands.layout import COMMAND_NAMES

    for root in ("aliyun maxc", current_cli_entry_point(), "maxc"):
        if not text.startswith(root + " "):
            continue
        offset = len(root) + 1
        while text[offset:].startswith("--"):
            flag = re.match(r"""--(?:config|user-agent)\s+(?:'[^']*'|"[^"]*"|[^\s]+)\s+""", text[offset:])
            if flag is None:
                break
            offset += flag.end()
        for operation, command in sorted(COMMAND_NAMES.items(), key=lambda item: -len(item[0])):
            old = operation.replace(".", " ")
            if command != operation and (text[offset:] == old or text[offset:].startswith(old + " ")):
                if operation == "query" and text[offset + len(old):].lstrip().split(" ", 1)[0] in {
                    "run", "submit", "cost", "explain", "validate",
                }:
                    return text
                return text[:offset] + command.replace(".", " ") + text[offset + len(old):]
        break
    return text


def current_cli_entry_point() -> str:
    """Return the safe, normalized command prefix for this distribution."""
    raw = os.environ.get("MAXC_CLI_NAME", "")
    normalized = " ".join(raw.split())
    if normalized and _CLI_ENTRY_POINT_RE.fullmatch(normalized):
        return normalized

    # The Alibaba Cloud CLI launcher executes the managed PyInstaller binary
    # from ``~/.aliyun/maxc/maxc``. Older launchers do not set MAXC_CLI_NAME,
    # so infer the public entry point from that stable install location.
    for candidate in (sys.executable, sys.argv[0] if sys.argv else ""):
        parts = Path(candidate).expanduser().parts
        if any(
            parts[index] == ".aliyun" and parts[index + 1] == "maxc"
            for index in range(max(0, len(parts) - 1))
        ):
            return "aliyun maxc"
    return "maxc"


def distribution_cli_text(text: str) -> str:
    """Render command-shaped ``maxc`` references without rewriting payloads."""
    cli = current_cli_entry_point()
    if "maxc " not in text:
        return text
    from ..commands.layout import GROUPS

    groups = "|".join((*GROUPS, "meta", "mcp"))
    command_group = re.compile(rf"maxc(?=\s+(?:{groups})\b)")
    rendered: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(text):
        char = text[index]
        next_char = text[index + 1] if index + 1 < len(text) else ""
        if quote is not None:
            rendered.append(char)
            if char == "\\" and index + 1 < len(text):
                rendered.append(next_char)
                index += 2
                continue
            if char == quote:
                if next_char == quote:
                    rendered.append(next_char)
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        if char in {"'", '"'}:
            quote = char
            rendered.append(char)
            index += 1
            continue
        match = command_group.match(text, index)
        if (
            match is not None
            and (index == 0 or not (text[index - 1].isalnum() or text[index - 1] == "_"))
            and not text[max(0, index - len("aliyun ")):index].endswith("aliyun ")
        ):
            command_text = public_cli_command(text[index:])
            if command_text != text[index:]:
                text = text[:index] + command_text
            rendered.append(cli)
            index = match.end()
            continue
        rendered.append(char)
        index += 1
    return "".join(rendered)
