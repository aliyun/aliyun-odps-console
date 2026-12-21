"""Custom argparse HelpFormatter that mimics aliyun CLI's help layout.

Color is gated on ``sys.stdout.isatty()``: aliyun emits ANSI unconditionally,
which pollutes redirected output. Keeping pipes clean matches git/kubectl/gh
and our own --json envelope consumers. ``NO_COLOR=1`` (per no-color.org) also
disables color regardless of TTY status.
"""
from __future__ import annotations

import argparse
import os
import re
import sys

_ANSI_RE = re.compile(r"\033\[[0-9;]*m")


def _color_enabled() -> bool:
    if os.environ.get("NO_COLOR"):
        return False
    return bool(getattr(sys.stdout, "isatty", lambda: False)())


def _isatty() -> bool:
    return _color_enabled()


def cyan(text: str) -> str:
    return f"\033[36m{text}\033[0m" if _color_enabled() else text


def green(text: str) -> str:
    return f"\033[32m{text}\033[0m" if _color_enabled() else text


def strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text)


class AliyunStyleFormatter(argparse.HelpFormatter):
    """Aliyun CLI style: version header, Commands, Flags (long first, no-space comma)."""

    _has_subparsers = False

    _SECTION_REMAP = {
        "options": "Flags",              # Python 3.10+
        "optional arguments": "Flags",   # Python 3.9
    }

    def start_section(self, heading):
        if heading in self._SECTION_REMAP:
            heading = self._SECTION_REMAP[heading]
        # Rename "positional arguments" dynamically: "Commands" when a
        # subparsers action exists, "Arguments" otherwise.
        if heading == "positional arguments":
            heading = "Commands" if self._has_subparsers else "Arguments"
        super().start_section(heading)

    def add_usage(self, usage, actions, groups, prefix=None):
        if prefix is None:
            prefix = "Usage:\n  "
        self._has_subparsers = any(
            isinstance(a, argparse._SubParsersAction) for a in (actions or [])
        )
        super().add_usage(usage, actions, groups, prefix)

    def _format_usage(self, usage, actions, groups, prefix):
        if usage is not None:
            return super()._format_usage(usage, actions, groups, prefix)
        has_subparsers = any(isinstance(a, argparse._SubParsersAction) for a in actions)
        has_flags = any(
            a.option_strings and a.help is not argparse.SUPPRESS
            for a in actions
        )
        parts = [self._prog]
        if has_subparsers:
            parts.append("<command>")
        for action in actions:
            if action.help is argparse.SUPPRESS or isinstance(action, argparse._SubParsersAction):
                continue
            if action.option_strings:
                if action.required or getattr(action, "business_required", False):
                    parts.append(self._option(action))
                continue
            name = action.metavar or action.dest
            if action.nargs in {"?", "*"} and not name.startswith("["):
                name = f"[{name}]" if action.nargs == "?" else f"[{name} ...]"
            if action.nargs == "+":
                name += " ..."
            parts.append(name)
        for group in groups:
            if group.required:
                options = [self._option(a) for a in group._group_actions if a.help is not argparse.SUPPRESS]
                if options:
                    parts.append("(" + " | ".join(options) + ")")
        if has_flags:
            parts.append("[--flags ...]")
        line = " ".join(parts)
        return f"{prefix}{line}\n\n"

    def _option(self, action):
        flag = action.option_strings[0] if action.option_strings else action.dest
        if action.nargs == 0:
            return flag
        name = action.metavar or flag.lstrip("-").replace("-", "_").upper()
        return f"{flag} {self._format_args_without_choices(action, name)}"

    @staticmethod
    def _format_args_without_choices(action, name):
        if isinstance(name, tuple):
            return " ".join(name)
        if action.nargs == "?":
            return f"[{name}]"
        if action.nargs in {"+", "*"}:
            return f"{name} ..."
        return str(name)

    def _get_help_string(self, action):
        text = super()._get_help_string(action)
        if action.choices and not isinstance(action, argparse._SubParsersAction):
            values = [str(choice) for choice in action.choices]
            if not all(re.search(r"(?<![\w-])" + re.escape(value) + r"(?![\w-])", text) for value in values):
                text = text.rstrip(".") + ". Choices: " + ", ".join(values) + "."
        if isinstance(action, argparse._AppendAction) and "repeat" not in text.lower():
            text += " Repeatable."
        if (action.option_strings and action.nargs != 0 and action.default is not argparse.SUPPRESS
                and type(action.default) in (str, int, float) and action.default != ""
                and "default" not in text.lower()):
            text += f" Default: {action.default}."
        return text

    def _format_action_invocation(self, action):
        if not action.option_strings:
            # Positional with choices: show dest name, not {choice1,choice2,...}
            if action.choices and not isinstance(action, argparse._SubParsersAction):
                return action.dest
            return super()._format_action_invocation(action)
        # Long option first, short after, comma with no space
        opts = sorted(action.option_strings, key=lambda s: (not s.startswith('--'), s))
        value = self._option(action).removeprefix(action.option_strings[0])
        return ",".join(opts) + value

    def _format_action(self, action):
        if isinstance(action, argparse._SubParsersAction):
            # Skip the "{choices}" summary line, render only the sub-commands
            parts = []
            for sub_action in action._get_subactions():
                parts.append(super()._format_action(sub_action))
            text = ''.join(parts)
            # Colorize command names
            for choice in action.choices:
                text = re.sub(
                    rf"(?m)^(\s+){re.escape(choice)}(?=\s)",
                    rf"\1{cyan(choice)}",
                    text,
                    count=1,
                )
            return text
        return super()._format_action(action)

    def _fill_text(self, text, width, indent):
        if "\n" in text:
            return "".join(indent + line for line in text.splitlines(keepends=True))
        return super()._fill_text(text, width, indent)

    def format_help(self):
        text = super().format_help()
        if not text.endswith("\n"):
            text += "\n"
        # Inject version header at top for root parser's full help only.
        # Guard on "Usage:" to skip injection when argparse uses format_help()
        # for non-help purposes (e.g. --version action formatting).
        if " " not in self._prog and "Usage:" in text:
            from maxc_cli import __version__
            header = f"MaxCompute CLI {__version__}\n\n"
            text = header + text
        return text


class AliyunRawTextFormatter(AliyunStyleFormatter, argparse.RawTextHelpFormatter):
    """Aliyun style + RawText description handling (for parsers with hand-formatted descriptions)."""
    pass
