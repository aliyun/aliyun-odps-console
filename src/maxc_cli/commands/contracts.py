"""Machine-readable metadata and write policy carried by registered commands."""

from __future__ import annotations

from argparse import Namespace
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class CommandContract:
    requirements: Callable[[], dict[str, Any]] | None = None
    effects: Callable[[], list[dict[str, Any]]] | None = None
    output: Callable[[], dict[str, Any]] | None = None
    write_opt_in: bool | Callable[[Namespace], bool] | None = None


def _manifest_effect(
    scope: str,
    kind: str,
    target: str,
    *,
    when: dict[str, Any] | None = None,
    agent_allowed: bool = True,
    confirmation: str | None = None,
    best_effort: bool = False,
    note: str | None = None,
) -> dict[str, Any]:
    effect: dict[str, Any] = {
        "scope": scope,
        "kind": kind,
        "target": target,
        "agent_allowed": agent_allowed,
    }
    if when is not None:
        effect["when"] = when
    if confirmation is not None:
        effect["confirmation"] = confirmation
    if (scope == "remote" and kind in {"append", "create", "replace", "delete", "data_mutation", "cancel"}) or (
        scope == "local" and target == "semantic_metadata" and kind in {"create_or_replace", "delete"}
    ):
        effect["required_flag"] = "--allow-write"
    if best_effort:
        effect["best_effort"] = True
    if note:
        effect["note"] = note
    return effect


def _manifest_condition(
    arg: str,
    *,
    equals: Any | None = None,
    present: bool | None = None,
) -> dict[str, Any]:
    condition: dict[str, Any] = {"arg": arg}
    if present is not None:
        condition["present"] = present
    else:
        condition["equals"] = equals
    return condition
