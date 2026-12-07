"""Skills operations."""

import re
from pathlib import Path
from typing import Any

from .. import __version__
from ..exceptions import (
    MaxCError,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
)
from ..runtime.invocation import current_cli_entry_point

_SKILL_IF_BLOCK = re.compile(
    r"<!--\s*@if\s+(\w[\w\s]*?)\s*-->(.*?)<!--\s*@endif\s*-->",
    flags=re.DOTALL,
)

_LEGACY_SKILL_DIRS = ("maxc-cli", "maxcompute-cli-guidance", "use-maxc-cli")


_SKILL_BLANK_RUN = re.compile(r"\n{3,}")


def render_skill_template(content: 'str', *, cli: 'str', cli_module: 'str') -> 'str':
    """Render a SKILL template, evaluating conditional blocks and placeholders.

    Skill source files use two layers of customization:

    * ``{{cli}}`` and ``{{cli_module}}`` placeholders, substituted with the
      target invocation's command strings.
    * ``<!-- @if cli_module_differs -->...<!-- @endif -->`` blocks, kept when
      ``cli`` and ``cli_module`` resolve to different strings, dropped when
      they collapse to the same string (e.g., ``aliyun-maxc`` invocation
      where there is no separate module form). Unknown conditions are kept
      verbatim — the test suite enforces no leftover markers.
    """
    cli_module_differs = cli != cli_module

    def _eval(condition: 'str') -> 'bool':
        condition = condition.strip()
        if condition == "cli_module_differs":
            return cli_module_differs
        if condition == "not cli_module_differs":
            return not cli_module_differs
        return True

    def _sub(match: 're.Match') -> 'str':
        return match.group(2) if _eval(match.group(1)) else ""

    content = _SKILL_IF_BLOCK.sub(_sub, content)
    content = _SKILL_BLANK_RUN.sub("\n\n", content)
    return content.replace("{{cli}}", cli).replace("{{cli_module}}", cli_module)


def agent_skill(self) -> 'Envelope':
    """Return SKILL.md path and metadata for Agent discoverability."""
    import importlib.resources

    import yaml

    from .skill_platforms import SKILL_DIR_NAME

    try:
        skill_path = importlib.resources.files("maxc_cli") / "skills" / "SKILL.md"
        skill_path_str = str(skill_path)
        skill_exists = skill_path.is_file()
    except Exception:
        skill_path_str = ""
        skill_exists = False

    description = "The bundled MaxCompute CLI skill is unavailable."
    if skill_exists:
        try:
            with skill_path.open("r", encoding="utf-8") as source:
                card = next(yaml.safe_load_all(source), None)
        except (OSError, ValueError, yaml.YAMLError) as exc:
            raise ValidationError("Cannot read bundled SKILL.md metadata; check package integrity.") from exc
        if (
            not isinstance(card, dict)
            or card.get("name") != SKILL_DIR_NAME
            or not isinstance(card.get("description"), str)
            or not card["description"].strip()
        ):
            raise ValidationError("Invalid bundled SKILL.md metadata; check package integrity.")
        description = card["description"]

    envelope = Envelope(
        command="agent.skill",
        status="success",
        data={
            "skill_path": skill_path_str,
            "skill_exists": skill_exists,
            "name": SKILL_DIR_NAME,
            "version": __version__,
            "min_cli_version": __version__,
            "entry_point": current_cli_entry_point(),
            "category": "database",
            "description": description,
        },
        agent_hints=AgentHints(
            insights=[
                "Read SKILL.md for workflow boundaries, then only the reference for your task. "
                "Use agent manifest --command for the live command contract."
            ] if skill_exists else [
                "SKILL.md not found in the installed package. "
                "Reinstall maxc-cli or check package integrity."
            ],
        ),
    )
    self.log("agent.skill", envelope.status)
    return envelope


def _resolve_skill_target(
    self,
    platform_name: 'str',
    dir_override: 'Path | None',
) -> 'tuple[Any, Path]':
    from . import skill_platforms as agent_platforms
    try:
        platform = agent_platforms.resolve(platform_name)
    except KeyError as exc:
        raise ValidationError(str(exc))
    if dir_override is None and not platform.install_root.is_absolute():
        raise ValidationError(
            f"Platform {platform.name!r} has no default install path — "
            f"pass --dir <path> to specify where the skill should be installed."
        )
    target = agent_platforms.effective_target(platform, dir_override)
    return platform, target


def _locate_skills_source(self) -> 'Path':
    import importlib.resources
    try:
        skills_dir = importlib.resources.files("maxc_cli") / "skills"
        if not skills_dir.is_dir():
            raise MaxCError("Skills directory not found in installed package")
        return Path(str(skills_dir))
    except MaxCError:
        raise
    except Exception as exc:
        raise MaxCError(f"Cannot locate skills directory: {exc}")


def _render_skill_into(
    self,
    skills_src: 'Path',
    target_dir: 'Path',
    platform: 'Any',
    invocation_map: 'dict[str, str]',
    force: 'bool',
) -> 'list[str]':
    """Render SKILL.md + references/ + extra_files into target_dir."""
    import shutil

    EXCLUDED_NAMES = {
        ".git", "__pycache__", ".DS_Store", "nohup.out",
        ".gitignore", ".pytest_cache", ".mypy_cache", ".ruff_cache",
    }
    EXCLUDED_SUFFIXES = (".pyc", ".pyo", ".log")
    TEMPLATED_SUFFIXES = (".md", ".yaml", ".yml")

    cli_str = invocation_map["cli"]
    cli_module_str = invocation_map["cli_module"]

    def _is_excluded(name: 'str') -> 'bool':
        if name in EXCLUDED_NAMES:
            return True
        return any(name.endswith(suf) for suf in EXCLUDED_SUFFIXES)

    def _render_or_copy(src: 'Path', dst: 'Path') -> 'None':
        if not force and dst.exists():
            return
        if src.suffix.lower() in TEMPLATED_SUFFIXES:
            content = render_skill_template(
                src.read_text(encoding="utf-8"),
                cli=cli_str,
                cli_module=cli_module_str,
            )
            dst.write_text(content, encoding="utf-8")
            try:
                shutil.copystat(str(src), str(dst))
            except OSError:
                pass
        else:
            shutil.copy2(str(src), str(dst))

    def _render_tree(src_dir: 'Path', dst_dir: 'Path') -> 'None':
        dst_dir.mkdir(parents=True, exist_ok=True)
        for child in src_dir.iterdir():
            if _is_excluded(child.name):
                continue
            target = dst_dir / child.name
            if child.is_file():
                _render_or_copy(child, target)
            elif child.is_dir():
                _render_tree(child, target)

    target_dir.mkdir(parents=True, exist_ok=True)

    files_copied: list[str] = []
    for item in skills_src.iterdir():
        if _is_excluded(item.name):
            continue
        dst = target_dir / item.name
        if item.is_file():
            _render_or_copy(item, dst)
            files_copied.append(item.name)
        elif item.is_dir():
            if force and dst.exists():
                shutil.rmtree(str(dst))
            _render_tree(item, dst)
            files_copied.append(item.name + "/")

    from . import skill_platforms as agent_platforms
    for ef in platform.extra_files:
        render_fn = agent_platforms.get_render_fn(ef.render_fn_name)
        render_fn(target_dir, cli_str, cli_module_str)
        files_copied.append(ef.relative_path)

    return sorted(files_copied)


def _cleanup_legacy_skill_dir(self, target: 'Path') -> None:
    """Remove legacy skill directories that have been superseded by the new path."""
    import shutil
    for old_name in _LEGACY_SKILL_DIRS:
        old_dir = target.parent / old_name
        if old_dir.is_dir() and (old_dir / ".maxc-skill-version").is_file():
            shutil.rmtree(str(old_dir))


def skill_install(
    self,
    *,
    platform: 'str',
    invocation: 'str' = "maxc",
    dir_override: 'Path | None' = None,
    force: 'bool' = False,
) -> 'Envelope':
    from . import skill_platforms as agent_platforms
    # invocation is now the literal cli name (e.g. "maxc", "aliyun maxc")
    # For backwards compat, also accept legacy key "aliyun-maxc"
    if invocation in agent_platforms.INVOCATIONS:
        invocation_map = agent_platforms.INVOCATIONS[invocation]
    else:
        invocation_map = {"cli": invocation, "cli_module": invocation}
    platform_spec, target = self._resolve_skill_target(platform, dir_override)
    skills_src = self._locate_skills_source()
    if dir_override is None:
        self._cleanup_legacy_skill_dir(target)
    version_marker = f"{__version__}+{invocation}"
    marker_path = target / ".maxc-skill-version"
    invocation_path = target / ".maxc-skill-invocation"
    if not force and marker_path.is_file() and marker_path.read_text().strip() == version_marker:
        invocation_path.write_text(invocation, encoding="utf-8")
        return Envelope(
            command="agent.skill.install",
            status="success",
            data={
                "platform": platform_spec.name,
                "invocation": invocation,
                "cli_invocation": invocation_map["cli"],
                "install_path": str(target),
                "installed_version": __version__,
                "upgraded": False,
                "files_copied": [],
                "next_step": "Skill is already up to date",
            },
        )
    files = self._render_skill_into(
        skills_src, target, platform_spec, invocation_map, force=True
    )
    marker_path.write_text(version_marker, encoding="utf-8")
    invocation_path.write_text(invocation, encoding="utf-8")
    return Envelope(
        command="agent.skill.install",
        status="success",
        data={
            "platform": platform_spec.name,
            "invocation": invocation,
            "cli_invocation": invocation_map["cli"],
            "install_path": str(target),
            "installed_version": __version__,
            "upgraded": True,
            "files_copied": files,
            "next_step": platform_spec.next_step_hint,
        },
    )


def skill_update(
    self,
    *,
    platform: 'str | None',
    all_platforms: 'bool',
    invocation: 'str | None' = None,
    dir_override: 'Path | None' = None,
) -> 'Envelope':
    from . import skill_platforms as agent_platforms
    if platform is None and not all_platforms:
        raise ValidationError(
            "agent skill update requires either a <platform> argument or --all"
        )
    if platform is not None and all_platforms:
        raise ValidationError(
            "agent skill update accepts either <platform> or --all, not both"
        )
    if all_platforms and dir_override is not None:
        raise ValidationError(
            "agent skill update --all cannot be combined with --dir; "
            "update one explicit platform for a custom location."
        )

    def _effective_invocation(target: 'Path') -> 'tuple[str, str]':
        if invocation is not None:
            return invocation, "explicit-override"

        invocation_path = target / ".maxc-skill-invocation"
        if invocation_path.is_file():
            installed_invocation = invocation_path.read_text(
                encoding="utf-8"
            ).strip()
            if installed_invocation:
                return installed_invocation, "installed-marker"

        # Legacy installs may have only the version marker. Do not infer a
        # command from that free-form value: use the same validated current
        # entry point as a fresh install.
        return current_cli_entry_point(), "current-default"

    if platform is not None:
        _, target = self._resolve_skill_target(platform, dir_override)
        effective_invocation, invocation_source = _effective_invocation(target)
        env = self.skill_install(
            platform=platform,
            invocation=effective_invocation,
            dir_override=dir_override,
            force=True,
        )
        env.command = "agent.skill.update"
        env.data["invocation_source"] = invocation_source
        return env
    updated: list[str] = []
    updates: list[dict[str, Any]] = []
    for p in agent_platforms.all_platforms():
        target = agent_platforms.effective_target(p, None)
        if (target / ".maxc-skill-version").is_file():
            effective_invocation, invocation_source = _effective_invocation(target)
            install_env = self.skill_install(
                platform=p.name,
                invocation=effective_invocation,
                force=True,
            )
            updated.append(p.name)
            updates.append({
                "platform": p.name,
                "invocation": install_env.data["invocation"],
                "cli_invocation": install_env.data["cli_invocation"],
                "invocation_source": invocation_source,
                "install_path": install_env.data["install_path"],
            })

    invocation_values = {item["invocation"] for item in updates}
    return Envelope(
        command="agent.skill.update",
        status="success",
        data={
            "platforms_updated": updated,
            "updates": updates,
            # Retain the legacy scalar when every target used one value;
            # mixed installs are represented without inventing a winner.
            "invocation": (
                next(iter(invocation_values)) if len(invocation_values) == 1 else None
            ),
            "invocation_override": invocation,
        },
    )


def skill_uninstall(
    self,
    *,
    platform: 'str',
    dir_override: 'Path | None' = None,
    force: 'bool' = False,
) -> 'Envelope':
    import shutil
    if not force:
        raise ValidationError("Confirm removal of the installed MaxC Skill directory with --force.")
    _, target = self._resolve_skill_target(platform, dir_override)
    marker = target / ".maxc-skill-version"
    removed = False
    if target.is_symlink():
        raise ValidationError("Select the actual MaxC Skill directory.")
    if target.exists():
        if marker.is_symlink() or not marker.is_file():
            raise ValidationError("The target directory has no MaxC Skill installation marker.")
        shutil.rmtree(str(target))
        removed = True
    return Envelope(
        command="agent.skill.uninstall",
        status="success",
        data={"platform": platform, "install_path": str(target), "removed": removed},
    )


def skill_list(self) -> 'Envelope':
    from . import skill_platforms as agent_platforms
    installed: list[dict[str, Any]] = []
    for p in agent_platforms.all_platforms():
        target = agent_platforms.effective_target(p, None)
        marker = target / ".maxc-skill-version"
        if marker.is_file():
            installed.append({
                "platform": p.name,
                "install_path": str(target),
                "installed_version_marker": marker.read_text().strip(),
            })
    hints = AgentHints(warnings=[
        "agent skill list only inspects default install paths. "
        "If you installed with --dir <CUSTOM>, that copy is not shown — "
        "run `agent skill path <platform> --dir <CUSTOM>` to verify it."
    ])
    return Envelope(
        command="agent.skill.list",
        status="success",
        data={"installed": installed},
        agent_hints=hints,
    )


def skill_diff(
    self,
    *,
    platform: 'str',
    unified: 'bool' = False,
    dir_override: 'Path | None' = None,
) -> 'Envelope':
    import difflib

    from . import skill_platforms as agent_platforms
    platform_spec, target = self._resolve_skill_target(platform, dir_override)
    skills_src = self._locate_skills_source()
    differences: list[dict[str, Any]] = []
    invocation = "maxc"
    invocation_path = target / ".maxc-skill-invocation"
    if invocation_path.is_file():
        invocation = invocation_path.read_text(encoding="utf-8").strip() or "maxc"
    else:
        marker_path = target / ".maxc-skill-version"
        marker = marker_path.read_text(encoding="utf-8").strip() if marker_path.is_file() else ""
        for known in ("aliyun-maxc", "aliyun maxc", "maxc"):
            if marker.endswith(f"+{known}"):
                invocation = known
                break
    invocation_map = agent_platforms.INVOCATIONS.get(
        invocation,
        {"cli": invocation, "cli_module": invocation},
    )
    for src in skills_src.rglob("*"):
        if not src.is_file():
            continue
        rel = src.relative_to(skills_src)
        dst = target / rel
        if not dst.exists():
            differences.append({"path": str(rel), "kind": "missing"})
            continue
        src_text = src.read_text(encoding="utf-8", errors="replace")
        dst_text = dst.read_text(encoding="utf-8", errors="replace")
        if src.suffix.lower() in (".md", ".yaml", ".yml"):
            src_text = render_skill_template(
                src_text,
                cli=invocation_map["cli"],
                cli_module=invocation_map["cli_module"],
            )
        if src_text != dst_text:
            entry: dict[str, Any] = {"path": str(rel), "kind": "modified"}
            if unified:
                entry["diff"] = "".join(difflib.unified_diff(
                    dst_text.splitlines(keepends=True),
                    src_text.splitlines(keepends=True),
                    fromfile=f"local/{rel}",
                    tofile=f"wheel/{rel}",
                ))
            differences.append(entry)
    return Envelope(
        command="agent.skill.diff",
        status="success",
        data={
            "platform": platform_spec.name,
            "invocation": invocation,
            "install_path": str(target),
            "differences": differences,
        },
    )


def skill_path(
    self,
    *,
    platform: 'str | None' = None,
    source: 'bool' = False,
    dir_override: 'Path | None' = None,
) -> 'Envelope':
    if source:
        return Envelope(
            command="agent.skill.path",
            status="success",
            data={"path": str(self._locate_skills_source()), "kind": "source"},
        )
    if platform is None:
        raise ValidationError(
            "agent skill path requires --platform <name> unless --source is given"
        )
    _, target = self._resolve_skill_target(platform, dir_override)
    return Envelope(
        command="agent.skill.path",
        status="success",
        data={"path": str(target), "kind": "target", "platform": platform},
    )
