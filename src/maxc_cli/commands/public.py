"""Organize the public parser without duplicating business options or handlers."""

from __future__ import annotations

import argparse
import copy
import json
import re

from ..contracts.native_operations import SECURITY_OPERATIONS
from ..exceptions import ValidationError
from . import detail_options, query_options, semantic_options, write_options
from .layout import COMMANDS, GROUPS, QUERY_MODES, SECTION_COMMANDS
from .resource import OPS_REQUEST_EXAMPLES, _handle_ops, _handle_ops_write
from .samples import SAMPLES
from .storage import configure_estimate

SUBJECTS = {
    "instance": "Read an exact billed instance",
    "settlement": "Read an exact settlement record",
}


def organize_commands(parser, original, *, legacy_query=False):
    """Mount each shared argument definition at its public path."""
    definitions = {}
    _collect(original, (), definitions)
    groups = _add_groups(parser)
    direct = {path: source for source, path in COMMANDS.items()}
    section_routes = {}
    for source, sections in SECTION_COMMANDS.items():
        for section, route in sections.items():
            path, _, view = route.partition("@")
            section_routes.setdefault(path, {})[view] = (source, section)
    for path in sorted(direct.keys() | section_routes.keys()):
        source = direct.get(path) or next(iter(section_routes[path].values()))[0]
        primary, summary = definitions[source]
        target = _mount(groups, path, primary, source, _section_help(summary, path, section_routes))
        routes = section_routes.get(path)
        if routes:
            _configure_sections(target, routes, optional=path in direct)
        if path == "storage.estimate":
            configure_estimate(target)
    for mode in QUERY_MODES:
        path = "query." + mode
        parent, summary = definitions["query"]
        description = {
            "run": summary,
            "cost": "Estimate SQL compute cost",
            "explain": "Show the SQL execution plan",
            "validate": "Compile and validate a SQL statement",
        }[mode]
        use_legacy_mode = legacy_query and mode == "run"
        target = _mount(groups, path, parent, "query", description, copy_description=False,
                        keep_query_mode=use_legacy_mode)
        if not use_legacy_mode:
            target.set_defaults(fixed_query_mode=mode)
        if mode != "run":
            target.set_defaults(manifest_operation=path)
            # Keep parsing legacy spellings for actionable validation errors, but only
            # advertise the options this analysis mode actually accepts.
            supported = {"help", "config", "sql_parts", "project", "schema", "file", "stdin", "json"}
            if mode != "validate":
                supported.add("force")
            for action in target._actions:
                if action.dest not in supported:
                    action.help = argparse.SUPPRESS
    for kind, summary in SUBJECTS.items():
        source = "billing.actual"
        parent, _ = definitions[source]
        target = _mount(groups, f"billing.{kind}.get", parent, source, summary, copy_description=False)
        target.set_defaults(request_selectors={"kind": kind})
        key = "instanceId" if kind == "instance" else "recordId"
        target.epilog = _request_example({"billingCycle": "2026-01", key: "example"})
    _configure_permission(groups["permission.can-i"])
    _configure_project_properties(groups["project.properties.get"])
    for target in groups.values():
        views = target.get_default("command_views")
        if views:
            target.set_defaults(command_views={
                name: (definitions[source][0]._defaults, section) for name, (source, section) in views.items()
            })
    groups["agent.manifest"].set_defaults(manifest_parser=parser)
    for path, target in groups.items():
        handler = target.get_default("handler")
        if handler is None:
            continue
        if handler is _handle_ops_write:
            write_options.configure(target, path)
        elif handler is _handle_ops:
            query_options.configure(target, path)
        elif path.startswith("semantic.") or path == "optimize.vector-index.plan":
            semantic_options.configure(target, path)
        if target.get_default("command_views") or target.get_default("request_section"):
            detail_options.configure(target, path)
        _arrange_inputs(target, path, handler)
        if not target.epilog:
            sample = SAMPLES[path]
            if not isinstance(sample, str):
                sample = "\n".join(sample)
            target.epilog = "Example\n  " + sample.replace("\n", "\n  ")
        if path.startswith("query."):
            unit = "a SQL statement or script" if path in {"query.run", "query.submit", "query.cost"} else "one SQL statement"
            target.description = f"Supply {unit} inline, via --file or via --stdin. Choose exactly one."
            if path in {"query.run", "query.submit"}:
                target.description += (
                    " For writes, authorize the entire SQL including leading SETs and all targets, then add --force --allow-write. "
                    "Choose one of --mcqa (v1), --maxqa (v2) or --no-mcqa. --quota is for v2."
                )
            if path == "query.run":
                target.description += " --page-size overrides --max-rows. Use --wait 0 to return a job ID immediately."
        if path == "project.enable-schema":
            target.description = ("Upgrade the project to the three-tier Schema model. Treat this as irreversible. "
                                  "Check the project, then repeat its exact name with --confirm-project.")
        if parser.prog != "maxc":
            for field in ("description", "epilog"):
                value = getattr(target, field)
                if value:
                    # The mounted path is already public. Only substitute the program
                    # name, otherwise "agent skill diff" becomes "agent skill info diff".
                    setattr(target, field, re.sub(r"(?m)^( *)maxc ", rf"\g<1>{parser.prog} ", value))


def _arrange_inputs(parser, path, handler):
    """Keep compatibility flags parseable without putting them ahead of ordinary inputs."""
    contract = parser.get_default("maxc_contract")
    operation = parser.get_default("resolved_command")
    security = SECURITY_OPERATIONS.get(operation)
    if ((contract and contract.write_opt_in is True) or (security and security[1])
            or path in {"project.enable-schema", "job.cancel", "semantic.annotation.set", "semantic.annotation.clear"}):
        parser._option_string_actions["--allow-write"].business_required = True
    elif path == "job.rules" or ((handler is _handle_ops or parser.get_default("command_views")) and path != "storage.estimate"):
        parser._option_string_actions["--allow-write"].help = argparse.SUPPRESS
    if handler is _handle_ops_write:
        inputs = {"request_file", "request_json"}
    elif handler is _handle_ops or parser.get_default("command_views") or path in {
        "job.list", "job.diagnose", "catalog.table.freshness",
    }:
        inputs = {"file", "stdin"}
    else:
        return
    actions = [a for a in parser._actions if a.dest in inputs and a.help is not argparse.SUPPRESS]
    if actions:
        compatibility = parser.add_argument_group("Compatibility input (use instead of business parameters)")
        if parser.get_default("detail_views"):
            compatibility.description = "Keep the view selection. The command supplies the section."
        for action in actions:
            parser._optionals._group_actions.remove(action)
            compatibility._group_actions.append(action)


def _collect(children, prefix, definitions):
    for name, child in children.choices.items():
        path = (*prefix, name)
        if child.get_default("handler") is not None:
            definitions[".".join(path)] = (child, _summary(children, name))
        nested = _subparsers(child)
        if nested is not None:
            _collect(nested, path, definitions)


def _summary(children, name):
    return next((choice.help for choice in children._get_subactions() if choice.dest == name), "")


def _subparsers(parser):
    return next((item for item in parser._actions if isinstance(item, argparse._SubParsersAction)), None)


def _add_groups(parser):
    root = _subparsers(parser) or parser.add_subparsers(dest="public_group", prog=parser.prog)
    return {
        group: root.add_parser(group, help=help_text, allow_abbrev=False, formatter_class=parser.formatter_class)
        for group, help_text in GROUPS.items()
    }


def _mount(groups, path, original, source, summary, *, copy_description=True, keep_query_mode=False):
    parts = path.split(".")
    for length in range(1, len(parts) - 1):
        parent_name = ".".join(parts[:length])
        group = ".".join(parts[:length + 1])
        if group not in groups:
            parent = groups[parent_name]
            args = _subparsers(parent) or parent.add_subparsers(required=True, metavar="<command>")
            title = parts[length].replace("-", " ").capitalize()
            groups[group] = args.add_parser(parts[length], help=title, allow_abbrev=False,
                                            formatter_class=parent.formatter_class)
    parent = groups[".".join(parts[:-1])]
    args = _subparsers(parent) or parent.add_subparsers(required=True, metavar="<command>")
    # The parent supplies options only. Subcommands and existing compatibility
    # spellings never become choices in the public tree.
    options = copy.copy(original)
    def included(action):
        return (not isinstance(action, argparse._SubParsersAction) and action.dest != "help"
                and not (source == "query" and action.dest == "mode" and not keep_query_mode))

    options._actions = [copy.copy(action) for action in original._actions if included(action)]
    copied_actions = dict(zip((action for action in original._actions if included(action)), options._actions))
    options._action_groups = []
    for action_group in original._action_groups:
        filtered = copy.copy(action_group)
        filtered._group_actions = [copied_actions[action] for action in action_group._group_actions if action in copied_actions]
        options._action_groups.append(filtered)
    options._mutually_exclusive_groups = []
    for exclusive in original._mutually_exclusive_groups:
        filtered = copy.copy(exclusive)
        if exclusive._container is original:
            filtered._container = options
        filtered._group_actions = [copied_actions[action] for action in exclusive._group_actions if action in copied_actions]
        if filtered._group_actions:
            options._mutually_exclusive_groups.append(filtered)
    leaf = args.add_parser(
        parts[-1], help=summary, allow_abbrev=False, parents=[options],
        formatter_class=original.formatter_class,
        description=original.description if copy_description else None,
        epilog=original.epilog if copy_description else None,
    )
    defaults = {key: value for key, value in original._defaults.items()
                if key not in {"manifest_parser", "resolved_command"}}
    leaf.set_defaults(**defaults, resolved_command=source, public_command=path, manifest_operation=source,
                      command_group=source.split(".")[0])
    groups[path] = leaf
    return leaf


def _section_help(summary, path, routes):
    if path not in routes:
        return summary
    return path.replace(".", " ").replace("-", " ").capitalize()


def _configure_sections(parser, routes, *, optional):
    if len(routes) == 1 and "" in routes and not optional:
        source, section = routes[""]
        parser.set_defaults(request_section=section)
        example = OPS_REQUEST_EXAMPLES.get(source) or {}
        if example.get("section") == section:
            parser.epilog = _request_example({key: value for key, value in example.items() if key != "section"})
        else:
            parser.epilog = None
        return
    if "file" not in {action.dest for action in parser._actions}:
        request = parser.add_mutually_exclusive_group()
        request.add_argument("--file", help="Read a JSON request from a regular file")
        request.add_argument("--stdin", action="store_true", help="Read a JSON request from standard input")
    views = {name: route for name, route in routes.items() if name}
    if not optional and "" not in routes and len(views) == 1:
        parser.set_defaults(command_view=next(iter(views)))
    else:
        parser.add_argument("--view", dest="command_view", choices=sorted(views),
                            required=not optional and "" not in routes,
                            help="Select the scope or source view for this read")
    parser.set_defaults(command_views=routes)
    if optional and parser.get_default("resolved_command") in {
        "auth.role-table-acl", "auth.role-members", "meta.package-describe",
    }:
        for action in parser._actions:
            if action.dest == "name":
                action.nargs = "?"
            if action.dest in {"project", "object_name"}:
                action.required = False
    if optional:
        source_help = "Without --view, this command uses the default request and source."
        parser.epilog = f"{parser.epilog}\n\n{source_help}" if parser.epilog else source_help
    elif views:
        parser.epilog = "Available views: " + ", ".join(sorted(views)) + "."


def _configure_permission(parser):
    parser.add_argument("--source", dest="command_view", choices=["fe", "control-plane"], default="fe",
                        help="Check effective FE permission or the control-plane table ACL")
    request = parser.add_mutually_exclusive_group()
    request.add_argument("--file", help="Read a control-plane request from a regular file")
    request.add_argument("--stdin", action="store_true", help="Read a control-plane request from standard input")
    for action in parser._actions:
        if action.dest in {"object_name", "operation"}:
            action.required = False
    parser.set_defaults(command_views={"control-plane": ("auth.check-table-acl", None)})
    parser.epilog = "The default FE check uses your current identity. File input requires --source control-plane."


def _configure_project_properties(parser):
    parser.add_argument("--key", help="Read one exact raw property")
    parser.add_argument("--project", help="Exact project name")
    parser.set_defaults(command_key_view=True)


def resolve_command_view(args):
    """Resolve optional sources before the CLI evaluates policy or dispatches."""
    if not hasattr(args, "public_command"):
        return
    views = getattr(args, "command_views", {})
    selected = views.get(getattr(args, "command_view", ""))
    if selected is not None:
        defaults, section = selected
        if args.public_command == "permission.can-i":
            args.acl_action = args.operation
        args.handler = defaults["handler"]
        args.operation = defaults["operation"]
        args.resolved_command = defaults["resolved_command"]
        args.request_section = section
        args.use_view_request = True
    elif getattr(args, "command_view", None) is None and args.public_command in {
        "permission.role.acl.get", "permission.package.get", "permission.role.members.list",
    } and (args.file or args.stdin):
        args.handler = _require_source_view
    if getattr(args, "command_key_view", False) and args.key:
        args.resolved_command = "meta.project.get"
        args.handler = _property_key


def _property_key(app, args, stdout):
    from .meta import _handle_native_project

    if not args.project or args.stdin or args.file:
        raise ValidationError("Supply --project with --key and omit the JSON request.")
    _handle_native_project(app, args, stdout)


def _require_source_view(app, args, stdout):
    raise ValidationError("Select a source using --view when supplying a JSON request.")


def _request_example(value):
    return "Example request JSON for --stdin or --file\n" + json.dumps(value)
