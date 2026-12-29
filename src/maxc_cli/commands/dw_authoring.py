"""Shared DataWorks development and publication contract."""

from ..presentation.results import _emit_envelope
from .contracts import CommandContract, _manifest_effect
from .registry import _make_parser, positive_int

_OPERATIONS = {
    "node": {
        "get": "Inspect one IDE node and its publication revision without exposing code",
        "plan": "Check a periodic FlowSpec and bind its plan to the target and existing revision",
        "save": "Save one reviewed periodic development node without publishing",
    },
    "sync": {
        "plan": "Check a periodic offline synchronization Node FlowSpec",
        "create": "Create an offline synchronization development node without publishing",
    },
    "deployment": {
        "submit": "Submit the reviewed revision for publication without advancing stages",
        "status": "Observe an existing publication without advancing it",
        "resume": "Advance one named stage of the original publication",
        "verify": "Compare production against the original publication snapshot",
    },
}


def _contract(group, action):
    write = action in {"save", "create", "submit", "resume"}
    confirmation = "--ack-production" if group == "deployment" else "--force"

    def effects():
        result = []
        if action in {"plan", "save", "create"}:
            result.append(_manifest_effect("local", "read", "dataworks_spec"))
        if group == "deployment" and action != "status":
            result.append(
                _manifest_effect(
                    "local",
                    "create" if action == "submit" else "read",
                    "dataworks_publication_receipt",
                )
            )
        if action != "plan" or group == "node":
            result.append(_manifest_effect("remote", "read", "dataworks_" + group))
        if write:
            kind = "create" if action in {"submit", "create"} else "data_mutation"
            result.append(
                _manifest_effect(
                    "remote",
                    kind,
                    "dataworks_" + group,
                    agent_allowed=False,
                    confirmation=confirmation,
                )
            )
        return result

    return CommandContract(effects=effects, write_opt_in=write)


def register_authoring(sub, group):
    for action, title in _OPERATIONS[group].items():
        path = f"dataworks.{group}.{action}"
        parser = _make_parser(sub, action, path, help=title, description=title)
        parser.add_argument(
            "--workspace-id", type=positive_int, required=True, help="DataWorks workspace ID"
        )
        parser.add_argument("--json", action="store_true", help="Emit an Envelope v2 response")
        if action in {"plan", "save", "create"}:
            parser.add_argument(
                "--spec-file",
                required=True,
                help="Single Node FlowSpec JSON with owner and schedule, no credentials",
            )
        if group == "node" or action == "submit":
            parser.add_argument(
                "--node-id",
                type=positive_int,
                required=action in {"submit", "get"},
                help="Existing IDE node ID (omit for creation)",
            )
        if action in {"save", "create"}:
            parser.add_argument(
                "--plan-id", required=True, help="Fingerprint from the corresponding plan"
            )
            parser.add_argument(
                "--force",
                required=True,
                action="store_true",
                help="Confirm this exact development write",
            )
        if group == "deployment":
            if action == "submit":
                parser.add_argument(
                    "--revision", required=True, help="Reviewed revision from node get or save"
                )
            else:
                parser.add_argument(
                    "--deployment-id", required=True, help="Existing publication ID"
                )
            if action == "resume":
                parser.add_argument(
                    "--stage-code", required=True, help="Exact pending stage code from status"
                )
            if action in {"submit", "resume"}:
                parser.add_argument(
                    "--ack-production",
                    required=True,
                    action="store_true",
                    help="Confirm production scope",
                )
        parser.set_defaults(handler=_run, maxc_contract=_contract(group, action))


def _run(app, args, stdout):
    from ..workflows.dw_authoring import execute

    _emit_envelope(execute(app, args), args=args, stdout=stdout, default_format="json")
