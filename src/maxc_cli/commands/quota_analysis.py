"""CLI entry points for Quota analysis."""

from ..presentation.results import _emit_envelope
from .contracts import CommandContract, _manifest_condition, _manifest_effect
from .registry import _add_required_subparsers, _make_parser


def _analysis_effects():
    return [
        _manifest_effect("remote", "create", "quota_analysis_task", confirmation="--allow-write for the exact analysis"),
        _manifest_effect("remote", "read", "quota_analysis_task"),
    ]


def _resume_effects():
    return [
        _manifest_effect("remote", "read", "quota_analysis_task"),
        _manifest_effect("remote", "create", "quota_analysis_task",
                         when=_manifest_condition("allow_write", equals=True), confirmation="--allow-write for the exact analysis"),
    ]


def register_analysis(children):
    group = _make_parser(children, "analysis", "quota.analysis", help="Analyze compute Quota demand and capacity")
    modes = _add_required_subparsers(group, dest="quota_analysis_mode")
    for mode, help_text in (
        ("demand", "Build a typical daily CU demand profile"),
        ("assess", "Simulate the current plan at business baseline times"),
        ("recommend", "Recommend and simulate a CU plan for specified delay goals"),
        ("resume", "Continue the original analysis from its local receipt"),
    ):
        command = f"quota.analysis.{mode}"
        leaf = _make_parser(modes, mode, command, help=help_text)
        leaf.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
        leaf.add_argument("--summary", action="store_true", help="Return hourly demand peaks instead of minute series")
        leaf.add_argument("--wait", type=int, default=25, help="Seconds to poll before returning an analysisRef")
        if mode == "resume":
            leaf.description = ("Use the analysisRef from the original call. This reads progress by default. "
                                "Only add --allow-write if authorized to start any remaining tasks.")
            leaf.add_argument("analysis_ref", help="Receipt returned by the original MaxC analysis")
            contract = CommandContract(effects=_resume_effects)
        else:
            leaf.description = (
                "Choose --quota alone or --projects with " + ("a required" if mode == "assess" else "an optional")
                + " --target-quota. By default, dates span the 30 days ending yesterday. "
                "Dates must be at most 31 days apart. Starting an analysis requires --allow-write."
            )
            scope = leaf.add_mutually_exclusive_group(required=True)
            scope.add_argument("--quota", help="Exact compute Quota nickname")
            scope.add_argument("--projects", help="Comma-separated projects to move to prepaid compute")
            leaf.add_argument("--target-quota", help="Existing prepaid Quota to receive the selected projects")
            leaf.add_argument("--start-date", help="First historical date, YYYY-MM-DD")
            leaf.add_argument("--end-date", help="Last historical date, YYYY-MM-DD")
            if mode == "assess":
                leaf.add_argument("--baseline", action="append", required=True, help="Business baseline HH:MM, repeatable")
            if mode == "recommend":
                leaf.add_argument("--target", action="append", required=True, help="Delay goal HH:MM=Nm, repeatable")
            contract = CommandContract(effects=_analysis_effects, write_opt_in=True)
        leaf.set_defaults(handler=_handle_analysis, resolved_command=command, maxc_contract=contract)


def _handle_analysis(app, args, stdout):
    from ..workflows.operation_sources import OperationSources
    from ..workflows.quota_analysis import analysis_request, run_analysis

    mode = args.resolved_command.rsplit(".", 1)[-1]
    request = None
    if mode != "resume":
        request = analysis_request(
            mode, quota=args.quota, projects=args.projects, target_quota=args.target_quota,
            start=args.start_date, end=args.end_date,
            baselines=getattr(args, "baseline", None), targets=getattr(args, "target", None),
        )
    envelope = run_analysis(
        app, OperationSources(app.backend), mode, request=request,
        analysis_ref=getattr(args, "analysis_ref", None), wait=args.wait,
        allow_write=args.allow_write, user_agent=getattr(args, "user_agent", None), summary=args.summary,
    )
    app.log(envelope.command, envelope.status, envelope.metadata)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
