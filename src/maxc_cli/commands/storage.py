"""Storage command registration and handlers."""

from __future__ import annotations

from ..commands.registry import _add_required_subparsers, _make_parser
from ..commands.resource import _add_ops_command
from .contracts import CommandContract, _manifest_condition, _manifest_effect


def configure_estimate(parser):
    parser.add_argument("--start-if-missing", action="store_true",
                        help="Allow starting a project estimate on a cache miss. Requires --allow-write.")
    parser.set_defaults(maxc_contract=CommandContract(
        write_opt_in=lambda args: args.start_if_missing,
        effects=lambda: [
            _manifest_effect("remote", "read", "storage_estimate"),
            _manifest_effect("remote", "create", "storage_estimate_task",
                             when=_manifest_condition("start_if_missing", equals=True),
                             confirmation="--allow-write for this project and storage thresholds"),
        ],
    ))


def register(subparsers):
    storage = _make_parser(subparsers, "storage", "storage", help="Read storage information")
    storage_commands = _add_required_subparsers(storage, dest="storage_command")
    _add_ops_command(storage_commands, "usage", "storage.usage", "storage_usage_query",
                     "Read dated storage size for a table, schema or current principal, or rank tables across a project")
    _add_ops_command(storage_commands, "recommendations", "storage.recommendations", "storage_recommendations_list",
                     "Read source storage recommendations")
    _add_ops_command(storage_commands, "details", "storage.details", "storage_details_get",
                     "Read source storage comparison, partition or recommendation evidence")
    _add_ops_command(storage_commands, "trend", "storage.trend", "storage_trend_get",
                     "Read a project storage trend or one day of storage by type for the current account")
    auto_cluster = _make_parser(
        storage_commands, "auto-cluster", "storage.auto-cluster", help="Read automatic clustering information",
    )
    auto_cluster_commands = _add_required_subparsers(auto_cluster, dest="auto_cluster_command")
    _add_ops_command(auto_cluster_commands, "list", "storage.auto-cluster.list", "auto_cluster_inventory_list",
                     "List source auto-cluster objects")
    _add_ops_command(auto_cluster_commands, "recommendations", "storage.auto-cluster.recommendations",
                     "auto_cluster_recommendations_list", "List auto-clustering recommendations for a project")
    _add_ops_command(auto_cluster_commands, "details", "storage.auto-cluster.details", "auto_cluster_details_get",
                     "Read exact automatic clustering details, utilization or related jobs")
    materialized_views = _make_parser(
        storage_commands, "mv", "storage.mv", help="Read materialized views and recommendations",
    )
    mv_commands = _add_required_subparsers(materialized_views, dest="mv_command")
    for name, operation, summary in (
        ("list", "mv_observations_list", "List materialized view state and observed savings"),
        ("recommendations", "mv_recommendations_list", "List source materialized view recommendations"),
        ("recommendation-utility", "mv_recommendation_utility_get", "Read estimated recommendation utility for a project"),
        ("details", "mv_details_get", "Read AutoMV details, trends, recommendation objects or jobs"),
    ):
        _add_ops_command(mv_commands, name, "storage.mv." + name, operation, summary)
