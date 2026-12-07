"""Storage command registration and handlers."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..commands.registry import _add_required_subparsers, _make_parser
from ..commands.resource import _add_ops_command

if TYPE_CHECKING:
    pass


def register(subparsers):
    storage = _make_parser(subparsers, "storage", "storage", help="Read storage information")
    storage_commands = _add_required_subparsers(storage, dest="storage_command")
    _add_ops_command(storage_commands, "usage", "storage.usage", "storage_usage_query",
                     "Read storage size at one source date for a table, schema, or current principal")
    _add_ops_command(storage_commands, "recommendations", "storage.recommendations", "storage_recommendations_list",
                     "Read source storage recommendations")
    _add_ops_command(storage_commands, "details", "storage.details", "storage_details_get",
                     "Read source storage comparison, partition or recommendation evidence")
    _add_ops_command(storage_commands, "trend", "storage.trend", "storage_trend_get",
                     "Read storage metrics over a bounded project window")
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
