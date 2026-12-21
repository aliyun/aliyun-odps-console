"""Data command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _csv_arg_list, _make_parser, positive_int
from ..commands.resource import _add_ops_command
from ..presentation.results import _emit_envelope

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
    data_parser = _make_parser(subparsers, "data", "data", help="Data exploration commands")
    data_subparsers = _add_required_subparsers(data_parser, dest="data_command")

    data_sample = _make_parser(data_subparsers, "sample", "data.sample", help="Sample rows")
    data_sample.add_argument("table_name", help="Table name (schema.table or table)")
    data_sample.add_argument("--rows", type=positive_int, default=5, help="Number of sample rows (default: 5)")
    data_sample.add_argument("--partition", help="Partition specification")
    data_sample.add_argument("--columns", help="Comma-separated column names")
    data_sample.add_argument("--project", help="Target MaxCompute project")
    data_sample.add_argument("--schema", help="Schema name (overrides session default)")
    data_sample.add_argument("--json", action="store_true", help="Output as JSON envelope")
    data_sample.set_defaults(handler=_handle_data_sample)

    data_profile = _make_parser(data_subparsers, "profile", "data.profile", help="Profile table data")
    data_profile.add_argument("table_name", help="Table name (schema.table or table)")
    data_profile.add_argument("--partition", help="Partition specification")
    data_profile.add_argument("--project", help="Target MaxCompute project")
    data_profile.add_argument("--schema", help="Schema name (overrides session default)")
    data_profile.add_argument("--json", action="store_true", help="Output as JSON envelope")
    data_profile.set_defaults(handler=_handle_data_profile)

    data_upload = _make_parser(data_subparsers, "upload", "data.upload", help="Upload a CSV/TSV file into a table")
    data_upload.description = "Run --dry-run first. Check the target, partition and row mapping before using --allow-write."
    data_upload.add_argument("table_name", help="Table name (schema.table or table)")
    data_upload.add_argument("--file", required=True, help="Path to local CSV/TSV file")
    data_upload.add_argument("--partition", help="Partition spec, e.g. ds=20260508")
    data_upload.add_argument(
        "--create-partition",
        action="store_true",
        help="Explicitly allow Tunnel to create the partition when it is missing",
    )
    data_upload.add_argument("--overwrite", action="store_true",
                             help="Use INSERT OVERWRITE semantics for the partition/table")
    data_upload.add_argument("--delimiter", default=",", help="Field delimiter (default: ,)")
    data_upload.add_argument("--no-header", dest="has_header", action="store_false",
                             default=True, help="Treat the first row as data, not header")
    data_upload.add_argument("--null-marker", default=r"\N",
                             help=r"Token interpreted as SQL NULL (default: \N)")
    data_upload.add_argument("--schema", help="Schema name (overrides session default)")
    data_upload.add_argument("--block-size", type=positive_int, default=10000,
                             help="Rows per Tunnel block (default: 10000)")
    data_upload.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Validate table schema, CSV row widths, and mapped value types "
            "without creating an upload session"
        ),
    )
    data_upload.add_argument("--project", help="Target MaxCompute project")
    data_upload.add_argument("--json", action="store_true", help="Output as JSON envelope")
    data_upload.set_defaults(handler=_handle_data_upload)

    data_download = _make_parser(data_subparsers, "download", "data.download", help="Download a table/partition to a CSV/TSV file")
    data_download.add_argument("table_name", help="Table name (schema.table or table)")
    data_download.add_argument("--output", required=True, help="Path to local CSV/TSV file to write")
    data_download.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing output file (default: fail if it already exists)",
    )
    data_download.add_argument("--partition", help="Partition spec, e.g. ds=20260508")
    data_download.add_argument("--columns", help="Comma-separated subset of columns")
    data_download.add_argument("--limit", type=positive_int, help="Maximum rows to download")
    data_download.add_argument("--delimiter", default=",", help="Field delimiter (default: ,)")
    data_download.add_argument("--no-header", dest="write_header", action="store_false",
                               default=True, help="Suppress header row in output")
    data_download.add_argument("--null-marker", default="",
                               help=r"SQL NULL token (default: empty string). For re-upload, use --null-marker '\N' on both commands")
    data_download.add_argument("--project", help="Target MaxCompute project")
    data_download.add_argument("--schema", help="Schema name (overrides session default)")
    data_download.add_argument("--json", action="store_true", help="Output as JSON envelope")
    data_download.set_defaults(handler=_handle_data_download)

    tunnel = _make_parser(data_subparsers, "tunnel", "data.tunnel", help="Inspect Tunnel transfer metrics and details")
    tunnel_commands = _add_required_subparsers(tunnel, dest="tunnel_command")
    tunnel_metrics = _add_ops_command(
        tunnel_commands, "metrics", "data.tunnel.metrics", "tunnel_metrics_query",
        "Read raw Tunnel metrics or a scoped Slot, throughput, or request summary",
    )
    tunnel_metrics.add_argument(
        "--summary", dest="tunnel_summary", choices=("slot", "throughput", "request"),
        help="Summarize metrics for an exact project and/or Tunnel Quota. Supply only project, quota, and window.",
    )
    _add_ops_command(tunnel_commands, "detail", "data.tunnel.detail", "tunnel_detail_get",
                     "Read bounded Tunnel usage or request detail")


def _handle_data_sample(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    columns = _csv_arg_list(args.columns)
    envelope = app.data_sample(
        args.table_name,
        rows=args.rows,
        partition=args.partition,
        columns=columns or None,
        project=args.project,
        schema=getattr(args, "schema", None),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_data_profile(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.data_profile(
        args.table_name,
        partition=args.partition,
        project=args.project,
        schema=getattr(args, "schema", None),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_data_upload(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.data_upload(
        args.table_name,
        args.file,
        partition=args.partition,
        create_partition=args.create_partition,
        overwrite=args.overwrite,
        delimiter=args.delimiter,
        has_header=args.has_header,
        null_marker=args.null_marker,
        block_size=args.block_size,
        project=args.project,
        schema=getattr(args, "schema", None),
        dry_run=args.dry_run,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_data_download(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    columns = _csv_arg_list(args.columns)
    envelope = app.data_download(
        args.table_name,
        args.output,
        overwrite=args.overwrite,
        partition=args.partition,
        columns=columns or None,
        limit=args.limit,
        delimiter=args.delimiter,
        write_header=args.write_header,
        null_marker=args.null_marker,
        project=args.project,
        schema=getattr(args, "schema", None),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
