"""Main OdpsBackend class combining all mixins."""

import re
import sys
import warnings
from itertools import islice
from typing import TYPE_CHECKING, Any

from .auth.providers import resolve_auth_connection
from .backends.catalog.search import CatalogMixin
from .backends.catalog.semantic import SemanticMixin
from .backends.fe.auth import AuthMixin
from .backends.fe.errors import translate_odps_error
from .backends.fe.job import JobMixin
from .backends.fe.meta import MetaMixin
from .backends.fe.project import project_operation
from .backends.fe.query import _write_operation
from .backends.fe.request import _request_options
from .backends.fe.security import execute_security_operation
from .backends.tunnel.data import DataMixin
from .config import MaxCConfig
from .contracts.values import _dt_to_iso, record_to_dict
from .exceptions import FeatureUnavailableError, MaxCError, ValidationError
from .models import QueryResult
from .sql.statements import (
    detect_operation,
    extract_table_names,
    sql_keyword_tokens,
    sql_statements,
)
from .workflows import metadata_sources
from .workflows.operation_sources import OperationSources
from .workflows.operations import OperationWorkflows

if TYPE_CHECKING:
    from zoneinfo import ZoneInfo

# When the pyodps instance tunnel is unavailable, pyodps emits a UserWarning
# and falls back to the CSV result reader, which caps results at 10000 rows.
# We surface these into the envelope so agents (and humans reading --json)
# know the result was truncated. Patterns match against the warning text
# (see pyodps `Instance.open_reader` in models/instance.py).
_FALLBACK_WARNING_RULES: 'list[tuple[str, str]]' = [
    (
        "Instance tunnel timed out",
        "Instance tunnel timed out — result was fetched via the CSV fallback path "
        "and is capped at 10000 rows. Try merging small files on the source table.",
    ),
    (
        "Instance tunnel not supported",
        "Instance tunnel not supported by this MaxCompute service — result was "
        "fetched via the CSV fallback path and is capped at 10000 rows.",
    ),
    (
        "Project or data under protection",
        "Project or data is under protection — result is capped at 10000 rows.",
    ),
]


def _summarize_fallback_warning(message: 'str') -> 'str | None':
    """Map a pyodps fallback UserWarning message to an agent-facing summary.

    Returns None when the message doesn't match a known fallback pattern.
    """
    for needle, summary in _FALLBACK_WARNING_RULES:
        if needle in message:
            return summary
    return None


_RAW_RESULT_COLUMNS = ("task_name", "result")


def _raw_task_result_rows(task_results: 'dict[str, Any]') -> 'list[dict[str, Any]]':
    """Materialize raw task results as single-column rows for degraded reads.

    Used when the tabular result reader cannot parse the server's CSV text
    (e.g. unquoted commas inside SHOW INDEXES column values). The original
    result strings are returned verbatim without type casting.
    """
    return [
        {
            "task_name": str(name),
            "result": "" if value is None else str(value),
        }
        for name, value in task_results.items()
    ]


def _show_partition_rows(task_results: 'Any') -> 'list[dict[str, str]]':
    """SHOW PARTITIONS emits headerless lines, not a CSV table with a header."""
    if not isinstance(task_results, dict):
        raise ValueError("SHOW PARTITIONS returned invalid task results")
    rows = []
    for text in task_results.values():
        if text is None:
            continue
        if not isinstance(text, str):
            raise ValueError("SHOW PARTITIONS returned invalid task result text")
        # Split only protocol line endings; Unicode separators may be values.
        rows.extend({"partition": line.removesuffix("\r")} for line in text.split("\n") if line.removesuffix("\r"))
    return rows




class OdpsBackend(
    OperationWorkflows,
    JobMixin,  # JobMixin extends QueryMixin
    CatalogMixin,
    SemanticMixin,
    MetaMixin,
    DataMixin,
    AuthMixin,
):
    """MaxCompute backend for production use."""

    describe_table_definition = metadata_sources.describe_table_definition
    list_schemas = metadata_sources.list_schemas

    supports_remote_jobs = True
    supports_cost_check = True

    def native_project(self, command, project, **options):
        if command == "meta.project.enable-schema":
            if options.get("confirm_project") != project:
                raise ValidationError("--confirm-project must exactly match --project.")
            key = "odps.schema.model.enabled"
            current = project_operation(self.client, "meta.project.get", project, key=key)
            if str(current["value"]).lower() == "true":
                return {"schemaEnabled": True, "changed": False}
            source = OperationSources(self).enable_project_schema(project)
            return {"source": source, "verification": "read_back_required"}
        return project_operation(self.client, command, project, **options)

    def native_security(self, command, project, name, **options):
        return execute_security_operation(self.client, command, project, name, **options)

    def create_named_object(self, target: str, project: str, name: str) -> None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", project):
            raise ValidationError("Use an exact ODPS project name, without qualifiers.")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,254}", name):
            raise ValidationError("Use an unquoted ODPS name containing only letters, digits and underscores.")
        try:
            if target == "role":
                self.client.create_role(name, project=project)
            elif target == "schema":
                self.client.create_schema(name, project=project)
            elif target == "package":
                self.client.execute_security_query(f"CREATE PACKAGE {name}", project=project, output_json=False)
            else:
                raise ValidationError("Unsupported ODPS create target.")
        except MaxCError:
            raise
        except Exception as exc:
            raise translate_odps_error(exc, f"create_{target}") from exc

    def __init__(self, config: 'MaxCConfig', cache: 'Any | None' = None, *, require_project: bool = True) -> 'None':
        """Initialize OdpsBackend with configuration.

        Args:
            config: MaxCConfig instance.
            cache: Optional LocalCache instance for metadata caching
                (tenant_id, catalog_endpoint, etc.).
            require_project: Require a connection default for project-oriented commands.
        """
        self.config = config
        self._cache = cache
        resolved = resolve_auth_connection(config, cache=cache, require_project=require_project)
        self.project = config.default_project or resolved.project
        resolved.project = self.project
        resolved.settings = {**resolved.settings, "project": self.project}
        self.resolved_auth = resolved
        self.settings = resolved.settings
        self.setting_sources = resolved.setting_sources
        self.client = resolved.create_client()
        # 延迟获取 owner display name，避免不必要的 API 调用
        self._owner_display_name: str | None = None

    @_request_options()
    def _instance_to_query_result(
        self,
        instance,
        *,
        project: 'str',
        max_rows: 'int',
        sql: 'str',
        elapsed_ms: 'int',
        offset: 'int' = 0,
        result_timezone: 'ZoneInfo | None' = None,
    ) -> 'QueryResult':
        """Convert ODPS instance to QueryResult."""
        fallback_warnings: list[str] = []
        stream_has_more: bool | None = None
        statements = sql_statements(sql)
        keywords = sql_keyword_tokens(statements[0]) if len(statements) == 1 else []
        show_partitions = keywords[:2] == ["SHOW", "PARTITIONS"]
        show_create = keywords[:2] == ["SHOW", "CREATE"]
        show_security_metadata = keywords[:2] in (["SHOW", "ROLES"], ["SHOW", "PACKAGES"])
        show_document = show_create or show_security_metadata
        raw_result: str | None = None
        statement_operation = _write_operation(sql)
        instance_is_select = getattr(instance, "_is_select", None)
        confirmed_task_results = None
        resultless_statement = statement_operation is not None and instance_is_select is not True
        if not (show_partitions or show_document) and not resultless_statement and instance_is_select is False:
            try:
                task_results = instance.get_task_results()
            except Exception:
                # A result retrieval failure cannot prove an unknown statement
                # has no output. Keep its reader/error path and original job.
                pass
            else:
                if isinstance(task_results, dict):
                    confirmed_task_results = task_results
                    resultless_statement = not any(str(value or "").strip() for value in task_results.values())
                    if resultless_statement and sql.strip():
                        statement_operation = detect_operation(sql)
        if show_document or show_partitions:
            try:
                with _request_options(read_timeout=self.config.result_read_timeout):
                    task_results = instance.get_task_results()
                if show_document:
                    # These SHOW statements return a DDL or JSON document.
                    # The CSV fallback otherwise treats it as column names.
                    if not isinstance(task_results, dict) or any(
                        value is not None and not isinstance(value, str) for value in task_results.values()
                    ):
                        raise ValueError("SHOW returned invalid task results")
                    documents = [text for text in task_results.values() if text and text.strip()]
                    if len(documents) != 1:
                        subject = "SHOW CREATE" if show_create else " ".join(keywords[:2])
                        raise FeatureUnavailableError(f"{subject} did not return a single result document.")
                    raw_result = documents[0]
                    schema, rows, total_rows = [], [], 0
                else:
                    all_rows = _show_partition_rows(task_results)
                    schema = [{"name": "partition", "type": "string", "comment": ""}]
                    rows = all_rows[offset : offset + max_rows]
                    total_rows = len(all_rows)
            except Exception as exc:
                error = exc if isinstance(exc, MaxCError) else translate_odps_error(exc)
                error.instance_id = instance.id
                error.logview = self._safe_logview(instance)
                if error is exc:
                    raise
                raise error from exc
            degraded_reason = None
            resultless_statement = False
        elif resultless_statement:
            # Successful write statements have no tabular result. In
            # particular, PyODPS's DDL fallback reader may try to iterate a
            # missing task_results value and raise after the server job has
            # already succeeded. Do not open a reader for known writes.
            schema: list[dict[str, Any]] = []
            rows: list[dict[str, Any]] = []
            total_rows = 0
            degraded_reason: str | None = None
        else:
            degraded_reason = None
            try:
                # Capture pyodps's tunnel-fallback UserWarnings so we can surface
                # them via the envelope. catch_warnings(record=True) suppresses
                # default propagation; we re-emit to stderr below so humans
                # running without --json still see the original message.
                from odps.errors import ODPSError
                from requests.exceptions import RequestException
                from urllib3.exceptions import HTTPError

                reader_options = _request_options(
                    read_timeout=self.config.result_read_timeout,
                    local_timezone=result_timezone,
                )
                with reader_options, warnings.catch_warnings(record=True) as captured:
                    warnings.simplefilter("always")
                    try:
                        with instance.open_reader() as reader:
                            # Materialize records first. When pyodps falls back from
                            # the instance tunnel to CsvRecordReader (e.g. on tunnel
                            # timeout), the column metadata is parsed lazily from the
                            # CSV header during the first __next__ call — so we can
                            # only inspect it after iteration begins.
                            iterator = iter(reader)
                            skipped = sum(1 for _ in islice(iterator, offset))
                            records = list(islice(iterator, max_rows))
                            count = getattr(reader, "count", None)
                            # CSV fallback readers expose no count. Count the
                            # remaining accessible records without retaining
                            # them so a page is not mistaken for the full result.
                            if count is not None and int(count) < 0:
                                stream_has_more = next(iterator, None) is not None
                                accessible_count = -1 if stream_has_more else skipped + len(records)
                            else:
                                accessible_count = (
                                    skipped + len(records) + sum(1 for _ in iterator)
                                    if count is None else int(count)
                                )

                            reader_schema = getattr(reader, "schema", None)
                            if reader_schema is not None and hasattr(reader_schema, "columns"):
                                columns = list(reader_schema.columns)
                            else:
                                # Fallback path: CsvRecordReader exposes header columns
                                # via `_csv_columns` after iteration starts.
                                columns = list(getattr(reader, "_csv_columns", None) or [])

                            if not columns:
                                # Truly schema-less query-like result.
                                schema = []
                                rows = []
                                total_rows = 0
                            else:
                                schema = [
                                    {
                                        "name": column.name,
                                        "type": str(column.type),
                                        "comment": "",
                                    }
                                    for column in columns
                                ]
                                column_names = [column["name"] for column in schema]
                                rows = [
                                    record_to_dict(column_names, record.values)
                                    for record in records
                                ]
                                total_rows = accessible_count
                    except Exception as reader_exc:
                        if isinstance(reader_exc, (RequestException, HTTPError, OSError, ODPSError)):
                            raise
                        # Some SHOW results (e.g. multi-column SHOW INDEXES
                        # col_names) contain unquoted commas that make
                        # PyODPS's CSV reader raise IndexError while casting
                        # fields. The job itself succeeded, so degrade to the
                        # raw task-result text instead of failing the query.
                        task_results = (
                            confirmed_task_results
                            if confirmed_task_results is not None
                            else self._safe_task_results(instance)
                        )
                        if not any(str(value).strip() for value in task_results.values()):
                            # No raw text to degrade to — surface the real error.
                            raise
                        degraded_reason = str(reader_exc) or type(reader_exc).__name__
                        all_raw_rows = _raw_task_result_rows(task_results)
                        rows = all_raw_rows[offset : offset + max_rows]
                        schema = [{"name": name, "type": "string", "comment": ""}
                                  for name in _RAW_RESULT_COLUMNS]
                        total_rows = len(all_raw_rows)

                for w in captured:
                    msg_text = str(w.message)
                    summary = _summarize_fallback_warning(msg_text)
                    if summary is not None and summary not in fallback_warnings:
                        fallback_warnings.append(summary)
                    # Preserve human-visible stderr behavior for ALL captured warnings,
                    # including unrelated ones we don't summarize.
                    sys.stderr.write(
                        warnings.formatwarning(w.message, w.category, w.filename, w.lineno)
                    )
            except Exception as exc:
                error = translate_odps_error(exc)
                error.instance_id = instance.id
                error.logview = self._safe_logview(instance)
                raise error from exc

        if degraded_reason is not None:
            fallback_warnings.append(
                "Result reader failed to parse the task result "
                f"({degraded_reason}); returning the raw task result text "
                "verbatim in the `result` column without type casting."
            )

        if getattr(instance, "subquery_id", None) is not None:
            # PyODPS task costs describe the outer session, not this subquery.
            bytes_scanned, extra_metadata = None, {}
        else:
            bytes_scanned, extra_metadata = self._task_cost(instance)
        returned_rows = len(rows)
        has_more = stream_has_more if stream_has_more is not None and degraded_reason is None else total_rows > (offset + returned_rows)
        if total_rows < 0:
            fallback_warnings.append("MCQA does not expose a total row count; total_rows=-1 until the last page.")
        extra_metadata["current_offset"] = offset
        extra_metadata["logview"] = self._safe_logview(instance)
        if raw_result is not None:
            extra_metadata["result_kind"] = "text"
        elif degraded_reason is not None:
            extra_metadata["result_kind"] = "raw_task_result"
        if resultless_statement:
            extra_metadata["result_kind"] = "statement"
            if statement_operation is not None:
                extra_metadata["statement_operation"] = statement_operation

        return QueryResult(
            rows=rows,
            schema=schema,
            total_rows=total_rows,
            returned_rows=returned_rows,
            has_more=has_more,
            next_cursor=None,  # cursor 由 app 层生成
            elapsed_ms=elapsed_ms,
            bytes_scanned=bytes_scanned,
            project=project,
            sql_executed=sql.rstrip(";"),
            tables_used=extract_table_names(sql),
            warnings=fallback_warnings,
            job_id=instance.id,
            submitted_at=_dt_to_iso(self._raw_attr(instance, "start_time")),
            completed_at=_dt_to_iso(self._raw_attr(instance, "end_time")),
            session_task_name=getattr(instance, "_session_task_name", None),
            session_subquery_id=getattr(instance, "subquery_id", None),
            session_project_name=getattr(getattr(instance, "project", None), "name", None),
            session_is_select=getattr(instance, "_is_select", None),
            extra_metadata=extra_metadata,
            raw_result=raw_result,
            sql_timezone=result_timezone.key if result_timezone is not None else None,
        )

    def _task_cost(self, instance) -> 'tuple[int | None, dict[str, Any]]':
        """Get task cost from ODPS instance."""
        try:
            task_cost = instance.get_task_cost()
        except Exception:
            return None, {}
        if task_cost is None:
            return None, {}
        return (
            int(getattr(task_cost, "input_size", 0) or 0),
            {
                "task_cost_cpu": getattr(task_cost, "cpu_cost", None),
                "task_cost_memory": getattr(task_cost, "memory_cost", None),
                "estimated_input_size_bytes": getattr(task_cost, "input_size", None),
            },
        )
