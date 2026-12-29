
import shlex
from dataclasses import dataclass, field
from typing import Any


@dataclass
class ErrorPayload:
    code: 'str'
    message: 'str'
    suggestion: 'str | None'
    recoverable: 'bool'
    recovery_steps: 'list[str]' = field(default_factory=list)
    instance_id: 'str | None' = None
    logview: 'str | None' = None
    context: 'dict[str, Any] | None' = None
    # CLI-internal: tells _emit_envelope which exit code to surface for
    # failure envelopes. NOT serialized to the envelope JSON (schema 2.0
    # stays intact — agents reading the envelope never see it).
    exit_code: 'int' = 1
    # Server wording must not be rewritten to match the installed CLI name.
    verbatim_message: bool = False

    def to_dict(self) -> 'dict[str, Any]':
        from .runtime.invocation import distribution_cli_text

        payload: dict[str, Any] = {
            "code": self.code,
            "message": self.message if self.verbatim_message else distribution_cli_text(self.message),
            "recoverable": self.recoverable,
        }
        if self.suggestion:
            payload["suggestion"] = distribution_cli_text(self.suggestion)
        if self.recovery_steps:
            payload["recovery_steps"] = [
                distribution_cli_text(step) for step in self.recovery_steps
            ]
        if self.instance_id:
            payload["instance_id"] = self.instance_id
        if self.logview:
            from .contracts.logview import sanitize_logview_url

            payload["logview"] = sanitize_logview_url(self.logview, include_access_token=True)
        if self.context:
            payload["context"] = self.context
        return payload


class MaxCError(Exception):
    exit_code = 1
    error_code = "EXECUTION_FAILED"
    recoverable = True

    def __init__(
        self,
        message: 'str',
        *,
        suggestion: 'str | None' = None,
        recoverable: 'bool | None' = None,
        instance_id: 'str | None' = None,
        logview: 'str | None' = None,
        context: 'dict[str, Any] | None' = None,
    ) -> 'None':
        super().__init__(message)
        self.message = message
        self.suggestion = suggestion
        self.instance_id = instance_id
        self.logview = logview
        self.context = context
        if recoverable is None:
            self.recoverable = self.__class__.recoverable
        else:
            self.recoverable = recoverable

    def to_payload(self) -> 'ErrorPayload':
        return ErrorPayload(
            code=self.error_code,
            message=self.message,
            suggestion=self.suggestion,
            recoverable=self.recoverable,
            recovery_steps=self._default_recovery_steps(),
            instance_id=self.instance_id,
            logview=self.logview,
            context=self.context,
            exit_code=self.__class__.exit_code,
        )

    def _default_recovery_steps(self) -> 'list[str]':
        """Return command-oriented recovery steps for stable error codes."""
        # Lazy import avoids exceptions.py <-> utils.py import initialization.
        from .backends.request_context import current_agent_user_agent
        from .runtime.invocation import current_cli_entry_point

        cli = current_cli_entry_point()
        user_agent = current_agent_user_agent()

        def command(*parts: 'str', cloud: 'bool' = True) -> 'str':
            prefix = cli
            if cloud:
                rendered_user_agent = (
                    shlex.quote(user_agent) if user_agent else "<user_agent>"
                )
                prefix += f" --user-agent {rendered_user_agent}"
            return f"{prefix} {' '.join(parts)}"

        if self.error_code == "PERMISSION_DENIED" and (self.context or {}).get("provider") == "DataWorks":
            return [
                "Check the active DataWorks identity, region and workspace.",
                "Verify the OpenAPI grant for the action in the error context and the workspace role.",
                "Inspect the original operation before repeating any write.",
            ]

        if (self.context or {}).get("metadata_kind") == "function":
            if self.error_code == "PERMISSION_DENIED":
                return [
                    "Verify the selected project, schema, alias, and the operation named in the server error.",
                    "Use a known function contract for SQL execution only when that task is authorized.",
                    "Ask the function owner for missing metadata access; keep the current credentials.",
                ]
            if self.error_code == "NOT_FOUND":
                return [
                    "List functions in the verified scope: " + command("meta", "list-functions", "--project", "<project>", "--json"),
                    "Add --schema only when the verified function scope requires it.",
                    "Verify local project and schema: " + command("session", "show", "--json", cloud=False),
                ]

        steps: dict[str, list[str]] = {
            "PERMISSION_DENIED": [
                "Check the exact object and operation: "
                + command("permission", "can-i", "--table", "<table>", "--operation", "SELECT", "--json"),
                "Verify the active identity and project: "
                + command("auth", "whoami", "--json"),
                "Request the required permission from the MaxCompute project administrator.",
            ],
            "BACKEND_CONNECTION_ERROR": [
                "Check network connectivity to the configured MaxCompute endpoint.",
                "Verify credentials and endpoint: " + command("auth", "whoami", "--json"),
                "Inspect local configuration without a network call: "
                + command("agent", "context", "--json", cloud=False),
            ],
            "JOB_TIMEOUT": [
                "Continue waiting with a longer timeout: "
                + command("job", "wait", "<job_id>", "--timeout", "600", "--json"),
                "Inspect the current job state: "
                + command("job", "status", "<job_id>", "--json"),
                "Diagnose the job if it failed: "
                + command("job", "diagnose", "<job_id>", "--json"),
            ],
            "COST_LIMIT_EXCEEDED": [
                "Review the estimate: " + command("query", "cost", "<sql>", "--json"),
                "Reduce scanned partitions or projected columns before retrying.",
            ],
            "VALIDATION_ERROR": [
                "Correct the field named in the error message.",
                "Inspect command syntax: " + command("<command>", "--help", cloud=False),
                "Inspect local context: " + command("agent", "context", "--json", cloud=False),
            ],
            "NOT_FOUND": [
                "Search for the object: " + command("catalog", "table", "search", "<keyword>", "--json"),
                "Verify the active project and schema: "
                + command("session", "show", "--json", cloud=False),
                "List available tables: " + command("catalog", "table", "list", "--json"),
            ],
            "SQL_ERROR": [
                "Validate the plan without running the query: "
                + command("query", "explain", "<sql>", "--json"),
                "Inspect referenced table schemas: "
                + command("catalog", "table", "describe", "<table>", "--json"),
            ],
            "READ_ONLY_VIOLATION": [
                "Server-side read-only mode cannot be bypassed with the client --force flag.",
                "Use a user-approved change workflow and an environment that permits the exact DDL/DML operation.",
            ],
            "WRITE_OPERATION_REQUIRES_FORCE": [
                "This error is not authorization to write.",
                "If the user explicitly requested the exact non-read SQL, verify its project, schema, target, and effect.",
                "Submit only the approved statement or complete script with --allow-write --force.",
            ],
            "UNSUPPORTED_SQL_OPERATION": [
                "Use SELECT, SHOW, DESC, DESCRIBE, EXPLAIN, or a WITH query whose outer statement is read-only.",
                "Inspect the SQL error and active execution context before requesting a new execution.",
            ],
        }
        return steps.get(self.error_code, [])


class PermissionDeniedError(MaxCError):
    exit_code = 2
    error_code = "PERMISSION_DENIED"
    recoverable = False


class QuotaExceededError(MaxCError):
    exit_code = 3
    error_code = "QUOTA_EXCEEDED"
    recoverable = True


class SqlError(MaxCError):
    exit_code = 4
    error_code = "SQL_ERROR"
    recoverable = False


class CostLimitExceededError(MaxCError):
    exit_code = 5
    error_code = "COST_LIMIT_EXCEEDED"
    recoverable = False


class NotFoundError(MaxCError):
    error_code = "NOT_FOUND"
    recoverable = False


class ValidationError(MaxCError):
    error_code = "VALIDATION_ERROR"
    recoverable = False


class TwoTierNamespaceError(ValidationError):
    """The service explicitly confirmed that a project is not 3-tier."""


class FeatureUnavailableError(MaxCError):
    error_code = "FEATURE_UNAVAILABLE"
    recoverable = False


class BackendConnectionError(MaxCError):
    error_code = "BACKEND_CONNECTION_ERROR"
    recoverable = True


class TuningTimeoutError(BackendConnectionError):
    error_code = "SQL_AI_TUNING_TIMEOUT"
    recoverable = False

    def __init__(self, *, context):
        super().__init__(
            "SQL AI Tuning history timed out. The remote query may still be running. "
            "Do not repeat this request in the current run.",
            context=context,
        )


class UploadCommitOutcomeUnknownError(MaxCError):
    """A client interruption occurred after a Tunnel commit request began."""

    exit_code = 130
    error_code = "UPLOAD_COMMIT_OUTCOME_UNKNOWN"
    recoverable = False


class JobTimeoutError(MaxCError):
    error_code = "JOB_TIMEOUT"
    recoverable = True


class ReadOnlyError(SqlError):
    error_code = "READ_ONLY_VIOLATION"
    recoverable = False


class SchemaNotFoundError(NotFoundError):
    error_code = "SCHEMA_NOT_FOUND"
    recoverable = False


class TableNotFoundError(NotFoundError):
    error_code = "TABLE_NOT_FOUND"
    recoverable = False


class ColumnNotFoundError(NotFoundError):
    error_code = "COLUMN_NOT_FOUND"
    recoverable = False


class WriteOperationRequiresForceError(MaxCError):
    error_code = "WRITE_OPERATION_REQUIRES_FORCE"
    recoverable = False


class UnsupportedSqlOperationError(MaxCError):
    error_code = "UNSUPPORTED_SQL_OPERATION"
    recoverable = False


class CsvParseError(ValidationError):
    error_code = "CSV_PARSE_ERROR"
    recoverable = False

    def __init__(
        self,
        message: 'str',
        *,
        line: 'int | None' = None,
        column: 'str | None' = None,
        suggestion: 'str | None' = None,
    ) -> 'None':
        super().__init__(message, suggestion=suggestion)
        self.line = line
        self.column = column

    def to_payload(self) -> 'ErrorPayload':
        payload = super().to_payload()
        context: dict[str, Any] = dict(payload.context or {})
        if self.line is not None:
            context["line"] = self.line
        if self.column is not None:
            context["column"] = self.column
        if context:
            payload.context = context
        return payload
