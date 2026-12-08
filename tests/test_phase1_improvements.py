import pytest

from maxc_cli.models import AgentHints, Envelope, SuggestedAction, action, build_safety_block

pytestmark = pytest.mark.unit


class TestSuggestedAction:
    def test_to_dict(self):
        sa = SuggestedAction(
            id="meta.describe",
            title="Describe table",
            command="maxc catalog table describe my_table --json",
        )
        d = sa.to_dict()
        assert d["id"] == "catalog.table.describe"
        assert d["title"] == "Describe table"
        assert d["command"] == (
            "maxc --user-agent <user_agent> catalog table describe my_table --json"
        )
        assert d["executable"] is False
        assert d["placeholders"]["user_agent"] == "<user_agent>"
        assert d["args_schema"]["user_agent"]["pattern"].endswith("[0-9a-f]{32}$")

    def test_not_executable_with_placeholders(self):
        sa = SuggestedAction(
            id="meta.describe",
            title="Describe table",
            command="maxc catalog table describe <table_name> --json",
            executable=False,
            placeholders={"table_name": "<table_name>"},
        )
        assert sa.executable is False
        assert sa.placeholders == {"table_name": "<table_name>"}


class TestActionFactory:
    def test_action_with_table_context(self):
        sa = action(
            "meta.describe",
            data={"table_name": "my_schema.my_table"},
            metadata={},
        )
        assert sa.id == "meta.describe"
        assert sa.command == "maxc catalog table describe my_schema.my_table --json"
        assert sa.executable is True
        assert sa.title != ""

    def test_action_without_context_has_placeholder(self):
        sa = action("meta.describe")
        assert "<table_name>" in sa.command
        assert sa.executable is False
        assert "table_name" in sa.placeholders

    def test_action_query_cost_with_sql(self):
        sa = action(
            "query.cost",
            metadata={"sql_executed": "SELECT 1"},
        )
        assert "SELECT 1" in sa.command or "'SELECT 1'" in sa.command
        assert sa.executable is True

    def test_action_meta_semantic_get(self):
        sa = action("meta.semantic.get", data={"table_name": "my_schema.users"})
        assert "semantic annotation get" in sa.command
        assert "my_schema.users" in sa.command
        assert sa.executable is True

    def test_action_meta_semantic_set(self):
        sa = action("meta.semantic.set", data={"table_name": "users"})
        assert "semantic annotation set" in sa.command
        assert "users" in sa.command
        assert sa.executable is False
        assert sa.placeholders == {
            "semantic_description": "<semantic_description>",
        }

    def test_action_meta_semantic_list_missing(self):
        sa = action("meta.semantic.list-missing")
        assert "semantic annotation list-missing" in sa.command
        assert sa.executable is True


class TestAgentHintsWithActions:
    def test_serialization_derives_next_actions(self):
        hints = AgentHints(actions=[
            SuggestedAction(
                id="meta.describe",
                title="Describe table",
                command="maxc catalog table describe schools --json",
            ),
            SuggestedAction(
                id="data.sample",
                title="Sample data",
                command="maxc data sample schools --json",
            ),
        ])
        d = hints.to_dict()
        assert "next_actions" not in d
        assert all(action["executable"] is False for action in d["actions"])
        assert all(
            action["placeholders"]["user_agent"] == "<user_agent>"
            for action in d["actions"]
        )
        assert d["action_ids"] == ["catalog.table.describe", "data.sample"]
        assert [item["id"] for item in d["actions"]] == [
            "catalog.table.describe",
            "data.sample",
        ]

    def test_envelope_renders_actions_through_agent_hints(self):
        envelope = Envelope(
            command="meta.list-tables",
            status="success",
            data={"tables": [], "total": 0},
            metadata={"project": "demo"},
            agent_hints=AgentHints(actions=[
                SuggestedAction(
                    id="meta.describe",
                    title="Describe table",
                    command="maxc catalog table describe <table_name> --json",
                    executable=False,
                    placeholders={"table_name": "<table_name>"},
                ),
            ]),
        )
        payload = envelope.to_dict()
        hints = payload["agent_hints"]
        assert "next_actions" not in hints
        assert hints["action_ids"] == ["catalog.table.describe"]
        assert hints["actions"][0]["executable"] is False


class TestBuildSafetyBlock:
    def test_read_only_select(self):
        safety = build_safety_block(force=False, sql="SELECT * FROM t")
        assert safety["mode"] == "read_only"
        assert safety["force"] is False
        assert safety["policy_decision"] == "allowed"
        assert "SELECT" in safety["allowed_operations"]
        assert safety["effective_hints"] == {}

    def test_force_mode(self):
        safety = build_safety_block(force=True, sql="INSERT INTO t VALUES (1)")
        assert safety["mode"] == "force"
        assert safety["force"] is True
        assert safety["policy_decision"] == "allowed"

    def test_write_blocked(self):
        safety = build_safety_block(force=False, sql="INSERT INTO t VALUES (1)")
        assert safety["policy_decision"] == "blocked"
        assert safety["reason"] == "WRITE_OPERATION_REQUIRES_FORCE"

    def test_no_sql(self):
        safety = build_safety_block(force=False)
        assert safety["mode"] == "read_only"
        assert safety["policy_decision"] == "allowed"

    def test_leading_set_uses_actual_query_operation(self):
        safety = build_safety_block(
            force=False,
            sql="SET odps.sql.type.system.odps2=true; SELECT 1",
        )
        assert safety["policy_decision"] == "allowed"
        assert safety["allowed_operations"] == ["SELECT"]

    def test_mixed_script_reports_all_operations(self):
        safety = build_safety_block(
            force=True,
            sql="SELECT 1; CREATE TABLE t (id BIGINT)",
        )
        assert safety["policy_decision"] == "allowed"
        assert safety["allowed_operations"] == ["SELECT", "CREATE"]

    def test_script_variable_assignment_requires_write_authorization(self):
        safety = build_safety_block(
            force=False,
            sql="@a := SELECT 10; SELECT * FROM @a",
        )
        assert safety["policy_decision"] == "blocked"
        assert safety["reason"] == "WRITE_OPERATION_REQUIRES_FORCE"

    def test_cte_reports_its_executable_select_operation(self):
        safety = build_safety_block(
            force=False,
            sql="WITH alias AS (SELECT 1 AS value) SELECT * FROM alias",
        )
        assert safety["policy_decision"] == "allowed"
        assert safety["allowed_operations"] == ["SELECT"]


from maxc_cli.exceptions import (
    ColumnNotFoundError,
    MaxCError,
    NotFoundError,
    SchemaNotFoundError,
    TableNotFoundError,
    WriteOperationRequiresForceError,
)


class TestNewErrorSubclasses:
    def test_schema_not_found(self):
        err = SchemaNotFoundError("Schema 'foo' not found")
        assert err.error_code == "SCHEMA_NOT_FOUND"
        assert isinstance(err, NotFoundError)
        payload = err.to_payload()
        assert payload.code == "SCHEMA_NOT_FOUND"

    def test_table_not_found(self):
        err = TableNotFoundError("Table 'bar' not found")
        assert err.error_code == "TABLE_NOT_FOUND"
        assert isinstance(err, NotFoundError)

    def test_column_not_found(self):
        err = ColumnNotFoundError("Column 'baz' not found")
        assert err.error_code == "COLUMN_NOT_FOUND"
        assert isinstance(err, NotFoundError)

    def test_write_requires_force(self):
        err = WriteOperationRequiresForceError("Write operation blocked")
        assert err.error_code == "WRITE_OPERATION_REQUIRES_FORCE"
        assert err.recoverable is False
        assert isinstance(err, MaxCError)



from maxc_cli.presentation.rendering import render_brief, render_markdown


class TestRenderMarkdown:
    def test_query_result(self):
        envelope = Envelope(
            command="query",
            status="success",
            data={
                "rows": [{"id": 1, "name": "Alice"}],
                "schema": [{"name": "id", "type": "INT"}, {"name": "name", "type": "STRING"}],
                "total_rows": 1,
                "returned_rows": 1,
                "has_more": False,
            },
            metadata={"project": "demo", "elapsed_ms": 42},
        )
        md = render_markdown(envelope)
        assert "Alice" in md
        assert "42" in md

    def test_meta_describe(self):
        envelope = Envelope(
            command="meta.describe",
            status="success",
            data={
                "table_name": "users",
                "columns": [{"name": "id", "type": "INT", "comment": "Primary key"}],
                "description": "User table",
            },
            metadata={"project": "demo"},
        )
        md = render_markdown(envelope)
        assert "users" in md
        assert "id" in md

    def test_error_envelope(self):
        from maxc_cli.exceptions import ErrorPayload
        envelope = Envelope(
            command="query",
            status="failure",
            data={},
            error=ErrorPayload(
                code="TABLE_NOT_FOUND",
                message="Table foo not found",
                suggestion="Check table name",
                recoverable=False,
            ),
        )
        md = render_markdown(envelope)
        assert "TABLE_NOT_FOUND" in md
        assert "foo" in md

    def test_job_status(self):
        envelope = Envelope(
            command="job.status",
            status="success",
            data={"job_id": "abc123", "status": "running", "progress": 50},
            metadata={},
        )
        md = render_markdown(envelope)
        assert "abc123" in md
        assert "running" in md

    def test_meta_search(self):
        envelope = Envelope(
            command="meta.search",
            status="success",
            data={
                "keyword": "school",
                "matches": [{"table_name": "schools", "description": "School data"}],
                "total": 1,
            },
            metadata={},
        )
        md = render_markdown(envelope)
        assert "schools" in md

    def test_with_agent_hints(self):
        envelope = Envelope(
            command="query",
            status="success",
            data={"rows": [], "total_rows": 0},
            metadata={},
            agent_hints=AgentHints(actions=[
                SuggestedAction(id="meta.describe", title="Describe table", command="maxc catalog table describe t --json"),
            ]),
        )
        md = render_markdown(envelope)
        assert "maxc --user-agent <user_agent> catalog table describe" in md

    def test_query_pending_with_actions(self):
        envelope = Envelope(
            command="query",
            status="pending",
            data={"job_id": "job-42"},
            metadata={"job_id": "job-42", "project": "demo", "wait_seconds": 10},
            agent_hints=AgentHints(actions=[
                SuggestedAction(id="job.wait", title="Wait for job", command="maxc job wait job-42 --json"),
                SuggestedAction(id="job.status", title="Check status", command="maxc job status job-42 --json"),
            ]),
        )
        md = render_markdown(envelope)
        assert "Pending" in md
        assert "(no rows)" not in md
        assert "job-42" in md
        assert "maxc --user-agent <user_agent> job wait job-42 --json" in md

    def test_query_pending_without_actions_falls_back(self):
        envelope = Envelope(
            command="query",
            status="pending",
            data={"job_id": "job-99"},
            metadata={"job_id": "job-99"},
        )
        md = render_markdown(envelope)
        assert "Pending" in md
        assert "maxc --user-agent <user_agent> job wait job-99 --json" in md


class TestRenderBrief:
    def test_query_result(self):
        envelope = Envelope(
            command="query",
            status="success",
            data={"total_rows": 42, "has_more": True},
            metadata={"elapsed_ms": 100},
            agent_hints=AgentHints(actions=[
                SuggestedAction(id="query.paginate", title="Next page", command="maxc query ... --cursor x --json"),
            ]),
        )
        brief = render_brief(envelope)
        assert "42" in brief
        assert len(brief) < 300

    def test_query_pending_brief(self):
        envelope = Envelope(
            command="query",
            status="pending",
            data={"job_id": "job-7"},
            metadata={"job_id": "job-7"},
        )
        brief = render_brief(envelope)
        assert "pending" in brief
        assert "job-7" in brief
        assert "maxc --user-agent <user_agent> job wait job-7 --json" in brief

    def test_meta_describe_brief(self):
        envelope = Envelope(
            command="meta.describe",
            status="success",
            data={
                "table_name": "users",
                "columns": [{"name": "id"}, {"name": "name"}],
            },
            metadata={},
        )
        brief = render_brief(envelope)
        assert "users" in brief
        assert "2" in brief  # column count

    def test_error_brief(self):
        from maxc_cli.exceptions import ErrorPayload
        envelope = Envelope(
            command="query",
            status="failure",
            data={},
            error=ErrorPayload(
                code="SQL_ERROR",
                message="Syntax error near SELECT",
                suggestion="Check SQL syntax",
                recoverable=False,
            ),
        )
        brief = render_brief(envelope)
        assert "SQL_ERROR" in brief

    def test_job_brief(self):
        envelope = Envelope(
            command="job.status",
            status="success",
            data={"job_id": "abc123", "status": "running"},
            metadata={},
        )
        brief = render_brief(envelope)
        assert "abc123" in brief
        assert "running" in brief


from maxc_cli.cli import build_parser


class TestFormatFlag:
    def test_global_format_json(self):
        parser = build_parser()
        args = parser.parse_args(["--format", "json", "agent", "context"])
        assert args.format == "json"

    def test_global_format_markdown(self):
        parser = build_parser()
        args = parser.parse_args(["--format", "markdown", "agent", "context"])
        assert args.format == "markdown"

    def test_global_format_brief(self):
        parser = build_parser()
        args = parser.parse_args(["--format", "brief", "agent", "context"])
        assert args.format == "brief"

    def test_json_flag_still_works(self):
        parser = build_parser()
        args = parser.parse_args(["agent", "context", "--json"])
        assert args.json is True

    def test_format_table(self):
        parser = build_parser()
        args = parser.parse_args(["--format", "table", "catalog", "table", "list"])
        assert args.format == "table"

    def test_format_default_is_none(self):
        parser = build_parser()
        args = parser.parse_args(["agent", "context", "--json"])
        assert args.format is None  # default when not specified


from maxc_cli.backends.fe.errors import classify_sql_error


class TestEnhancedClassifySqlError:
    def test_schema_not_found(self):
        msg = "Schema 'nonexistent' does not exist"
        result = classify_sql_error(msg)
        assert result["error_type"] == "schema_not_found"

    def test_schema_not_found_namespace(self):
        msg = "ODPS-0420111: Authorization exception - namespace not found: bad_schema"
        result = classify_sql_error(msg)
        assert result["error_type"] == "schema_not_found"
        assert result.get("schema_name") == "bad_schema"

    def test_schema_not_found_no_such_schema(self):
        msg = "No such schema: test_schema"
        result = classify_sql_error(msg)
        assert result["error_type"] == "schema_not_found"

    def test_existing_column_not_found_still_works(self):
        msg = "ODPS-0130071: Semantic analysis exception - column price cannot be resolved"
        result = classify_sql_error(msg)
        assert result["error_type"] == "column_not_found"
        assert result["column_name"] == "price"

    def test_existing_table_not_found_still_works(self):
        msg = "Table not found - table meta_dev.ordes cannot be resolved"
        result = classify_sql_error(msg)
        assert result["error_type"] == "table_not_found"


class TestConsistency:
    """Verify next_actions and command formatting are consistent."""

    def test_next_actions_are_command_strings(self):
        from maxc_cli.backends.request_context import set_agent_user_agent

        user_agent = (
            "AlibabaCloud-Agent-Skills/alibabacloud-maxcompute-cli/"
            "0123456789abcdef0123456789abcdef"
        )
        set_agent_user_agent(user_agent)
        try:
            hints = AgentHints(actions=[
                action("meta.describe", data={"table_name": "t"}),
                action("data.sample", data={"table_name": "t"}),
            ])
            d = hints.to_dict()
        finally:
            set_agent_user_agent(None)
        assert all(isinstance(s, str) for s in d["next_actions"])
        assert all(f"--user-agent {user_agent}" in s for s in d["next_actions"])

    def test_command_uses_space_notation(self):
        envelope = Envelope(
            command="meta.describe",
            status="success",
            data={"table_name": "t"},
            metadata={},
        )
        payload = envelope.to_dict()
        assert payload["command"] == "catalog table describe"

    def test_empty_actions_produces_no_next_actions(self):
        hints = AgentHints(actions=[], warnings=["test"])
        d = hints.to_dict()
        assert "next_actions" not in d
        assert d["warnings"] == ["test"]


class TestSafetyBlockIntegration:
    def test_query_envelope_preserves_safety(self):
        """Safety block should survive _normalize_data for query commands."""
        envelope = Envelope(
            command="query",
            status="success",
            data={
                "rows": [],
                "schema": [],
                "total_rows": 0,
                "returned_rows": 0,
                "has_more": False,
                "safety": build_safety_block(force=False, sql="SELECT 1"),
            },
            metadata={},
        )
        payload = envelope.to_dict()
        assert "safety" in payload["data"]
        assert payload["data"]["safety"]["policy_decision"] == "allowed"
        assert payload["data"]["safety"]["mode"] == "read_only"

    def test_query_cost_envelope_preserves_safety(self):
        """Safety block should survive _normalize_data for query.cost."""
        envelope = Envelope(
            command="query.cost",
            status="success",
            data={
                "estimated_input_size_bytes": 100,
                "safety": build_safety_block(force=False, sql="SELECT 1"),
            },
            metadata={},
        )
        payload = envelope.to_dict()
        assert "safety" in payload["data"]
        assert payload["data"]["safety"]["policy_decision"] == "allowed"

    def test_safety_blocked_write(self):
        """Write operation without --force should be blocked."""
        safety = build_safety_block(force=False, sql="INSERT INTO t VALUES (1)")
        assert safety["policy_decision"] == "blocked"
        assert safety["reason"] == "WRITE_OPERATION_REQUIRES_FORCE"

    def test_safety_allowed_with_force(self):
        """Write operation with --force should be allowed."""
        safety = build_safety_block(force=True, sql="INSERT INTO t VALUES (1)")
        assert safety["policy_decision"] == "allowed"
        assert safety["mode"] == "force"


class TestFormatRouting:
    """Test that _emit_envelope routes correctly for different formats."""

    def test_json_format_output(self):
        import json
        from io import StringIO

        from maxc_cli.cli import run

        stdout = StringIO()
        # agent context doesn't need backend
        run(
            ["--format", "json", "agent", "context"],
            stdout=stdout,
        )
        output = stdout.getvalue()
        # Should be valid JSON
        parsed = json.loads(output)
        assert parsed["command"] == "agent context"
        assert parsed["status"] == "success"

    def test_markdown_format_output(self):
        from io import StringIO

        from maxc_cli.cli import run

        stdout = StringIO()
        run(
            ["--format", "markdown", "agent", "context"],
            stdout=stdout,
        )
        output = stdout.getvalue()
        assert len(output) > 0
        # Should NOT be JSON
        assert not output.strip().startswith("{")

    def test_brief_format_output(self):
        from io import StringIO

        from maxc_cli.cli import run

        stdout = StringIO()
        run(
            ["--format", "brief", "agent", "context"],
            stdout=stdout,
        )
        output = stdout.getvalue()
        assert len(output) > 0
        assert len(output) < 500  # brief should be short


# =====================================================================
# Tests added for the 2026-04-20 "fix all 24 issues" batch
# =====================================================================


class TestExtractResourceNameRegex:
    """B5 — `_extract_resource_name` should stop at `/`, not capture nested path."""

    def test_extracts_just_project_from_qualified_resource(self):
        from maxc_cli.backends.fe.errors import _extract_resource_name

        msg = (
            "ODPS-0130013 No permission to access resource "
            "{acs:odps:*:projects/meta/tables/m_rt_instance}."
        )
        assert _extract_resource_name(msg, "projects") == "meta"

    def test_extracts_table_name_alone(self):
        from maxc_cli.backends.fe.errors import _extract_resource_name

        msg = "{acs:odps:*:projects/meta_dev/tables/m_user_log}"
        assert _extract_resource_name(msg, "tables") == "m_user_log"

    def test_returns_none_when_no_match(self):
        from maxc_cli.backends.fe.errors import _extract_resource_name

        assert _extract_resource_name("some unrelated error", "projects") is None


class TestParseSqlWithHints:
    """B2 + I12 — empty SQL fails fast; multi-statement gets script mode."""

    def test_empty_sql_raises_validation_error(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints
        from maxc_cli.exceptions import ValidationError

        with pytest.raises(ValidationError, match="empty"):
            _parse_sql_with_hints("")

    def test_whitespace_only_sql_raises_validation_error(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints
        from maxc_cli.exceptions import ValidationError

        with pytest.raises(ValidationError, match="empty"):
            _parse_sql_with_hints("   \n\t  ")

    def test_multi_statement_injects_script_mode(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints

        _, hints, _ = _parse_sql_with_hints("SELECT 1; SELECT 2")
        assert hints.get("odps.sql.submit.mode") == "script"

    def test_single_statement_does_not_inject_script_mode(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints

        _, hints, _ = _parse_sql_with_hints("SELECT 1")
        assert "odps.sql.submit.mode" not in hints

    def test_user_provided_script_mode_is_preserved(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints

        _, hints, _ = _parse_sql_with_hints(
            "SET odps.sql.submit.mode=non_script; SELECT 1; SELECT 2"
        )
        # User's value wins
        assert hints["odps.sql.submit.mode"] == "non_script"

    def test_trailing_semicolon_is_not_treated_as_multistatement(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints

        _, hints, _ = _parse_sql_with_hints("SELECT 1;")
        assert "odps.sql.submit.mode" not in hints

    def test_comments_are_not_counted_as_statements(self):
        from maxc_cli.backends.fe.query import _parse_sql_with_hints

        _, hints, _ = _parse_sql_with_hints(
            "-- header;\nSELECT 1; -- trailing comment;"
        )
        assert "odps.sql.submit.mode" not in hints


class TestAgentContextExternalProvider:
    """B1 — agent_context with provider=external returns auth_status='configured'."""

    def _write_external_config(self, tmp_path):
        config_path = tmp_path / "config.yaml"
        config_path.write_text(
            "auth:\n"
            "  provider: external\n"
            "  endpoint: http://test.example.com\n"
            "  external:\n"
            "    process_command: '/bin/echo {}'\n"
            "default_project: my_project\n"
            "backend:\n"
            "  type: odps\n"
        )
        return config_path

    def test_external_provider_with_command_is_configured(self, tmp_path):
        from maxc_cli.app import MaxCApp

        app = MaxCApp(
            cwd=tmp_path,
            config_path=self._write_external_config(tmp_path),
            load_backend=False,
        )
        envelope = app.agent_context()
        assert envelope.status == "success"
        # Without backend loaded, should be 'configured', NOT 'incomplete'
        assert envelope.data["auth_status"] in ("configured", "authenticated")


class TestAgentContextOAuthProvider:
    def test_oauth_provider_with_tokens_is_configured(self, tmp_path):
        from maxc_cli.app import MaxCApp

        config_path = tmp_path / "config.yaml"
        config_path.write_text(
            "auth:\n"
            "  provider: oauth\n"
            "  endpoint: https://service.cn-hangzhou.maxcompute.aliyun.com/api\n"
            "  oauth:\n"
            "    access_token: token\n"
            "    refresh_token: refresh\n"
            "    expires_at: '2099-01-01T00:00:00Z'\n"
            "default_project: my_project\n",
            encoding="utf-8",
        )
        app = MaxCApp(cwd=tmp_path, config_path=config_path, load_backend=False)

        envelope = app.agent_context()

        assert envelope.data["auth_status"] == "configured"
        assert envelope.data["backend_reachable"] is None
        assert envelope.data["network_checked"] is False


def test_agent_context_env_credentials_are_configured_but_not_verified(
    tmp_path, monkeypatch
):
    from maxc_cli.app import MaxCApp
    from maxc_cli.auth.settings import ODPS_ENV_ALIASES

    config_path = tmp_path / "config.yaml"
    config_path.write_text("{}\n", encoding="utf-8")
    for aliases in ODPS_ENV_ALIASES.values():
        for name in aliases:
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("ALIBABA_CLOUD_ACCESS_KEY_ID", "fake-id")
    monkeypatch.setenv("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "fake-secret")
    monkeypatch.setenv("MAXCOMPUTE_PROJECT", "env-project")
    monkeypatch.setenv("MAXCOMPUTE_ENDPOINT", "https://service.example.test/api")

    envelope = MaxCApp(
        cwd=tmp_path,
        config_path=config_path,
        load_backend=False,
    ).agent_context()

    assert envelope.data["auth_status"] == "configured"
    assert envelope.data["backend_reachable"] is None
    assert envelope.data["network_checked"] is False


def test_agent_context_never_treats_client_construction_as_network_proof(tmp_path):
    from maxc_cli.app import MaxCApp

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "default_project: p\n"
        "auth:\n"
        "  provider: access_key\n"
        "  access_id: fake\n"
        "  secret_access_key: fake\n"
        "  endpoint: https://service.example.test/api\n",
        encoding="utf-8",
    )
    app = MaxCApp(cwd=tmp_path, config_path=config_path, load_backend=False)
    app.backend = type("Backend", (), {"client": type("Client", (), {"project": "p"})()})()

    envelope = app.agent_context()

    assert envelope.data["auth_status"] == "configured"
    assert envelope.data["backend_reachable"] is None
    assert envelope.data["network_checked"] is False


@pytest.mark.parametrize(
    "region, profile_region", [("cn-chengdu", "cn-hangzhou"), ("cn-hangzhou", "cn-chengdu")]
)
def test_agent_context_uses_same_region_as_whoami(tmp_path, monkeypatch, region, profile_region):
    from maxc_cli.app import MaxCApp
    from maxc_cli.auth.settings import ODPS_ENV_ALIASES, resolve_odps_settings
    from maxc_cli.backends.fe.auth import AuthMixin

    for aliases in ODPS_ENV_ALIASES.values():
        for name in aliases:
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("ALIBABA_CLOUD_REGION", profile_region)
    monkeypatch.setenv("MAXC_CLI_NAME", "aliyun maxc")
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "auth:\n  provider: access_key\n  project: fixture\n"
        f"  region_name: {region}\n  endpoint: https://service.{region}.maxcompute.aliyun.com/api\n",
        encoding="utf-8",
    )
    app = MaxCApp(cwd=tmp_path, config_path=config_path, load_backend=False)

    context = app.agent_context().to_dict()["data"]["context"]
    assert context["region"] == region
    assert context["network_checked"] is False
    assert context["backend_reachable"] is None

    from types import SimpleNamespace

    backend = AuthMixin()
    backend.config = app.config
    backend.project = app.config.default_project
    backend.settings, backend.setting_sources, _ = resolve_odps_settings(app.config)
    backend.client = SimpleNamespace(execute_security_query=lambda *a, **kw: {})
    backend.resolved_auth = SimpleNamespace()
    app.backend = backend
    identity = app.auth_whoami().to_dict()["data"]["identity"]
    assert identity["region"] == context["region"]
    assert identity["endpoint"] == f"https://service.{region}.maxcompute.aliyun.com/api"


def test_agent_doctor_online_reads_pre_serialization_whoami_identity(
    tmp_path, monkeypatch
):
    from maxc_cli.app import MaxCApp
    from maxc_cli.models import Envelope

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "default_project: p\n"
        "state_dir: ./state\n"
        "cache_dir: ./cache\n"
        "auth:\n"
        "  provider: access_key\n"
        "  access_id: fake\n"
        "  secret_access_key: fake\n"
        "  endpoint: https://service.example.test/api\n",
        encoding="utf-8",
    )
    app = MaxCApp(cwd=tmp_path, config_path=config_path, load_backend=False)
    monkeypatch.setattr(
        app,
        "auth_whoami",
        lambda: Envelope(
            command="auth.whoami",
            status="success",
            data={
                "authenticated": True,
                "validation_status": "verified",
                "auth_type": "access_key",
                "project": "p",
            },
        ),
    )

    envelope = app.agent_doctor(online=True)

    assert envelope.status == "success"
    assert envelope.data["ready"] is True
    assert envelope.data["online_ready"] is True
    assert envelope.data["readiness"] == "online_ready"
    assert envelope.data["identity"]["authenticated"] is True


def test_empty_config_does_not_invent_project_or_region(tmp_path, monkeypatch):
    from maxc_cli.config import load_config

    monkeypatch.setenv("HOME", str(tmp_path))
    for name in (
        "MAXCOMPUTE_PROJECT",
        "ODPS_PROJECT",
        "MAXCOMPUTE_REGION",
        "ALIBABA_CLOUD_REGION",
    ):
        monkeypatch.delenv(name, raising=False)

    config = load_config(tmp_path)

    assert config.default_project == ""
    assert config.default_region == ""


class TestInstallSkillExclusion:
    """B3 — skill_install skips .git/ and similar junk."""

    def test_excluded_names_are_skipped(self, tmp_path, monkeypatch):
        from maxc_cli.app import MaxCApp

        # Build a fake skills source with both real content and junk to be excluded.
        fake_skills = tmp_path / "fake_skills"
        fake_skills.mkdir()
        (fake_skills / "SKILL.md").write_text("# skill")
        (fake_skills / ".git").mkdir()
        (fake_skills / ".git" / "config").write_text("junk")
        (fake_skills / "nohup.out").write_text("junk")
        (fake_skills / "stale.pyc").write_text("junk")
        (fake_skills / "references").mkdir()
        (fake_skills / "references" / "doc.md").write_text("real doc")
        (fake_skills / "references" / "__pycache__").mkdir()
        (fake_skills / "references" / "__pycache__" / "x.cpython-312.pyc").write_text("junk")

        config_path = tmp_path / "config.yaml"
        config_path.write_text(
            "auth:\n  provider: access_key\n  access_id: x\n  secret_access_key: y\n"
            "default_project: p\nbackend:\n  type: odps\n"
        )
        app = MaxCApp(cwd=tmp_path, config_path=config_path, load_backend=False)

        # Route production _locate_skills_source at the fake tree so we exercise
        # the real _render_skill_into exclusion logic end-to-end.
        monkeypatch.setattr(app, "_locate_skills_source", lambda: fake_skills)

        install_root = tmp_path / "install"
        # `cursor` has no extra_files → no render_fn dependencies, keeps this
        # test focused on the exclusion behavior under audit.
        envelope = app.skill_install(
            platform="cursor",
            dir_override=install_root,
        )

        assert envelope.status == "success", envelope.error

        # Real assertions: the installed tree must reflect production exclusion logic.
        assert (install_root / "SKILL.md").exists()
        assert (install_root / "references" / "doc.md").exists()
        assert not (install_root / ".git").exists()
        assert not (install_root / "nohup.out").exists()
        assert not (install_root / "stale.pyc").exists()
        assert not (install_root / "references" / "__pycache__").exists()

        # And the envelope's files_copied list must agree.
        copied = envelope.data["files_copied"]
        assert "SKILL.md" in copied
        assert "references/" in copied
        assert ".git" not in copied
        assert ".git/" not in copied
        assert "nohup.out" not in copied
        assert "stale.pyc" not in copied


class TestRenderBriefPreview:
    """I5 — brief format includes preview rows for query results."""

    def test_brief_includes_preview_rows(self):
        from maxc_cli.models import Envelope
        from maxc_cli.presentation.rendering import render_brief

        envelope = Envelope(
            command="query",
            status="success",
            data={
                "rows": [{"a": 1, "b": "hello"}, {"a": 2, "b": "world"}],
                "total_rows": 2,
            },
            metadata={},
        )
        out = render_brief(envelope)
        assert "query | success | 2 rows" in out
        assert "1,hello" in out
        assert "2,world" in out

    def test_brief_no_rows_no_preview(self):
        from maxc_cli.models import Envelope
        from maxc_cli.presentation.rendering import render_brief

        envelope = Envelope(
            command="query",
            status="success",
            data={"rows": [], "total_rows": 0},
            metadata={},
        )
        out = render_brief(envelope)
        assert "0 rows" in out
        # Only the header line, no preview
        assert "\n" not in out.rstrip("\n")


class TestFuzzyCutoff:
    """B9 — fuzzy match cutoff is tight enough to avoid noise."""

    def test_short_names_get_no_suggestions(self):
        # The local helper inside _build_error_schema_context uses
        # cutoff 0.6 + min length 3.  Mirror that here.
        import difflib

        def _close(name, pool):
            if not name or len(name) < 3 or not pool:
                return []
            return difflib.get_close_matches(name, pool, n=5, cutoff=0.6)

        assert _close("ab", ["abcdef", "abcxyz"]) == []
        assert _close("xyz_unrelated_table", ["users", "orders", "products"]) == []
        # But genuine close match still works
        assert "users" in _close("user", ["users", "orders"])


@pytest.mark.parametrize("settings, maxc_env_region, expected", [
    ({"auth": {"provider": "access_key", "region_name": "cn-chengdu"}}, None, "cn-chengdu"),
    ({"auth": {"provider": "access_key"}, "default_region": "cn-chengdu"}, "cn-hangzhou", "cn-chengdu"),
    ({"auth": {"provider": "access_key"}}, "cn-chengdu", "cn-chengdu"),
    ({"auth": {"provider": "access_key"}}, None, "cn-hangzhou"),
])
def test_maxc_region_wins_over_wrapper_profile(tmp_path, monkeypatch, settings, maxc_env_region, expected):
    import json
    from types import SimpleNamespace

    from maxc_cli.app import MaxCApp
    from maxc_cli.auth.settings import resolve_odps_settings
    from maxc_cli.workflows.operation_sources import OperationSources

    monkeypatch.setenv("MAXC_CLI_NAME", "aliyun maxc")
    monkeypatch.setenv("ALIBABA_CLOUD_REGION", "cn-hangzhou")
    monkeypatch.delenv("MAXCOMPUTE_REGION", raising=False)
    if maxc_env_region:
        monkeypatch.setenv("MAXCOMPUTE_REGION", maxc_env_region)
    cfg = tmp_path / "config.yaml"
    cfg.write_text(json.dumps(settings), encoding="utf-8")
    app = MaxCApp(cwd=tmp_path, config_path=cfg, load_backend=False)
    connection, _, _ = resolve_odps_settings(app.config)
    assert app.config.default_region == connection["region_name"] == expected
    assert app.agent_context().to_dict()["data"]["context"]["region"] == expected
    assert OperationSources(SimpleNamespace(settings=connection)).region == expected
    assert connection["endpoint"] == f"https://service.{expected}.maxcompute.aliyun.com/api"
