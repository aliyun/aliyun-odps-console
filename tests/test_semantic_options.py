"""Exercise public semantic and offline HGraph flags without a cloud backend."""

import argparse
import json
import shlex
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.cli import build_parser, run
from tests.test_semantic_management import Catalog, _semantic_app

pytestmark = pytest.mark.unit


def invoke(tmp_path, *argv):
    stdout, stderr = StringIO(), StringIO()
    code = run([*argv, "--json"], cwd=tmp_path, stdout=stdout, stderr=stderr)
    assert not stderr.getvalue(), stderr.getvalue()
    return code, json.loads(stdout.getvalue())


def test_annotation_round_trip_and_malformed_replacement(tmp_path):
    target = "demo.sales.orders"
    args = ["semantic", "annotation", "set", target, "--allow-write"]
    code, result = invoke(tmp_path, *args, "--column", "id=Order ID", "--column", "uid=User ID",
                          "--relation", "uid=users.id", "--stat", "rows=32", "--stat", "source=a=b")
    assert code == 0, result
    for invalid in (["--column", "id="], ["--relation", "uid=users"], ["--stat", "rows=1", "--stat", "rows=2"]):
        code, error = invoke(tmp_path, *args, *invalid)
        assert code != 0 and error["error"]["code"] == "VALIDATION_ERROR"
    code, result = invoke(tmp_path, "semantic", "annotation", "get", target)
    assert code == 0, result
    metadata = result["data"]["semantic"]
    assert metadata["column_semantics"] == [
        {"name": "id", "description": "Order ID"}, {"name": "uid", "description": "User ID"},
    ]
    assert metadata["relations"] == [{"column": "uid", "target": "users.id"}]
    assert metadata["stats"] == {"rows": 32, "source": "a=b"}


@pytest.fixture
def catalog(monkeypatch):
    backend = Catalog()
    app = _semantic_app(backend)
    app.config = SimpleNamespace(default_project="p", auth=SimpleNamespace(access_id="fixture", secret_access_key="fixture"))
    monkeypatch.setattr("maxc_cli.cli.MaxCApp", lambda **kw: app)
    return backend


def test_create_requires_tables_and_confirmations_before_catalog_write(tmp_path, catalog):
    backend = catalog
    args = ["semantic", "package", "create", "sales", "--namespace", "123456"]
    flags = ["--table", "p.s.t", "--table", "p.products", "--tag", "sales", "--tag", "ops",
             "--description", "Order facts"]
    yes = ["--yes", "--allow-write"]
    for invalid in ([], ["--table", "unqualified"], ["--table", "p.t", "--table", "p.t"],
                    [*flags, "--file", "legacy.json"]):
        assert invoke(tmp_path, *args, *invalid, *yes)[0] != 0
    for missing in ([], ["--yes"], ["--allow-write"]):
        assert invoke(tmp_path, *args, *flags, *missing)[0] != 0
    assert not backend.calls
    expected = {"specName": "sales", "tags": ["sales", "ops"], "description": "Order facts",
                "dataScope": {"dataReferences": [
                    {"project": "p", "schema": "s", "table": "t"}, {"project": "p", "table": "products"},
                ]}}
    backend.spec.update(expected)
    code, result = invoke(tmp_path, *args, *flags, *yes)
    assert code == 0, result
    assert backend.calls[0] == ("POST", None, "", None, expected)


def test_scalar_diff_apply_binds_the_observed_snapshot(tmp_path, catalog):
    def package(operation, *extra):
        return invoke(tmp_path, "semantic", "package", operation, "sales", "--namespace", "123456", *extra)

    flags = ["--description", "Revenue", "--tag", "finance", "--table", "demo.sales.orders"]
    assert package("diff")[0] != 0
    assert package("diff", *flags, "--file", "draft.json")[0] != 0
    code, result = package("diff", *flags)
    assert code == 0, result
    plan = result["data"]
    assert plan["body"]["draft"]["userDraft"]["content"] == plan["body"]["dataScope"]
    approve = ["--plan-digest", plan["planDigest"], "--yes", "--allow-write"]
    assert package("apply", "--description", "Changed", *approve)[1]["error"]["code"] == "SEMANTIC_PLAN_CHANGED"
    catalog.spec["description"] = "concurrent change"
    assert package("apply", *flags, *approve)[1]["error"]["code"] == "SEMANTIC_PLAN_CHANGED"
    assert all(call[0] == "GET" for call in catalog.calls)
    catalog.spec["description"] = "sales"
    code, result = package("apply", *flags, *approve)
    assert code == 0 and result["data"]["applied"]
    assert catalog.spec["description"] == "Revenue" and catalog.spec["tags"] == ["finance"]
    assert catalog.calls[-1][0] == "GET"
    code, result = package("diff", "--clear-tags", "--table", "demo.sales.visits")
    assert code == 0 and result["data"]["updateMask"] == ["dataScope.dataReferences", "tags"]


def test_vector_plan_from_ddl_and_scalar_inputs(tmp_path, monkeypatch):
    monkeypatch.setattr("maxc_cli.app.OdpsBackend", Mock(side_effect=AssertionError("Must stay offline")))
    ddl = tmp_path / "base.sql"
    ddl.write_text("CREATE TABLE p.embeddings (id BIGINT, embedding ARRAY<FLOAT>) "
                   "STORED AS ALIORC TBLPROPERTIES ('transactional'='true','table.format.version'='2')")
    args = ["optimize", "vector-index", "plan", "--base-table", "p.embeddings",
            "--base-id-col", "id", "--base-vector-col", "embedding", "--query-table", "p.queries",
            "--query-id-col", "id", "--query-vector-col", "embedding", "--distance-type", "cosine",
            "--top-k", "10", "--base-rows", "1000000", "--dim", "128", "--query-rows", "0",
            "--shadow-table", "p.shadow", "--index-name", "demo_hgraph"]
    for source in (["--ddl-file", str(ddl)], ["--base-table-ddl", ddl.read_text()]):
        code, result = invoke(tmp_path, *args, *source)
        assert code == 0, result
        assert "demo_hgraph" in json.dumps(result["data"]["sql_draft"])
    assert "--ddl-file" in invoke(tmp_path, *args)[1]["error"]["message"]
    assert "--stdin" in invoke(tmp_path, *args, "--stdin")[1]["error"]["message"]


@pytest.mark.parametrize("entry", ["maxc", "aliyun maxc"])
def test_semantic_help_examples_parse_with_write_guards(entry, monkeypatch):
    monkeypatch.setenv("MAXC_CLI_NAME", entry)
    root = build_parser()

    def visit(parser):
        if parser.get_default("handler"):
            yield parser
        for action in parser._actions:
            if isinstance(action, argparse._SubParsersAction):
                for child in action.choices.values():
                    yield from visit(child)

    for leaf in visit(root):
        path = leaf.get_default("public_command") or ""
        if not (path.startswith("semantic.") or path == "optimize.vector-index.plan"):
            continue
        help_text = leaf.format_help()
        assert "aliyun aliyun" not in help_text
        examples = [line.strip() for line in help_text.partition("\nExample\n")[2].splitlines()
                    if line.strip().startswith(leaf.prog + " ")]
        assert any("--file " not in line for line in examples), path
        for example in examples:
            args = root.parse_args(shlex.split(example)[len(entry.split()):])
            assert args.public_command == path
            if path in {"semantic.annotation.clear", "semantic.annotation.set"}:
                assert args.allow_write
            elif path in {"semantic.package.create", "semantic.package.delete", "semantic.package.publish",
                          "semantic.package.apply", "semantic.suggestions.apply"}:
                assert args.yes and args.allow_write
            elif path == "semantic.suggestions.generate":
                assert args.yes == args.allow_write


def test_invalid_file_cannot_produce_an_approval_digest(tmp_path, catalog):
    path = tmp_path / "draft.json"
    args = ["semantic", "package"]
    base = ["sales", "--namespace", "123456"]
    code, result = invoke(tmp_path, *args, "export", *base, "--output", str(path))
    assert code == 0, result
    doc = json.loads(path.read_text())
    doc["content"]["metricDefinitions"] = [{"name": "revenue", "expr": "amount"}]
    path.write_text(json.dumps(doc))
    code, result = invoke(tmp_path, *args, "diff", *base, "--file", str(path))
    assert code != 0
    assert result["error"]["code"] == "VALIDATION_ERROR"
    assert "content.metricDefinitions[0].semanticType" in result["error"]["message"]
    assert "planDigest" not in json.dumps(result)
    assert all(call[0] == "GET" for call in catalog.calls)
