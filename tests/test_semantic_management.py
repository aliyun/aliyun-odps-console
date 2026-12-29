"""Package edits must preserve content, reject stale plans and verify writes."""
import copy
import errno
import hashlib
import json
import os
from io import StringIO
from types import SimpleNamespace

import pytest

from maxc_cli.app import MaxCApp
from maxc_cli.cli import _command_manifest, build_parser, run
from maxc_cli.contracts.semantic import SemanticError, read_json, write_json
from maxc_cli.exceptions import ValidationError
from maxc_cli.workflows.semantic_management import SemanticManager

pytestmark = pytest.mark.unit


class Catalog:
    def __init__(self):
        self.spec = {"specName": "sales", "specId": "spec_1", "description": "sales", "tags": [], "dataScope": {"dataReferences": [{"project": "p", "schema": "s", "table": "t", "tableId": "server-id"}]}, "draft": {}}
        self.history = {}
        self.calls = []
        self.number = 0
        self.fail_readback = False
        self.clear_by_omission = False

    def semantic_endpoint(self):
        return "https://catalog.example.test/api"

    def semantic_request(self, namespace, method, name=None, *, suffix="", params=None, body=None):
        self.calls.append((method, name, suffix, copy.deepcopy(params), copy.deepcopy(body)))
        if method == "GET":
            if self.fail_readback:
                raise SemanticError("SEMANTIC_CONNECTION_ERROR", "unavailable")
            if suffix.startswith("/publishedRevisions/"):
                return copy.deepcopy(self.history[suffix.rsplit("/", 1)[1]])
            if suffix == "/publishedRevisions":
                return {"publishedRevisions": [{"revisionId": key} for key in self.history]}
            if name is None:
                return {"semanticSpecs": [self.spec], "nextPageToken": "page_2"}
            return copy.deepcopy(self.spec)
        if method == "PATCH":
            replacement = body.get("draft", {}).get("userDraft", {}).get("content")
            if replacement is not None:
                old = self.spec["draft"].get("userDraft", {})
                if params.get("expectedDraftRevisionId") != old.get("revisionId"):
                    raise SemanticError("SEMANTIC_REVISION_CONFLICT", "stale")
                self.number += 1
                content = {**old.get("content", {}), **copy.deepcopy(replacement)}
                if self.clear_by_omission:
                    content = {k: v for k, v in content.items() if v != []}
                self.spec["draft"]["userDraft"] = {"revisionId": f"r{self.number}", "content": content}
            for key in ("description", "tags", "dataScope"):
                if key in body:
                    self.spec[key] = copy.deepcopy(body[key])
            return copy.deepcopy(self.spec)
        if suffix == ":publish":
            assert body["source"] == "USER_DRAFT"
            draft = self.spec["draft"]["userDraft"]
            assert body["expectedRevisionId"] == draft["revisionId"]
            revision = f"published_{len(self.history) + 1}"
            self.spec["published"] = {"revisionId": revision, "sourceRevisionId": draft["revisionId"], "source": "USER_DRAFT", "content": copy.deepcopy(draft["content"])}
            self.history[revision] = copy.deepcopy(self.spec)
            return copy.deepcopy(self.spec)
        if suffix == ":applySystemSuggestions":
            assert "sections" not in body
            current = self.spec["draft"].get("userDraft", {})
            assert body.get("expectedDraftRevisionId") == current.get("revisionId")
            suggestions = self.spec["draft"]["systemSuggestions"]
            assert body["expectedSuggestionsRevisionId"] == suggestions["revisionId"]
            mask = body["updateMask"]
            applied = {key.rsplit(".", 1)[-1]: suggestions["content"][key.rsplit(".", 1)[-1]] for key in mask}
            self.spec["draft"]["userDraft"] = {"revisionId": "applied_1", "content": {**current.get("content", {}), **applied}}
            return copy.deepcopy({**self.spec, "appliedUpdateMask": mask})
        if method == "DELETE":
            if params["expectedSemanticSpecId"] != self.spec["specId"]:
                raise SemanticError("SEMANTIC_REVISION_CONFLICT", "recreated")
            return {"deleted": True}
        if method == "POST":
            assert "specName" in body
            return copy.deepcopy(self.spec)
        raise AssertionError((method, suffix))


@pytest.fixture
def package(tmp_path):
    backend = Catalog()
    manager = SemanticManager(backend, "123456")
    path = tmp_path / "sales.json"
    manager.execute("export", name="sales", output=str(path))
    return backend, manager, path


def save(path, document):
    path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf-8")


def apply(manager, path):
    plan = manager.execute("diff", name="sales", file=str(path))
    result = manager.execute("apply", name="sales", file=str(path), plan_digest=plan["planDigest"], yes=True)
    return plan, result


def test_roundtrip_first_draft_publish_and_immutable_export(package, tmp_path):
    backend, manager, path = package
    doc = read_json(str(path))
    assert doc["revisionId"] is None
    assert "tableId" not in doc["content"]["dataReferences"][0]
    doc["content"].update({"semanticModel": {"logicalTables": [{"name": "orders", "baseTable": "p.s.t", "timeDimensions": [{"name": "time", "expr": "time", "dataType": "TIMESTAMP_NTZ", "futureField": {"keep": True}}]}], "namedFilters": [], "approvedRelationships": []}, "glossary": [{"term": "销售额", "definition": "完整内容"}]})
    save(path, doc)
    plan, result = apply(manager, path)
    assert result["revisionId"] == "r1"
    patch = [call for call in backend.calls if call[0] == "PATCH"][-1]
    assert "expectedDraftRevisionId" not in patch[3]
    assert "draft.userDraft.content.dataReferences" in plan["updateMask"]
    published = manager.execute("publish", name="sales", expected_spec_id="spec_1", expected_revision="r1", yes=True)
    assert published["publishedRevisionId"] == "published_1"
    observed = manager.execute("get", name="sales", source="PUBLISHED", revision="published_1")
    assert observed["provenance"] == {"sourceRevisionId": "r1"}
    target = tmp_path / "published.json"
    manager.execute("export", name="sales", source="PUBLISHED", revision="published_1", output=str(target))
    assert read_json(str(target))["content"] == doc["content"]
    assert "provenance" not in read_json(str(target))
    assert manager.execute("delete", name="sales", expected_spec_id="spec_1", yes=True)["deleted"]


def test_overview_and_section_metadata_preserve_exact_versions_without_draft_content(package):
    backend, manager, _ = package
    content = {"dataReferences": [{"project": "p", "table": "t"}],
               "glossary": [{"term": "sales", "definition": "private term"}]}
    backend.spec["draft"]["userDraft"] = {"revisionId": "draft_1", "content": content}
    backend.spec["draft"]["systemSuggestions"] = {"revisionId": "system_1", "content": content}
    backend.spec["published"] = {"revisionId": "published_1", "content": content}
    overview = manager.execute("get", name="sales", overview=True, expected_spec_id="spec_1")["semantic_spec"]
    assert overview["user_draft_revision_id"] == "draft_1"
    assert overview["system_suggestions_revision_id"] == "system_1"
    assert overview["published_revision_id"] == "published_1"
    assert "content" not in overview
    sections = manager.execute("get", name="sales", overview=True, metadata_only=True, sections="glossary")["sources"]
    assert [row["revision_id"] for row in sections] == ["draft_1", "system_1", "published_1"]
    assert all("content" not in row and row["sectionHashes"]["glossary"].startswith("sha256:") for row in sections)
    with pytest.raises(ValidationError, match="across sources"):
        manager.execute("get", name="sales", overview=True, source="USER_DRAFT")
    result = manager.execute("get", name="sales", source="USER_DRAFT", sections="glossary", metadata_only=True)
    assert result["revisionId"] == "draft_1"
    assert "content" not in result


@pytest.mark.parametrize("entry", ["maxc", "aliyun maxc"])
def test_bounded_context_supplies_a_version_bound_cli_continuation(package, monkeypatch, entry):
    monkeypatch.setenv("MAXC_CLI_NAME", entry)
    backend, manager, _ = package
    glossary = [{"term": "sales", "definition": "x" * 4000}]
    backend.spec["published"] = {
        "revisionId": "published_1",
        "content": {"dataReferences": [{"project": "p", "schema": "s", "table": "t"}], "glossary": glossary},
    }
    backend.history["published_1"] = copy.deepcopy(backend.spec)

    bounded = manager.execute("search-context", name="sales", max_tokens=500)["publishedContexts"][0]
    assert bounded["complete"] is False
    continuation = bounded["readNext"]
    assert continuation["argv"][:len(entry.split())] == entry.split()
    parsed = build_parser().parse_args(continuation["argv"][len(entry.split()):])
    assert (parsed.namespace, parsed.name, parsed.expected_spec_id, parsed.revision) == (
        "123456", "sales", "spec_1", "published_1",
    )
    assert parsed.sections == "glossary"
    assert parsed.section_hashes == ["glossary=" + bounded["sectionHashes"]["glossary"]]
    resumed = manager.execute("search-context", name=parsed.name, revision=parsed.revision,
                              expected_spec_id=parsed.expected_spec_id, sections=parsed.sections,
                              section_hashes=parsed.section_hashes, max_packages=parsed.max_packages,
                              max_tokens=parsed.max_tokens)
    assert resumed["incomplete"] is False
    assert resumed["publishedContexts"][0]["content"]["glossary"] == glossary

    backend.history["published_1"]["published"]["content"]["glossary"][0]["definition"] = "changed"
    with pytest.raises(SemanticError) as error:
        manager.execute("search-context", name=parsed.name, revision=parsed.revision,
                        expected_spec_id=parsed.expected_spec_id, sections=parsed.sections,
                        section_hashes=parsed.section_hashes, max_tokens=parsed.max_tokens)
    assert error.value.error_code == "SEMANTIC_REVISION_CONFLICT"


def test_oversized_context_section_stops_instead_of_returning_a_looping_continuation(package):
    backend, manager, _ = package
    backend.spec["published"] = {
        "revisionId": "published_1", "content": {
            "dataReferences": [{"project": "p", "schema": "s", "table": "t"}],
            "glossary": [{"term": "large", "definition": "x" * 50000}],
        },
    }
    backend.history["published_1"] = copy.deepcopy(backend.spec)
    result = manager.execute("search-context", name="sales", sections="glossary", max_tokens=10000)
    context = result["publishedContexts"][0]
    assert result["incomplete"] is True
    assert "readNext" not in context
    assert context["continuationUnavailable"] == {
        "code": "SEMANTIC_SECTION_EXCEEDS_MAX_BUDGET", "section": "glossary", "maxTokens": 10000,
    }


def test_apply_suggestions_names_full_update_mask_and_omits_first_draft_cas(package):
    backend, manager, _ = package
    backend.spec["draft"]["systemSuggestions"] = {
        "revisionId": "generated_1",
        "sourceJobId": "job_42",
        "sourceDataScanName": "namespaces/123456/dataScans/sales_scan",
        "content": {"dataReferences": [{"project": "p", "schema": "s", "table": "t"}],
                    "glossary": [{"term": "sales", "definition": "source"}]},
    }
    evidence = manager.execute("get", name="sales", source="SYSTEM_SUGGESTIONS", metadata_only=True)
    assert evidence["revisionId"] == "generated_1"
    assert evidence["provenance"] == {"sourceJobId": "job_42", "sourceDataScanName": "namespaces/123456/dataScans/sales_scan"}
    assert "content" not in evidence
    observed = manager.execute(
        "suggestions.apply", name="sales", expected_suggestions_revision="generated_1",
        sections="dataReferences,glossary", yes=True,
    )
    assert observed["revisionId"] == "applied_1"
    wire = next(call[4] for call in backend.calls if call[2] == ":applySystemSuggestions")
    assert wire == {
        "expectedSuggestionsRevisionId": "generated_1",
        "updateMask": ["draft.userDraft.content.dataReferences", "draft.userDraft.content.glossary"],
    }


def test_apply_suggestions_rejects_a_replaced_package_before_write(package):
    backend, manager, _ = package
    backend.spec["specId"] = "new_spec"
    backend.spec["draft"]["systemSuggestions"] = {
        "revisionId": "generated_1", "content": {"dataReferences": backend.spec["dataScope"]["dataReferences"]},
    }
    with pytest.raises(SemanticError) as exc:
        manager.execute("suggestions.apply", name="sales", expected_spec_id="spec_1",
                        expected_suggestions_revision="generated_1", sections="dataReferences", yes=True)
    assert exc.value.error_code == "SEMANTIC_REVISION_CONFLICT"
    assert all(call[0] == "GET" for call in backend.calls)


@pytest.mark.parametrize("changed_during", ["before_resume", "scan_lookup", "scan_write"])
def test_generate_suggestions_checks_the_approved_package_id(package, changed_during):
    backend, manager, _ = package
    calls = []
    if changed_during == "before_resume":
        backend.spec["specId"] = "new_spec"

    def scan(namespace, method, name=None, *, suffix="", params=None, body=None):
        calls.append(method)
        if changed_during == "scan_lookup" and method == "GET" or changed_during == "scan_write" and method == "POST":
            backend.spec["specId"] = "new_spec"
        return {
            "scanName": "sales_scan", "namespaceId": namespace, "type": "SEMANTIC_DISCOVERY",
            "source": {"semanticSpecRef": "namespaces/123456/semanticSpecs/sales"},
            "execution": {"project": "test_project"}, "properties": {"autoCommit": True},
            "jobId": "job_1",
        }

    backend.semantic_data_scan_request = scan
    selection = "use-existing" if changed_during == "scan_lookup" else "create-new"
    with pytest.raises(SemanticError) as exc:
        manager.execute("suggestions.generate", name="sales", expected_spec_id="spec_1", selection=selection,
                        data_scan_name="sales_scan", execution_project="test_project", yes=True)
    if changed_during == "scan_write":
        assert calls == ["POST"]
        assert exc.value.error_code == "SEMANTIC_WRITE_UNCERTAIN"
        assert exc.value.context == {"specId": "spec_1", "dataScanName": "sales_scan", "jobId": "job_1"}
    else:
        assert calls == (["GET"] if changed_during == "scan_lookup" else [])
        assert exc.value.error_code == "SEMANTIC_REVISION_CONFLICT"

def test_existing_draft_preserves_unedited_sections_and_nested_unknowns(package):
    backend, manager, path = package
    doc = read_json(str(path))
    doc["content"]["semanticModel"] = {"logicalTables": [], "namedFilters": [], "approvedRelationships": [], "futureExtension": {"a": 1}}
    doc["content"]["glossary"] = [{"term": "old", "definition": "meaning"}]
    save(path, doc)
    apply(manager, path)
    manager.execute("export", name="sales", output=str(path), overwrite=True)
    doc = read_json(str(path))
    doc["content"]["glossary"].append({"term": "new", "definition": "第二条"})
    save(path, doc)
    plan, result = apply(manager, path)
    assert plan["updateMask"] == ["draft.userDraft.content.glossary"]
    assert result["revisionId"] == "r2"
    assert backend.spec["draft"]["userDraft"]["content"]["semanticModel"]["futureExtension"] == {"a": 1}
    assert [c for c in backend.calls if c[0] == "PATCH"][-1][3]["expectedDraftRevisionId"] == "r1"


@pytest.mark.parametrize("omit", [False, True])
def test_empty_array_clears_but_omission_preserves(package, omit):
    backend, manager, path = package
    doc = read_json(str(path))
    doc["content"]["glossary"] = [{"term": "x", "definition": "y"}]
    save(path, doc)
    apply(manager, path)
    manager.execute("export", name="sales", output=str(path), overwrite=True)
    doc = read_json(str(path))
    del doc["content"]["glossary"]
    save(path, doc)
    assert manager.execute("diff", name="sales", file=str(path))["updateMask"] == []
    doc["content"]["glossary"] = []
    save(path, doc)
    backend.clear_by_omission = omit
    apply(manager, path)
    assert not backend.spec["draft"]["userDraft"]["content"].get("glossary")


@pytest.mark.parametrize("change", ["file", "revision", "identity", "endpoint", "metadata"])
def test_stale_plan_cannot_write(package, change):
    backend, manager, path = package
    plan = manager.execute("diff", name="sales", file=str(path))
    if change == "file":
        doc = read_json(str(path))
        doc["content"]["glossary"] = []
        save(path, doc)
    elif change == "revision":
        backend.spec["draft"]["userDraft"] = {"revisionId": "other", "content": {"dataReferences": [{"project": "p", "table": "t"}]}}
    elif change == "identity":
        backend.spec["specId"] = "new_spec"
    elif change == "endpoint":
        backend.semantic_endpoint = lambda: "https://other-region.test/api"
    else:
        backend.spec["description"] = "concurrent change"
    with pytest.raises(SemanticError):
        manager.execute("apply", name="sales", file=str(path), plan_digest=plan["planDigest"], yes=True)
    assert not [c for c in backend.calls if c[0] != "GET"]


def test_metadata_only_plan_warns_about_no_cas(package):
    backend, manager, path = package
    apply(manager, path)
    manager.execute("export", name="sales", output=str(path), overwrite=True)
    doc = read_json(str(path))
    doc["object"]["tags"] = ["reviewed"]
    save(path, doc)
    plan, result = apply(manager, path)
    assert plan["updateMask"] == ["tags"]
    assert "expectedDraftRevisionId" not in [c for c in backend.calls if c[0] == "PATCH"][-1][3]
    assert result["revisionId"] == "r1"
    assert any("no server-side CAS" in w for w in manager.warnings)


@pytest.mark.parametrize("operation", ["create", "apply", "publish", "delete"])
def test_confirmation_required_before_mutation(package, operation):
    backend, manager, path = package
    with pytest.raises(ValidationError):
        manager.execute(operation, name="sales", file=str(path))
    assert not [c for c in backend.calls if c[0] != "GET"]


def test_publish_rejects_changed_source_and_suggestions(package):
    backend, manager, path = package
    apply(manager, path)
    with pytest.raises(SemanticError) as exc:
        manager.execute("publish", name="sales", expected_revision="stale", expected_spec_id="spec_1", yes=True)
    assert exc.value.error_code == "SEMANTIC_REVISION_CONFLICT"
    assert not [c for c in backend.calls if c[2] == ":publish"]
    doc = read_json(str(path))
    doc["source"] = "SYSTEM_SUGGESTIONS"
    save(path, doc)
    with pytest.raises(ValidationError):
        manager.execute("diff", name="sales", file=str(path))


def test_readback_failure_is_uncertain_without_repeating(package):
    backend, manager, path = package
    real = backend.semantic_request
    def fail_after_write(*args, **kwargs):
        result = real(*args, **kwargs)
        if args[1] == "PATCH":
            backend.fail_readback = True
        return result
    backend.semantic_request = fail_after_write
    with pytest.raises(SemanticError) as exc:
        apply(manager, path)
    assert exc.value.error_code == "SEMANTIC_WRITE_UNCERTAIN"
    assert exc.value.context["revisionId"] == "r1"
    assert len([c for c in backend.calls if c[0] == "PATCH"]) == 1


def test_incomplete_content_cannot_be_exported(package):
    backend, manager, _ = package
    backend.spec["draft"]["userDraft"] = {"revisionId": "r1", "sections": {"dataReferences": {"present": True}}}
    with pytest.raises(SemanticError, match="Full versioned content"):
        manager.execute("get", name="sales")


@pytest.mark.parametrize("raw", ['{"x":1,"x":2}', '{"x": NaN}', '[1]', 'null', '{'])
def test_input_json_fail_closed(tmp_path, raw):
    path = tmp_path / "bad.json"
    path.write_text(raw)
    with pytest.raises(ValidationError):
        read_json(str(path))


def test_export_without_hard_links(tmp_path, monkeypatch):
    target = tmp_path / "package.json"

    def unsupported(*args):
        raise OSError(errno.EOPNOTSUPP, "hard links unsupported")

    monkeypatch.setattr(os, "link", unsupported)
    result = write_json(str(target), {"name": "销售"})
    raw = target.read_bytes()
    assert json.loads(raw) == {"name": "销售"}
    assert result["bytes"] == len(raw)
    assert result["sha256"] == hashlib.sha256(raw).hexdigest()
    if os.name == "posix":
        assert target.stat().st_mode & 0o777 == 0o600
    else:
        assert os.access(target, os.R_OK | os.W_OK)
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.parametrize("failure", ["race", "interrupted", "permission"])
def test_export_publish_failure_preserves_other_files(tmp_path, monkeypatch, failure):
    target = tmp_path / "package.json"

    def fail_link(staged, output):
        if failure == "race":
            output.write_text("keep")
        code = errno.EPERM if failure == "permission" else errno.ENOTSUP
        raise OSError(code, "link failed")

    def interrupt(source, output):
        output.write(b"partial")
        raise OSError(errno.EIO, "write failed")

    monkeypatch.setattr(os, "link", fail_link)
    monkeypatch.setattr("shutil.copyfileobj", interrupt)
    with pytest.raises(ValidationError) as caught:
        write_json(str(target), {"name": "sales"})
    assert caught.value.__cause__.errno == {
        "race": errno.EEXIST, "interrupted": errno.EIO, "permission": errno.EPERM,
    }[failure]
    if failure == "race":
        assert target.read_text() == "keep"
    assert list(tmp_path.iterdir()) == ([target] if failure == "race" else [])


def test_export_rejects_links_and_unapproved_overwrite(tmp_path):
    target = tmp_path / "target"
    target.write_text("keep")
    with pytest.raises(ValidationError):
        write_json(str(target), {"new": 1})
    assert target.read_text() == "keep"
    linked = tmp_path / "link"
    linked.symlink_to(target)
    with pytest.raises(ValidationError):
        write_json(str(linked), {"new": 1}, overwrite=True)
    with pytest.raises(ValidationError):
        read_json(str(linked))
    result = write_json(str(target), {"new": 1}, overwrite=True)
    assert result["bytes"] > 0 and read_json(str(target)) == {"new": 1}
    if os.name != "nt":
        assert target.stat().st_mode & 0o077 == 0


@pytest.mark.parametrize("page", [
    {"semanticSpecs": [], "nextPageToken": None},
    {"semanticSpecs": [], "nextPageToken": ""},
    {"semanticSpecs": []},
])
def test_semantic_list_reports_an_empty_terminal_page(monkeypatch, page):
    manager = SemanticManager(Catalog(), "123456")
    monkeypatch.setattr(manager, "request", lambda *args, **kwargs: page)
    assert manager.execute("list") == {**page, "pageItemCount": 0, "hasMore": False}


def _semantic_app(backend):
    app = object.__new__(MaxCApp)
    app.backend = backend
    app.log = lambda *args, **kwargs: None
    return app


def _publish_sales_context(backend):
    backend.spec["published"] = {
        "revisionId": "published_1",
        "content": {
            "dataReferences": [{"project": "p", "schema": "s", "table": "t"}],
            "glossary": [{"term": "sales", "definition": "revenue"}],
        },
    }


@pytest.mark.parametrize(
    "case, options, warning, action_ids",
    [
        ("no-packages", {}, "No semantic packages", ["semantic.package.list"]),
        ("query-miss", {"query": "absent"}, "matched the query", ["semantic.package.list"]),
        (
            "scope-miss",
            {"query": "sales", "project": "other"},
            "matched the requested table scope",
            ["semantic.package.list", "semantic.context.search"],
        ),
    ],
)
def test_empty_context_search_returns_warning_and_structured_recovery(
    monkeypatch, case, options, warning, action_ids,
):
    backend = Catalog()
    if case == "no-packages":
        original = backend.semantic_request

        def empty_listing(namespace, method, name=None, **kwargs):
            if name is None:
                return {"semanticSpecs": []}
            return original(namespace, method, name, **kwargs)

        monkeypatch.setattr(backend, "semantic_request", empty_listing)
        options = {"query": "sales", **options}
    else:
        _publish_sales_context(backend)

    envelope = _semantic_app(backend).semantic_manage(
        "search-context", namespace="123456", **options,
    )
    payload = envelope.to_dict()

    assert envelope.status == "success"
    assert envelope.data["publishedContexts"] == []
    assert set(envelope.data) == {
        "publishedContexts", "incomplete", "retrievalMethod", "budgetBytes", "usedBytes",
    }
    assert any(warning in item for item in payload["agent_hints"]["warnings"])
    assert payload["agent_hints"]["action_ids"] == action_ids
    actions = payload["agent_hints"]["actions"]
    assert actions[0]["command"] == "maxc semantic package list --namespace 123456 --json"
    if case == "scope-miss":
        retry = actions[1]["command"]
        assert retry.startswith("maxc semantic context search ")
        assert "--query sales" in retry
        assert "--namespace 123456" in retry
        assert "--project" not in retry
        assert "--schema" not in retry
        assert "--table" not in retry


def test_nonempty_context_search_keeps_data_and_adds_no_empty_recovery():
    backend = Catalog()
    _publish_sales_context(backend)

    envelope = _semantic_app(backend).semantic_manage(
        "search-context", namespace="123456", query="sales",
    )
    payload = envelope.to_dict()

    assert envelope.status == "success"
    assert len(envelope.data["publishedContexts"]) == 1
    assert envelope.data["publishedContexts"][0]["content"]["glossary"][0]["term"] == "sales"
    assert payload["agent_hints"] is None


def test_cli_envelope_manifest_and_pagination(tmp_path, monkeypatch):
    import maxc_cli.cli as cli
    backend = Catalog()
    def factory(**kwargs):
        app = object.__new__(MaxCApp)
        app.backend = backend
        app.config = SimpleNamespace(default_project="p", auth=SimpleNamespace(access_id="fixture", secret_access_key="fixture"))
        app.log = lambda *a, **k: None
        return app
    monkeypatch.setattr(cli, "MaxCApp", factory)
    out = StringIO()
    assert run(["semantic", "package", "list", "--namespace", "123456", "--page-token", "page_2", "--json"], cwd=tmp_path, stdout=out, stderr=StringIO()) == 0
    result = json.loads(out.getvalue())
    assert result["command"] == "semantic package list" and result["status"] == "success"
    assert backend.calls[-1][3]["pageToken"] == "page_2"
    assert result["data"]["pageItemCount"] == 1
    assert result["data"]["hasMore"] is True
    assert result["data"]["nextPageToken"] == "page_2"
    commands = {c["command"]: c for c in _command_manifest(build_parser())["commands"]}
    for name in ("create", "apply", "publish", "delete"):
        assert commands["semantic.package." + name]["effect"] == "remote_write"
    for name in ("generate", "apply"):
        flags = {flag for argument in commands["semantic.suggestions." + name]["arguments"] for flag in argument.get("flags", [])}
        assert "--expected-spec-id" in flags
    assert commands["semantic.package.export"]["effect"] == "local_write"
    assert commands["semantic.package.export"]["output"]["rules"][0]["file_shape_contract"] == "semantic_document_file"
    output = tmp_path / "from-cli.json"
    out = StringIO()
    assert run(["semantic", "package", "export", "sales", "--namespace", "123456", "--output", str(output), "--json"], cwd=tmp_path, stdout=out, stderr=StringIO()) == 0
    assert json.loads(out.getvalue())["data"]["path"] == str(output)
    assert json.loads(output.read_text())["format"] == "maxc.semantic/v1"
    assert commands["semantic.package.get"]["output"]["shape_contract"] == "structured"
    assert commands["semantic.annotation.get"]["network"] == "none"


def test_missing_namespace_is_one_json_failure(tmp_path, monkeypatch):
    from maxc_cli import cli
    def unresolved():
        raise ValidationError("Cannot verify main-account namespace")
    backend = Catalog()
    backend.semantic_namespace = unresolved
    def factory(**kwargs):
        app = object.__new__(MaxCApp)
        app.backend = backend
        app.config = SimpleNamespace(default_project="p", auth=SimpleNamespace(access_id="fixture", secret_access_key="fixture"))
        app.log = lambda *a, **k: None
        return app
    monkeypatch.setattr(cli, "MaxCApp", factory)
    out = StringIO()
    assert run(["semantic", "package", "list", "--json"], cwd=tmp_path, stdout=out, stderr=StringIO()) != 0
    assert json.loads(out.getvalue())["status"] == "failure"


def test_create_readback_and_uncertain_create(package, tmp_path):
    backend, manager, _ = package
    path = tmp_path / "create.json"
    save(path, {"dataScope": {"dataReferences": [{"project": "p", "schema": "s", "table": "t"}]}})
    assert manager.execute("create", name="sales", file=str(path), yes=True)["specId"] == "spec_1"
    backend.fail_readback = True
    with pytest.raises(SemanticError, match="Create was accepted") as exc:
        manager.execute("create", name="sales", file=str(path), yes=True)
    assert exc.value.error_code == "SEMANTIC_WRITE_UNCERTAIN"


@pytest.mark.parametrize("provider,source", [("sts_token", "config_file"), ("access_key", "config_file"),
                                              ("external", "environment")])
def test_unrelated_profile_ignores_environment_account(monkeypatch, provider, source):
    monkeypatch.setenv("MAXCOMPUTE_ACCOUNT_ID", "456")
    backend = Catalog()
    backend.resolved_auth = SimpleNamespace(auth_type=provider, setting_sources={
        "access_id": source, "secret_access_key": source, "security_token": source,
    })
    backend.semantic_namespace = lambda: "123"
    assert SemanticManager(backend, None).namespace == "123"


@pytest.mark.parametrize("auth_type,sources", [
    ("sts_token", {"access_id": "environment", "secret_access_key": "environment", "security_token": "environment"}),
    ("access_key", {"access_id": "environment", "secret_access_key": "environment", "security_token": "unset"}),
])
def test_environment_sts_semantic_scope(monkeypatch, auth_type, sources):
    backend = Catalog()
    backend.resolved_auth = SimpleNamespace(auth_type=auth_type, setting_sources=sources)
    identity = {"principal_id": "p4_987", "principal_type": "RAM_USER", "semantic_namespace": None}
    backend.whoami_info = lambda: (identity, [])
    monkeypatch.setenv("MAXCOMPUTE_ACCOUNT_ID", "123")
    assert SemanticManager(backend, None).namespace == "123"
    assert SemanticManager(backend, "123").namespace == "123"
    with pytest.raises(ValidationError):
        SemanticManager(backend, "456")
    for invalid in ("987", "p4_987", "123:456", "1" * 33):
        monkeypatch.setenv("MAXCOMPUTE_ACCOUNT_ID", invalid)
        with pytest.raises(ValidationError):
            SemanticManager(backend, None)
    monkeypatch.setenv("MAXCOMPUTE_ACCOUNT_ID", "123")
    identity["semantic_namespace"] = "456"
    with pytest.raises(ValidationError):
        SemanticManager(backend, None)
    assert backend.calls == []


@pytest.mark.parametrize("section,value,field", [
    ("semanticModel", {"logicalTables": [{"name": "orders"}]}, "logicalTables[0].baseTable"),
    ("semanticModel", {"logicalTables": [{"name": "orders", "baseTable": "p.s.t",
                                         "dimensions": [{"name": "day", "dataType": "STRING"}]}]},
     "logicalTables[0].dimensions[0].expr"),
    ("semanticModel", {"logicalTables": [{"name": "orders", "baseTable": "p.s.t",
                                         "timeDimensions": [{"name": "day", "expr": "ds", "dataType": "STRING"}]}]},
     "timeDimensions[0].dataType"),
    ("semanticModel", {"logicalTables": [{"name": "orders", "baseTable": "p.s.t",
                                         "dimensions": [{"name": "day", "expr": "ds", "isEnum": True}]}]},
     "dimensions[0].enumValues"),
    ("semanticModel", {"namedFilters": [{"name": "paid"}]}, "namedFilters[0].sqlFragment"),
    ("semanticModel", {"approvedRelationships": [{"name": "rel"}]}, "approvedRelationships[0].leftTable"),
    ("metricDefinitions", [{"name": "total", "expr": "price"}], "[0].semanticType"),
    ("metricDefinitions", [{"name": "total", "logicalTable": "orders"}], "[0].logicalTable"),
    ("metricDefinitions", [{"name": "total", "semanticType": "MEASURE", "expr": "price"}], "[0].baseLogicalTable"),
    ("metricDefinitions", [{"name": "total", "semanticType": "MEASURE", "baseLogicalTable": "orders",
                             "expr": "SUM(price)"}], "[0].expr"),
    ("metricDefinitions", [{"name": "rate", "semanticType": "CALCULATED_METRIC", "derivedMetric": {}}],
     "[0].derivedMetric.formula"),
    ("instructions", {"businessRules": [{"id": "one"}, {"id": "one"}]}, "businessRules[1].id"),
    ("instructions", {"defaultFilters": [{"table": "orders"}]}, "defaultFilters[0].sqlFragment"),
    ("verifiedQueries", [{"name": "v", "sqlTemplate": "select {x}"}], "[0].sqlTemplate"),
    ("glossary", [{"term": "total"}, {"term": "total"}], "[1].term"),
    ("benchmarks", {"questions": [42]}, "questions[0]"),
])
def test_invalid_edits_block_diff_and_apply_before_patch(package, section, value, field):
    backend, manager, path = package
    doc = read_json(str(path))
    doc["content"][section] = value
    save(path, doc)
    for operation in ("diff", "apply"):
        with pytest.raises(ValidationError) as exc:
            manager.execute(operation, name="sales", file=str(path), plan_digest="0" * 64, yes=True)
        assert "content." + section in str(exc.value)
        assert field in str(exc.value)
    assert all(call[0] == "GET" for call in backend.calls)


def test_valid_sections_keep_extensions_and_allow_later_edits(package):
    backend, manager, path = package
    doc = read_json(str(path))
    doc["content"].update({
        "semanticModel": {"logicalTables": [{"name": "orders", "baseTable": "p.s.t",
                                             "dimensions": [{"name": "day", "expr": "ds", "future": 1}]}]},
        "metricDefinitions": [
            {"name": "total", "expr": "price", "semanticType": "MEASURE",
             "baseLogicalTable": "orders", "defaultAggregation": "SUM"},
            {"name": "rate", "semanticType": "CALCULATED_METRIC", "derivedMetric": {"formula": "total / 100"}},
        ],
        "instructions": {"businessRules": [{"id": "paid"}]},
        "verifiedQueries": [{"name": "v", "sqlTemplate": "select {x}", "parameters": [{"name": "x"}]}],
        "benchmarks": {"questions": [{"id": "q1"}]},
    })
    save(path, doc)
    assert apply(manager, path)[1]["applied"]
    # A value added by a newer Catalog must still round-trip on an unrelated edit.
    backend.spec["draft"]["userDraft"]["content"]["metricDefinitions"][0]["semanticType"] = "FUTURE"
    manager.execute("export", name="sales", output=str(path), overwrite=True)
    doc = read_json(str(path))
    doc["content"]["glossary"] = [{"term": "total"}]
    save(path, doc)
    plan, _ = apply(manager, path)
    assert plan["updateMask"] == ["draft.userDraft.content.glossary"]


@pytest.mark.parametrize("case", ["empty", "lag", "content", "revision", "extension", "missing", "identity"])
def test_patch_verifies_actual_content_without_replaying_write(package, case):
    backend, manager, path = package
    doc = read_json(str(path))
    doc["content"]["semanticModel"] = {"logicalTables": [{
        "name": "orders", "baseTable": "p.s.t", "dimensions": [
            {"name": "channel", "expr": "channel", "synonyms": [], "extension": []}
        ],
    }]}
    save(path, doc)
    before = copy.deepcopy(backend.spec)
    original = backend.semantic_request
    reads = []

    def respond(namespace, method, *args, **kwargs):
        result = original(namespace, method, *args, **kwargs)
        if method == "GET" and "userDraft" in result["draft"]:
            reads.append(method)
            draft = result["draft"]["userDraft"]
            dimension = draft["content"]["semanticModel"]["logicalTables"][0]["dimensions"][0]
            if case == "lag" and len(reads) == 1:
                return before
            if case == "empty":
                del dimension["synonyms"]
            if case == "content":
                dimension["expr"] = "other"
            if case == "extension":
                del dimension["extension"]
            if case == "revision":
                draft["revisionId"] = "r2"
            if case == "identity":
                result["specId"] = "other"
        if method == "PATCH" and case == "missing":
            return {}
        return result

    backend.semantic_request = respond
    if case in ("empty", "lag"):
        assert apply(manager, path)[1]["revisionId"] == "r1"
        assert len(reads) == (2 if case == "lag" else 1)
    else:
        with pytest.raises(SemanticError) as exc:
            apply(manager, path)
        assert exc.value.error_code == "SEMANTIC_WRITE_UNCERTAIN"
        assert exc.value.context["reason"]
    assert sum(call[0] == "PATCH" for call in backend.calls) == 1
