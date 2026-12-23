"""Remote semantic workflows: exact snapshots, reviewed plans, mutation readback."""

import json
import re
from datetime import date

from ..auth.settings import environment_sts_account_id
from ..contracts.semantic import (
    LINEAGE_SECTION,
    SECTIONS,
    SemanticError,
    change_plan,
    digest,
    draft_content_matches,
    identifier,
    namespace_id,
    read_json,
    slot,
    snapshot,
    validate_lineage,
    writable_object,
    write_json,
)
from ..exceptions import ValidationError
from ..models import action
from ..runtime.invocation import current_cli_entry_point

SOURCES = ("USER_DRAFT", "SYSTEM_SUGGESTIONS", "PUBLISHED")
GENERATION_SCOPES = (
    "DOCUMENTATION", "VALUE_GROUNDING", "RELATIONSHIP_DISCOVERY", "USAGE_PATTERN_DISCOVERY",
)


MUTATION_SECTIONS = (*SECTIONS, LINEAGE_SECTION)

def selected_sections(value, *, choices=SECTIONS):
    if value is None:
        return list(choices)
    parts = [part.strip() for part in value.split(",")]
    if not set(parts) <= set(choices) or len(parts) != len(set(parts)):
        raise ValidationError("Supply distinct, supported section names.")
    return parts


def lineage_generation_options(selection, scopes, start, end, upstream, downstream):
    if all(value is None for value in (start, end, upstream, downstream)):
        return None
    if selection != "create-new" or "LINEAGE" not in scopes:
        raise ValidationError("Lineage options require create-new and explicit LINEAGE scope.")
    depths = [1 if value is None else value for value in (upstream, downstream)]
    if any(type(value) is not int or not -1 <= value <= 2**63 - 1 for value in depths) or depths == [0, 0]:
        raise ValidationError("Specify valid lineage depths with at least one direction enabled.")
    result = dict(zip(("upstreamDepth", "downstreamDepth"), depths))
    for key, value in (("startDate", start), ("endDateExclusive", end)):
        if value is None:
            continue
        try:
            if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
                raise ValueError
            result[key] = date.fromisoformat(value).isoformat()
        except (TypeError, ValueError):
            raise ValidationError("Lineage dates must be valid UTC dates in YYYY-MM-DD format.") from None
    if start and end and start >= end:
        raise ValidationError("Lineage start date must precede the exclusive end date.")
    return result


def project_sections(content, selection, *, metadata_only):
    present = {key: content[key] for key in selection if key in content and content[key] is not None}
    return {
        **({} if metadata_only else {"content": present}),
        "availableSections": [key for key in content if content[key] is not None],
        "omittedSections": [key for key in selection if key not in present],
        "sectionHashes": {key: "sha256:" + digest(section) for key, section in present.items()},
    }


def _package_namespace(backend, namespace):
    hint = environment_sts_account_id(getattr(backend, "resolved_auth", None))
    if hint is None:
        return namespace_id(namespace if namespace is not None else backend.semantic_namespace())

    account = namespace_id(hint)
    if namespace is not None and namespace_id(namespace) != account:
        raise ValidationError("--namespace conflicts with MAXCOMPUTE_ACCOUNT_ID.")
    identity, _ = backend.whoami_info()
    verified = identity.get("semantic_namespace")
    if verified is not None:
        if verified != account:
            raise ValidationError("MAXCOMPUTE_ACCOUNT_ID conflicts with the account returned by whoami.")
        return account

    # A RAM principal can be identified without knowing its parent account.
    principal = identity.get("principal_id")
    if (identity.get("principal_type") not in {"RAM_USER", "RAM_ROLE"} or not principal
            or principal in {account, "p4_" + account, "v4_" + account}):
        raise ValidationError("Cannot use this identity and MAXCOMPUTE_ACCOUNT_ID for semantic packages.")
    return account


class SemanticManager:
    def __init__(self, backend, namespace):
        self.backend = backend
        self.namespace = _package_namespace(backend, namespace)
        self.warnings = []
        self.actions = []

    def request(self, method, name=None, **kwargs):
        return self.backend.semantic_request(self.namespace, method, name, **kwargs)

    def scan(self, method, name=None, **kwargs):
        return self.backend.semantic_data_scan_request(self.namespace, method, name, **kwargs)

    def read(self, name, *, source="USER_DRAFT", revision=None, include_provenance=False, include_lineage=False):
        identifier(name, name=True)
        if revision:
            if source != "PUBLISHED":
                raise ValidationError("--revision requires --source PUBLISHED.")
            identifier(revision)
            spec = self.request("GET", name, suffix="/publishedRevisions/" + revision)
        else:
            params = {"sections": ",".join(SECTIONS)}
            if source == "PUBLISHED":
                params["version"] = "published"
            elif source == "SYSTEM_SUGGESTIONS":
                params.update(version="draft", source=source)
            # Management view supports an absent USER_DRAFT; a selected draft
            # GET instead returns RevisionConflict before we can build a template.
            spec = self.request("GET", name, params=params)
        result = snapshot(spec, endpoint=self.backend.semantic_endpoint(), namespace=self.namespace, name=name, source=source)
        if revision and result["revisionId"] != revision:
            raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Server returned a different published revision.")
        if include_lineage:
            graph = self._lineage_graph(name, source, result["revisionId"])
            if graph is not None:
                result["content"][LINEAGE_SECTION] = graph
        if include_provenance:
            version = slot(spec, source)
            provenance = {}
            if source == "PUBLISHED":
                parent = version.get("sourceRevisionId")
                if isinstance(parent, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,256}", parent):
                    provenance["sourceRevisionId"] = parent
            if source == "SYSTEM_SUGGESTIONS":
                job = version.get("sourceJobId")
                scan = version.get("sourceDataScanName")
                if isinstance(job, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,256}", job):
                    provenance["sourceJobId"] = job
                scan_prefix = f"namespaces/{self.namespace}/dataScans/"
                if isinstance(scan, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,127}", scan.removeprefix(scan_prefix)):
                    provenance["sourceDataScanName"] = scan
            if provenance:
                result["provenance"] = provenance
        return result

    def _lineage_graph(self, name, source, revision):
        projection = self.request("GET", name, params={"includeLineage": "true"})
        if not isinstance(projection, dict) or projection.keys() - {"published", "draft"}:
            raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Catalog did not return the lineage projection.")
        draft = projection.get("draft", {})
        if not isinstance(draft, dict) or draft.keys() - {"userDraft", "systemSuggestions"}:
            raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Catalog returned invalid lineage drafts.")
        selected = {"PUBLISHED": projection.get("published"), "USER_DRAFT": draft.get("userDraft"),
                    "SYSTEM_SUGGESTIONS": draft.get("systemSuggestions")}[source]
        if selected is None:
            return None
        if not isinstance(selected, dict) or selected.get("revisionId") != revision or revision is None:
            raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The selected lineage revision changed.")
        payload = selected if source == "SYSTEM_SUGGESTIONS" else selected.get("content")
        graph = payload.get(LINEAGE_SECTION) if isinstance(payload, dict) else None
        validate_lineage(graph)
        return graph

    def get_lineage(self, name, options):
        if any(options.get(key) for key in ("revision", "overview", "metadata_only", "compare_to")) or (
            options.get("sections") not in (None, LINEAGE_SECTION)
        ):
            raise ValidationError("Read lineage from one current source without other sections or comparisons.")
        source = options.get("source") or "PUBLISHED"
        selected = self.read(name, source=source, include_lineage=True, include_provenance=True)
        expected_id, expected_revision = options.get("expected_spec_id"), options.get("expected_revision")
        revision = selected["revisionId"]
        if (expected_id is not None and selected["identity"]["specId"] != identifier(expected_id)) or (
            expected_revision is not None and revision != identifier(expected_revision)
        ):
            raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The selected package identity or lineage revision changed.")
        graph = selected["content"].get(LINEAGE_SECTION)
        base = {key: selected[key] for key in ("identity", "source", "revisionId", "provenance") if key in selected}
        if graph is None:
            return {**base, "hasGraph": False}
        nodes, edges = graph.get("nodes", []), graph.get("edges", [])
        base.update(hasGraph=True, nodeCount=len(nodes), edgeCount=len(edges), sha256=digest(graph))
        node = options.get("lineage_node")
        offset, size = options.get("lineage_page_offset"), options.get("lineage_page_size")
        if node is not None:
            if offset is not None or size is not None or not 0 <= node < len(nodes):
                raise ValidationError("Use a valid lineage node index without pagination options.")
            incoming = [edge for edge in edges if edge["to"] == node]
            outgoing = [edge for edge in edges if edge["from"] == node]
            indexes = sorted({node, *(edge["from"] for edge in incoming), *(edge["to"] for edge in outgoing)})
            return {**base, "node": nodes[node], "nodes": [nodes[index] for index in indexes],
                    "incoming": incoming, "outgoing": outgoing}
        if offset is None and size is None:
            return {**base, "lineage": graph}
        offset, size = (0 if offset is None else offset), (100 if size is None else size)
        total = len(nodes) + len(edges)
        if not 0 <= offset <= total or not 1 <= size <= 500 or (offset and expected_revision is None):
            raise ValidationError("Use a valid page and the previous --expected-revision when continuing.")
        end = min(offset + size, total)
        return {**base, "offset": offset, "nextOffset": end if end < total else None,
                "nodes": nodes[offset:min(end, len(nodes))],
                "edges": edges[max(0, offset - len(nodes)):max(0, end - len(nodes))]}

    @staticmethod
    def confirm(yes):
        if not yes:
            raise ValidationError("Confirm the exact reviewed target and content with --yes --allow-write.")

    def overview(self, name, *, expected_spec_id, sections, metadata_only):
        selection = selected_sections(None if sections == "all" else sections) if sections is not None else []
        params = {"sections": ",".join(selection)} if selection else {}
        spec = self.request("GET", name, params=params)
        spec_id = spec.get("specId") if isinstance(spec, dict) else None
        if not isinstance(spec_id, str) or not spec_id or spec.get("specName") != name:
            raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Response does not identify the requested package.")
        if expected_spec_id is not None and spec_id != identifier(expected_spec_id):
            raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The selected package ID has changed.")
        versions = {source: slot(spec, source) for source in SOURCES}
        revisions = {source: identifier(value["revisionId"]) if value.get("revisionId") else None
                     for source, value in versions.items()}
        result = {
            "name": name, "resource_name": spec.get("name"), "semantic_spec_id": spec_id,
            "description": spec.get("description"), "tags": spec.get("tags"), "data_scope": spec.get("dataScope"),
            "user_draft_revision_id": revisions["USER_DRAFT"],
            "system_suggestions_revision_id": revisions["SYSTEM_SUGGESTIONS"],
            "published_revision_id": revisions["PUBLISHED"],
        }
        response = {"semantic_spec": result}
        if selection:
            response["sources"] = []
            for source, version in versions.items():
                if not revisions[source]:
                    continue
                content = version.get("content")
                if content is not None and not isinstance(content, dict):
                    raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Invalid content for the selected version.")
                response["sources"].append({"source": source, "revision_id": revisions[source],
                                            **project_sections(content or {}, selection, metadata_only=metadata_only)})
        return response

    def get(self, name, *, source, revision, sections, compare_to, expected_spec_id, metadata_only=False):
        if source not in SOURCES or compare_to is not None and (
            compare_to not in SOURCES or compare_to == source or revision is not None
        ):
            raise ValidationError("Compare different sources of the same package, without --revision.")
        selection = selected_sections(sections)
        if expected_spec_id is not None:
            identifier(expected_spec_id)
        document = self.read(name, source=source, revision=revision, include_provenance=True)
        if expected_spec_id is not None and document["identity"]["specId"] != expected_spec_id:
            raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The selected package ID has changed.")

        def project(value):
            base = {key: item for key, item in value.items() if key != "content"}
            return {**base, **project_sections(value["content"], selection, metadata_only=metadata_only)}

        if compare_to is not None:
            comparison = self.read(name, source=compare_to, include_provenance=True)
            if comparison["identity"] != document["identity"]:
                raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The package changed during comparison.")
            return {"primary": project(document), "comparison": project(comparison)}
        return project(document) if sections is not None or metadata_only else document

    def search_context(self, *, name=None, query=None, revision=None, expected_spec_id=None,
                       project=None, schema=None, table=None, tables=None, sections=None, section_hashes=None,
                       max_packages=10, max_tokens=8000):
        query = (query or "").strip()
        if (not name and not query or len(query.encode("utf-8")) > 4096
                or (revision or expected_spec_id or section_hashes) and not name
                or (schema or table) and not project
                or section_hashes is not None and (revision is None or sections is None)):
            raise ValidationError("Supply an exact package name or a bounded query, and preserve the original package and revision for continuation.")
        if not 1 <= max_packages <= 20 or not 1 <= max_tokens <= 16000:
            raise ValidationError("Use 1 to 20 packages and a budget of 1 to 16000 tokens.")
        if tables and (len(tables) > 16 or len(set(tables)) != len(tables)
                       or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", value) for value in tables)
                       or table is not None and table not in tables):
            raise ValidationError("Use distinct exact table names consistent with the selected table scope.")
        selection = selected_sections(sections)
        hashes = {}
        if section_hashes is not None:
            if isinstance(section_hashes, list):
                for entry in section_hashes:
                    section, _, value = entry.partition("=")
                    if not value or section in hashes:
                        raise ValidationError("Use --section-hash SECTION=sha256:HEX once per selected section.")
                    hashes[section] = value
            else:
                try:
                    hashes = json.loads(section_hashes)
                except (TypeError, ValueError) as exc:
                    raise ValidationError("--section-hashes requires a JSON object.") from exc
            if (not isinstance(hashes, dict) or not set(hashes) <= set(selection)
                    or any(not isinstance(value, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", value)
                           for value in hashes.values())):
                raise ValidationError("Section hashes must match the requested sections.")
        incomplete = False
        if name:
            names = [identifier(name, name=True)]
        else:
            listing = self.execute("list", page_size=100)
            specs = listing.get("semanticSpecs", [])
            if not isinstance(specs, list) or len(specs) > 100:
                raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Invalid package search listing.")
            names = list(dict.fromkeys(identifier(item.get("specName"), name=True) for item in specs if isinstance(item, dict)))
            incomplete = bool(listing.get("nextPageToken")) or len(names) != len(specs)
        terms = set(re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]{1,2}", query.casefold()))
        matches = []
        for candidate in names:
            try:
                document = self.get(candidate, source="PUBLISHED", revision=revision, sections=None,
                                    compare_to=None, expected_spec_id=expected_spec_id)
            except SemanticError as exc:
                if name or exc.error_code not in {"SEMANTIC_NOT_READY", "SEMANTIC_NOT_FOUND"}:
                    raise
                continue
            content = document["content"]
            refs = [ref for ref in content["dataReferences"] if (
                (not project or ref["project"] == project)
                and (not schema or (ref.get("schema") or "default") == schema)
                and (not table or ref["table"] == table)
                and (not tables or ref["table"] in tables)
            )]
            if (project or tables) and not refs:
                continue
            searchable = json.dumps(content, ensure_ascii=False).casefold()
            score = 1 if name else sum(term in searchable for term in terms)
            if score:
                matches.append((score, document, refs))
        matches.sort(key=lambda row: (-row[0], row[1]["identity"]["specName"]))
        budget = max_tokens * 4
        contexts = []
        used = 0
        for score, document, refs in matches[:max_packages]:
            content = document["content"]
            section_hash_values = {key: "sha256:" + digest(content[key]) for key in selection if key in content}
            for key, value in hashes.items():
                if section_hash_values.get(key) != value:
                    raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The requested section digest does not match that revision.")
            identity = document["identity"]
            available = [key for key in selection if key in content]
            manifest = {
                "name": identity["specName"], "semanticSpecId": identity["specId"],
                "revision": document["revisionId"], "score": score, "sourceRefs": refs,
                "sectionHashes": section_hash_values,
                "unavailableSections": [key for key in selection if key not in content],
            }

            def project_context(selected):
                omitted = [key for key in available if key not in selected]
                projection = {
                    **manifest, "content": selected, "omittedSections": omitted,
                    "complete": not omitted, "contentHash": "sha256:" + digest(selected),
                }
                if omitted:
                    # One section per continuation bounds the response and lets an
                    # agent invoke the CLI directly without a host-side adapter.
                    next_sections = omitted[:1]
                    next_hashes = {key: section_hash_values[key] for key in next_sections}
                    projection["readNext"] = {
                        "name": identity["specName"], "expectedSpecId": identity["specId"],
                        "revision": document["revisionId"], "sections": omitted,
                        "sectionHashes": {key: section_hash_values[key] for key in omitted},
                    }
                    if max_tokens >= 10000 and len(selection) == 1 and omitted == selection:
                        # Repeating this request cannot make a section fit.
                        projection.pop("readNext")
                        projection["continuationUnavailable"] = {
                            "code": "SEMANTIC_SECTION_EXCEEDS_MAX_BUDGET", "section": omitted[0],
                            "maxTokens": max_tokens,
                        }
                    else:
                        projection["readNext"]["argv"] = [
                            *current_cli_entry_point().split(), "semantic", "context", "search",
                            "--namespace=" + identity["namespace"],
                            "--name=" + identity["specName"],
                            "--expected-spec-id=" + identity["specId"],
                            "--revision=" + document["revisionId"],
                            "--sections=" + ",".join(next_sections),
                            *[f"--section-hash={key}={value}" for key, value in next_hashes.items()],
                            "--max-packages=1", "--max-tokens=" + str(max(10000, max_tokens)), "--json",
                        ]
                return projection

            result = project_context({})
            for key in available:
                candidate = project_context({**result["content"], key: content[key]})
                if used + len(json.dumps(candidate, ensure_ascii=False).encode("utf-8")) <= budget:
                    result = candidate
            size = len(json.dumps(result, ensure_ascii=False).encode("utf-8"))
            if used + size <= budget:
                contexts.append(result)
                used += size
                incomplete |= not result["complete"]
            else:
                incomplete = True
        incomplete |= len(matches) > max_packages
        result = {
            "publishedContexts": contexts, "incomplete": incomplete,
            "retrievalMethod": "catalog-bounded-lexical" if not name else "catalog-exact-published",
            "budgetBytes": budget, "usedBytes": used,
        }
        empty_search = not contexts and (not names or not matches)
        if not contexts and not names:
            self.warnings.append("No semantic packages are available in this namespace.")
        elif not contexts and not matches:
            if project or schema or table or tables:
                self.warnings.append("No published semantic context matched the requested table scope.")
            else:
                self.warnings.append("No published semantic context matched the query.")
        if empty_search:
            self.actions.append(action(
                "semantic.list", title="List semantic packages", metadata={"namespace": self.namespace},
            ))
            if names and not matches and (project or schema or table or tables):
                self.actions.append(action(
                    "semantic.search-context",
                    title="Retry context search without table scope filters",
                    data={"query": query},
                    metadata={"namespace": self.namespace},
                ))
        return result

    def generate_suggestions(self, name, *, selection="auto", data_scan_name=None,
                             execution_project=None, generation_scopes=None, expected_spec_id=None, yes=False,
                             lineage_start_date=None, lineage_end_date_exclusive=None,
                             lineage_upstream_depth=None, lineage_downstream_depth=None):
        if selection not in {"auto", "use-existing", "create-if-missing", "create-new"}:
            raise ValidationError("Unsupported DataScan selection strategy.")
        if expected_spec_id is not None:
            identifier(expected_spec_id)
        requested_scopes = selected_sections(generation_scopes, choices=(*GENERATION_SCOPES, "LINEAGE")) if generation_scopes else []
        lineage_options = lineage_generation_options(
            selection, requested_scopes, lineage_start_date, lineage_end_date_exclusive,
            lineage_upstream_depth, lineage_downstream_depth,
        )
        if data_scan_name is not None:
            identifier(data_scan_name, name=True)
        if execution_project is not None:
            identifier(execution_project, name=True)
        if selection in {"create-new", "create-if-missing"} and (not execution_project or not data_scan_name):
            raise ValidationError("DataScan creation requires both --data-scan-name and --execution-project.")
        def read_spec():
            value = self.request("GET", name)
            if value.get("specName") != name or not value.get("specId"):
                raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Catalog returned a different package.")
            if expected_spec_id is not None and value["specId"] != expected_spec_id:
                raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The selected package ID has changed.")
            return value

        spec = read_spec()
        prefix = f"namespaces/{self.namespace}/dataScans/"
        linked_resource = slot(spec, "SYSTEM_SUGGESTIONS").get("sourceDataScanName")
        linked_scan = None
        if linked_resource:
            if not isinstance(linked_resource, str) or not linked_resource.startswith(prefix):
                raise SemanticError("SEMANTIC_DATASCAN_IDENTITY_INVALID", "The linked DataScan is outside this namespace.")
            linked_scan = identifier(linked_resource[len(prefix):], name=True)
        scan_name = data_scan_name or linked_scan
        if not scan_name:
            return {"status": "selection_required", "specId": spec["specId"], "name": name}
        if selection != "create-new" and linked_scan is not None and linked_scan != scan_name:
            raise SemanticError("SEMANTIC_DATASCAN_SOURCE_CONFLICT", "The package is linked to a different DataScan.")
        if not yes:
            return {"status": "confirmation_required", "specId": spec["specId"], "name": name,
                    "dataScanName": scan_name, "selection": selection,
                    "executionProject": execution_project, "generationScopes": requested_scopes,
                    **({"lineageOptions": lineage_options} if lineage_options else {})}
        resource = f"namespaces/{self.namespace}/semanticSpecs/{name}"

        def verify(scan, *, created):
            source = scan.get("source") or {}
            properties = scan.get("properties") or {}
            execution = scan.get("execution") or {}
            if (scan.get("scanName") != scan_name or str(scan.get("namespaceId")) != self.namespace
                    or scan.get("type") != "SEMANTIC_DISCOVERY" or source.get("semanticSpecRef") != resource
                    or created and properties.get("autoCommit") is not True
                    or execution_project and execution.get("project") != execution_project
                    or requested_scopes and sorted(properties.get("generationScopes", [])) != sorted(requested_scopes)):
                code = "SEMANTIC_WRITE_UNCERTAIN" if created else "SEMANTIC_DATASCAN_IDENTITY_INVALID"
                raise SemanticError(code, "DataScan identity or configuration could not be verified.")

        scan = None
        if selection != "create-new":
            try:
                scan = self.scan("GET", scan_name)
            except SemanticError as exc:
                if selection != "create-if-missing" or exc.error_code != "SEMANTIC_NOT_FOUND":
                    raise
            if expected_spec_id is not None:
                read_spec()
        created = scan is None
        if created:
            receipt = self.scan("POST", body={
                "scanName": scan_name, "type": "SEMANTIC_DISCOVERY", "source": {"semanticSpecRef": resource},
                "execution": {"project": execution_project},
                "properties": {
                    "autoCommit": True, "generationScopes": requested_scopes or list(GENERATION_SCOPES),
                    **({"lineage": lineage_options} if lineage_options else {}),
                },
            })
            verify(receipt, created=True)
        else:
            verify(scan, created=False)
            receipt = self.scan("POST", scan_name, suffix=":trigger")
        evidence = {"specId": spec["specId"], "dataScanName": scan_name}
        try:
            if receipt.get("jobId"):
                evidence["jobId"] = identifier(receipt["jobId"])
            if expected_spec_id is not None:
                read_spec()
        except (SemanticError, ValidationError) as exc:
            raise SemanticError(
                "SEMANTIC_WRITE_UNCERTAIN",
                "The DataScan action was sent but its result could not be verified. Inspect the original scan before retrying.",
                context=evidence,
            ) from exc
        return {
            "status": "accepted", "action": "created" if created else "triggered", "name": name,
            **evidence, "jobId": evidence.get("jobId"),
            **({"requestedLineageOptions": lineage_options} if lineage_options else {}),
        }

    def suggestions_status(self, *, data_scan_name, job_id=None, cursor=None):
        identifier(data_scan_name, name=True)
        if job_id is not None:
            identifier(job_id)
        if cursor is not None and (job_id is None or not cursor or len(cursor) > 8192):
            raise ValidationError("Use the returned cursor for the same exact job lookup.")
        params = {"pageSize": 20 if job_id else 1}
        if cursor is not None:
            params["pageToken"] = cursor
        response = self.scan("GET", data_scan_name, suffix="/scanJobs", params=params)
        jobs = response.get("scanJobs", response.get("dataScanJobs", []))
        if not isinstance(jobs, list) or any(
            not isinstance(job, dict) or not job.get("jobId") or not job.get("status") for job in jobs
        ):
            raise SemanticError("SEMANTIC_INVALID_RESPONSE", "Catalog returned invalid DataScan jobs.")
        job = next((item for item in jobs if item["jobId"] == job_id), None) if job_id else (jobs[0] if jobs else None)
        return {
            "dataScanName": data_scan_name, "lookup": "exact" if job_id else "latest",
            "requestedJobId": job_id, "job": job, "nextCursor": response.get("nextPageToken") if job_id and job is None else None,
        }

    def apply_suggestions(self, name, *, expected_draft_revision=None, expected_suggestions_revision,
                          sections, expected_spec_id=None, yes=False):
        self.confirm(yes)
        if expected_spec_id is not None:
            identifier(expected_spec_id)
        if expected_draft_revision is not None:
            identifier(expected_draft_revision)
        identifier(expected_suggestions_revision)
        chosen = selected_sections(sections, choices=MUTATION_SECTIONS)
        include_lineage = LINEAGE_SECTION in chosen
        draft = self.read(name, include_lineage=include_lineage)
        if expected_spec_id is not None and draft["identity"]["specId"] != expected_spec_id:
            raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The selected package ID has changed.")
        if draft["revisionId"] is None and include_lineage and "dataReferences" not in chosen:
            raise ValidationError("Select dataReferences with lineage when applying to the first draft.")
        suggested = self.read(name, source="SYSTEM_SUGGESTIONS", include_lineage=include_lineage)
        if (draft["revisionId"] != expected_draft_revision
                or suggested["revisionId"] != expected_suggestions_revision
                or draft["identity"] != suggested["identity"]):
            raise SemanticError("SEMANTIC_REVISION_CONFLICT", "The draft or suggestions changed since review.")
        if any(key not in suggested["content"] for key in chosen):
            raise ValidationError("Select sections present in the reviewed suggestions.")
        mask = ["draft.userDraft.content." + key for key in chosen]
        body = {
            "expectedSuggestionsRevisionId": expected_suggestions_revision,
            "updateMask": mask,
        }
        if expected_draft_revision is not None:
            body["expectedDraftRevisionId"] = expected_draft_revision
        response = self.request("POST", name, suffix=":applySystemSuggestions", body=body)
        try:
            revision = slot(response, "USER_DRAFT").get("revisionId")
            observed = self.read(name, include_lineage=include_lineage)
            if (not revision or response.get("specId") != draft["identity"]["specId"]
                    or sorted(response.get("appliedUpdateMask") or []) != sorted(mask)
                    or observed["revisionId"] != revision or observed["identity"] != draft["identity"]
                    or any(observed["content"].get(key) != suggested["content"][key] for key in chosen)):
                raise ValueError("draft readback mismatch")
        except Exception as exc:
            raise SemanticError("SEMANTIC_WRITE_UNCERTAIN", "Suggestions were accepted but the exact resulting draft could not be verified.") from exc
        return {"applied": True, "identity": observed["identity"], "revisionId": revision, "sections": chosen}

    def execute(self, operation, *, name=None, **options):
        if name is not None:
            identifier(name, name=True)
        if operation == "list":
            params = {"pageSize": options.get("page_size", 20)}
            if not 1 <= params["pageSize"] <= 100:
                raise ValidationError("--page-size must be between 1 and 100.")
            for flag, key in (("page_token", "pageToken"), ("by_table", "byTable"), ("by_tag", "byTag")):
                if options.get(flag):
                    params[key] = options[flag]
            page = self.request("GET", params=params)
            specs, token = page.get("semanticSpecs"), page.get("nextPageToken")
            if isinstance(specs, list) and (token is None or isinstance(token, str)):
                return {**page, "pageItemCount": len(specs), "hasMore": bool(token and token.strip())}
            return page
        if operation == "revisions":
            self.warnings.append("The server lists at most the latest 20 published revision summaries; this is not a complete audit log.")
            return self.request("GET", name, suffix="/publishedRevisions")
        if operation == "get":
            if options.get("lineage") or options.get("sections") == LINEAGE_SECTION or any(
                options.get(key) is not None for key in (
                    "lineage_node", "lineage_page_size", "lineage_page_offset", "expected_revision"
                )
            ):
                return self.get_lineage(name, options)
            if options.get("overview"):
                if any(options.get(key) is not None for key in ("source", "revision", "compare_to")):
                    raise ValidationError("--overview reads the package across sources. Omit --source, --revision and --compare-to.")
                return self.overview(name, expected_spec_id=options.get("expected_spec_id"), sections=options.get("sections"),
                                     metadata_only=options.get("metadata_only", False))
            return self.get(
                name, source=options.get("source") or "USER_DRAFT", revision=options.get("revision"),
                sections=options.get("sections"), compare_to=options.get("compare_to"),
                expected_spec_id=options.get("expected_spec_id"), metadata_only=options.get("metadata_only", False),
            )
        if operation == "export":
            source = options.get("source") or "USER_DRAFT"
            if source not in SOURCES:
                raise ValidationError("Unsupported semantic source.")
            document = self.read(name, source=source, revision=options.get("revision"),
                                 include_lineage=options.get("include_lineage", False))
            receipt = write_json(options["output"], document, overwrite=options.get("overwrite", False))
            return {**receipt, "identity": document["identity"], "source": source, "revisionId": document["revisionId"]}
        if operation == "search-context":
            return self.search_context(name=name, **options)
        if operation == "suggestions.generate":
            return self.generate_suggestions(name, **options)
        if operation == "suggestions.status":
            return self.suggestions_status(**options)
        if operation == "suggestions.apply":
            return self.apply_suggestions(name, **options)
        if operation == "create":
            self.confirm(options.get("yes"))
            definition = options.get("definition")
            if definition is None:
                if not options.get("file"):
                    raise ValidationError("Create requires at least one --table PROJECT.[SCHEMA.]TABLE.")
                definition = read_json(options["file"])
            obj = writable_object(definition)
            if "dataScope" not in obj:
                raise ValidationError("Create requires dataScope.dataReferences in --file.")
            created = self.request("POST", name=None, body={"specName": name, **obj})
            if created.get("specName") != name or not created.get("specId"):
                raise SemanticError("SEMANTIC_WRITE_UNCERTAIN", "Create response is incomplete; reconcile the named object before retrying.")
            try:
                observed = self.read(name)
                if observed["identity"]["specId"] != created["specId"] or any(observed["object"].get(k) != v for k, v in obj.items()):
                    raise ValueError("create readback mismatch")
            except Exception as exc:
                raise SemanticError("SEMANTIC_WRITE_UNCERTAIN", "Create was accepted but readback could not verify it. Reconcile the named object before retrying.", context={"specId": created["specId"]}) from exc
            return created
        if operation in ("diff", "apply"):
            definition = options.get("definition")
            document = read_json(options["file"]) if definition is None else {}
            if operation == "apply":
                self.confirm(options.get("yes"))
                if not options.get("plan_digest"):
                    raise ValidationError("Apply requires --plan-digest from a reviewed semantic diff.")
            include_lineage = isinstance(document.get("content"), dict) and LINEAGE_SECTION in document["content"]
            current = self.read(name, include_lineage=include_lineage)
            if definition is not None:
                # Reuse the snapshot and digest guards of exported drafts. Scope
                # changes initialize a first draft but never rewrite existing content.
                obj = writable_object(definition)
                content = obj.get("dataScope", current["content"]) if current["revisionId"] is None else {}
                document = {**current, "object": obj, "content": content}
            plan = change_plan(document, current)
            if any(path in plan["updateMask"] for path in ("description", "tags", "dataScope.dataReferences")):
                self.warnings.append("Metadata/dataScope has no server-side CAS. This plan checks the latest observation but cannot prevent a concurrent metadata write.")
            if operation == "diff":
                return plan
            if options["plan_digest"] != plan["planDigest"]:
                raise SemanticError("SEMANTIC_PLAN_CHANGED", "The reviewed plan no longer matches these edits and the remote snapshot. Review a new diff.")
            if not plan["updateMask"]:
                return {"applied": False, "reason": "no changes", "revisionId": current["revisionId"]}
            params = {"updateMask": ",".join(plan["updateMask"])}
            if plan["hasContentChanges"] and current["revisionId"]:
                params["expectedDraftRevisionId"] = current["revisionId"]
            response = self.request("PATCH", name, body=plan["body"], params=params)
            context = {"specId": current["identity"]["specId"]}
            try:
                written_revision = slot(response, "USER_DRAFT").get("revisionId")
                context["revisionId"] = written_revision
                if plan["hasContentChanges"] and not written_revision:
                    raise ValueError("missing draft revision")
                observed = self.read(name, include_lineage=include_lineage)
                if (plan["hasContentChanges"] and observed["identity"] == current["identity"]
                        and observed["revisionId"] == current["revisionId"] != written_revision):
                    # A just-accepted PATCH can briefly read as its previous revision.
                    # Only repeat the GET, never the write.
                    observed = self.read(name, include_lineage=include_lineage)
                if observed["identity"] != current["identity"]:
                    raise ValueError("package identity changed")
                if plan["hasContentChanges"] and observed["revisionId"] != written_revision:
                    context["observedRevisionId"] = observed["revisionId"]
                    raise ValueError("draft revision mismatch")
                expected = {**current["content"], **plan["body"].get("draft", {}).get("userDraft", {}).get("content", {})}
                if not draft_content_matches(expected, observed["content"]):
                    raise ValueError("draft content mismatch")
                object_expected = {**current["object"], **{k: v for k, v in plan["body"].items() if k != "draft"}}
                if observed["object"] != object_expected:
                    raise ValueError("package metadata mismatch")
            except Exception as exc:
                if isinstance(exc, SemanticError):
                    context["readbackError"] = exc.to_payload().to_dict()
                elif isinstance(exc, ValueError):
                    context["reason"] = str(exc)
                raise SemanticError(
                    "SEMANTIC_WRITE_UNCERTAIN",
                    "Patch was accepted but readback could not verify the exact result. Do not repeat it automatically.",
                    context=context,
                ) from exc
            return {"applied": True, "identity": observed["identity"], "revisionId": observed["revisionId"], "planDigest": plan["planDigest"], "contentSha256": digest(observed["content"])}
        if operation == "publish":
            self.confirm(options.get("yes"))
            expected_revision = identifier(options["expected_revision"])
            expected_id = identifier(options["expected_spec_id"])
            source = options.get("source", "USER_DRAFT")
            if source not in {"USER_DRAFT", "SYSTEM_SUGGESTIONS"}:
                raise ValidationError("Publish requires an exact USER_DRAFT or SYSTEM_SUGGESTIONS revision.")
            include_lineage = options.get("include_lineage", False)
            draft = self.read(name, source=source, include_lineage=include_lineage)
            if draft["revisionId"] != expected_revision or draft["identity"]["specId"] != expected_id:
                raise SemanticError("SEMANTIC_REVISION_CONFLICT", "Publish target changed since review.")
            if not draft["content"].get("dataReferences") or not isinstance(draft["content"].get("semanticModel"), dict):
                raise SemanticError("SEMANTIC_PUBLICATION_QUALITY_REQUIRED", "Review a semantic model and its physical data references before publishing.")
            self.warnings.append("Publication checks structure and internal references, not business correctness, physical schema, or SQL execution. Historical revision search is not guaranteed.")
            response = self.request("POST", name, suffix=":publish", body={"source": source, "expectedRevisionId": expected_revision})
            published_revision = None
            try:
                published_revision = slot(response, "PUBLISHED").get("revisionId")
                if not published_revision or response.get("specId") != expected_id:
                    raise ValueError("missing receipt")
                published = self.read(name, source="PUBLISHED", revision=published_revision,
                                      include_lineage=include_lineage)
                if published["identity"] != draft["identity"] or published["content"] != draft["content"]:
                    raise ValueError("content mismatch")
                if slot(response, "PUBLISHED").get("sourceRevisionId") != expected_revision:
                    raise ValueError("source mismatch")
            except Exception as exc:
                raise SemanticError("SEMANTIC_WRITE_UNCERTAIN", "Publish was accepted but its immutable version could not be verified. Reconcile publication history before any retry.", context={"specId": expected_id, "publishedRevisionId": published_revision}) from exc
            untrusted = bool(slot(response, "PUBLISHED").get("containsUntrustedVqs"))
            if untrusted:
                self.warnings.append("PUBLISHED_CONTAINS_UNTRUSTED_VERIFIED_QUERY: publication did not establish verified-query trust.")
            return {"containsUntrustedVqs": untrusted, "identity": published["identity"], "publishedRevisionId": published_revision, "sourceRevisionId": expected_revision, "contentSha256": digest(published["content"])}
        if operation == "delete":
            self.confirm(options.get("yes"))
            expected_id = identifier(options["expected_spec_id"])
            # Server identity guard is authoritative even across delete/recreate races.
            return self.request("DELETE", name, params={"expectedSemanticSpecId": expected_id})
        raise ValidationError("Unknown semantic operation.")
