"""Catalog API mixin for OdpsBackend — server-side search via pyodps RestClient.

Uses ``ODPS.catalog_rest`` (RestClient with auth already wired) to call
the Catalog search endpoint directly, **without** depending on
``pyodps_catalog`` SDK (which pulls in ``aiohttp``).

Endpoint pattern:
    POST {catalog_endpoint}/api/catalog/v1alpha/namespaces/{tenant_id}:search

Auto-routing:
    ``ODPS.catalog_endpoint`` resolves the catalog host via
    ``GET {odps_endpoint}/catalogapi`` → region-based default → cached.
    No manual ``catalog_endpoint`` config needed.

Caching:
    tenant_id and catalog_endpoint are cached in the LocalCache kv_store
    table with a 24-hour TTL, avoiding repeated network round-trips for
    values that rarely change.  On subsequent process invocations the
    cached endpoint is used to construct a RestClient directly, bypassing
    the GET /catalogapi discovery call entirely.
"""

import json
import logging
from hashlib import sha256
from typing import Any

from ...auth.settings import environment_sts_account_id
from ...contracts.catalog_endpoint import normalize_catalog_endpoint
from ...contracts.pagination import source_continuation, source_cursor
from ...contracts.semantic import SemanticError, namespace_id
from ...exceptions import ValidationError

logger = logging.getLogger(__name__)

# KV store keys — scoped by project to handle multi-tenant setups
_TENANT_ID_KEY = "tenant_id:{project}"
_CATALOG_EP_KEY = "catalog_endpoint:{project}"
# Cache TTL — these values rarely change; 24h is conservative
_CACHE_TTL_HOURS = 24
_SEARCH_PAGE_KEY = "catalog_search_page:"


def _digest(value):
    return sha256(value.encode()).hexdigest()


class CatalogMixin:
    """Mixin providing Catalog API methods.

    Requires ``self.client`` (the ODPS instance, set by OdpsBackend),
    ``self.config``, and ``self._cache`` (optional LocalCache) to be
    present on the host class.
    """

    @property
    def _catalog_cache(self):
        """Access the cache, returning None if unavailable."""
        return getattr(self, "_cache", None)

    def _cache_key(self, template: str) -> str:
        project = getattr(self.config, "default_project", "") or ""
        return template.format(project=project)

    # ------------------------------------------------------------------
    # tenant_id
    # ------------------------------------------------------------------

    @property
    def _tenant_id(self):
        """Resolve tenant_id with caching.

        Resolution order:
        1. Process-level cache (``_tenant_id_cached``)
        2. LocalCache kv_store (24h TTL)
        3. Network call: ``project.tenant_id``
        """
        if hasattr(self, "_tenant_id_cached"):
            return self._tenant_id_cached

        # Try LocalCache
        cache = self._catalog_cache
        if cache is not None:
            cached = cache.get_kv(
                self._cache_key(_TENANT_ID_KEY),
                max_age_hours=_CACHE_TTL_HOURS,
            )
            if cached is not None:
                self._tenant_id_cached = cached
                return cached

        # Network call
        try:
            odps = self.client
            if odps is not None:
                proj = odps.get_project(self.config.default_project)
                tid = proj.tenant_id
                if tid is not None and cache is not None:
                    cache.set_kv(self._cache_key(_TENANT_ID_KEY), str(tid))
                self._tenant_id_cached = str(tid) if tid else None
                return self._tenant_id_cached
        except Exception:
            pass

        self._tenant_id_cached = None
        return None

    # ------------------------------------------------------------------
    # catalog_endpoint
    # ------------------------------------------------------------------

    @property
    def _resolved_catalog_endpoint(self):
        """Resolve catalog endpoint with caching.

        Resolution order:
        1. Process-level cache (``_catalog_ep_cached``)
        2. LocalCache kv_store (24h TTL)
        3. Network call: ``ODPS.catalog_endpoint`` (auto-routing)
        """
        if hasattr(self, "_catalog_ep_cached"):
            return self._catalog_ep_cached

        # Try LocalCache
        cache = self._catalog_cache
        if cache is not None:
            cached = cache.get_kv(
                self._cache_key(_CATALOG_EP_KEY),
                max_age_hours=_CACHE_TTL_HOURS,
            )
            if cached is not None:
                self._catalog_ep_cached = normalize_catalog_endpoint(cached)
                return self._catalog_ep_cached

        # Network call via pyodps auto-routing
        try:
            odps = self.client
            if odps is not None:
                ep = odps.catalog_endpoint
                if ep is not None:
                    ep = normalize_catalog_endpoint(ep)
                if ep is not None and cache is not None:
                    cache.set_kv(self._cache_key(_CATALOG_EP_KEY), ep)
                self._catalog_ep_cached = ep
                return ep
        except Exception:
            pass

        self._catalog_ep_cached = None
        return None

    # ------------------------------------------------------------------
    # catalog_rest (RestClient with auth)
    # ------------------------------------------------------------------

    @property
    def _catalog_rest(self):
        """Lazy-init the catalog RestClient.

        Priority:
        1. If we already have a cached catalog_endpoint in kv_store,
           construct a RestClient directly (avoids GET /catalogapi).
        2. Fall back to ``ODPS.catalog_rest`` (triggers auto-routing).

        Returns None if catalog is unavailable.
        """
        if not hasattr(self, "_catalog_rest_cached"):
            try:
                odps = self.client
                if odps is None:
                    self._catalog_rest_cached = None
                else:
                    # A regional request has no project-scoped endpoint cache
                    # or schema. Reading odps.schema would trigger discovery.
                    cached_ep = (self._resolved_catalog_endpoint if odps.project
                                 else normalize_catalog_endpoint(odps.catalog_endpoint))
                    if cached_ep is not None:
                        # Construct RestClient directly with cached endpoint
                        self._catalog_rest_cached = odps._rest_client_cls(
                            odps.account,
                            cached_ep.rstrip("/"),
                            odps.project,
                            odps.schema if odps.project else None,
                            app_account=odps.app_account,
                            region_name=odps.region_name,
                            namespace=odps.namespace,
                            tag="Catalog",
                            **odps._rest_client_kwargs,
                        )
                    else:
                        # Fall back to pyodps auto-routing
                        self._catalog_rest_cached = odps.catalog_rest
            except Exception:
                self._catalog_rest_cached = None
        return self._catalog_rest_cached

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def catalog_available(self):
        """Whether Catalog API is reachable."""
        return self._catalog_rest is not None and self._tenant_id is not None

    def _catalog_search_seen(self, state, scope_digest, token):
        seen = set()
        cache = self._catalog_cache
        expected_token = _digest(token) if token is not None else None
        while state is not None:
            encoded = cache.get_kv(_SEARCH_PAGE_KEY + state) if cache is not None else None
            if encoded is None or _digest(encoded) != state:
                raise ValidationError("Catalog search continuation state is missing. Restart the same search.")
            page = json.loads(encoded)
            if page["scope"] != scope_digest or (
                expected_token is not None and page["next_token"] != expected_token
            ):
                raise ValidationError("Use the source continuation from the same command and scope.")
            seen.update(page["identities"])
            state = page["previous"]
            expected_token = None
        return seen

    def catalog_search_page(self, keyword, *, project=None, schema=None, limit=20, cursor=None):
        """Read a page from the verified account namespace with no local fallback."""
        keyword = keyword.strip()
        qualifier, separator, term = keyword.partition(":")
        if not separator or qualifier not in ("name", "description"):
            qualifier, term = "name", keyword
        if not term.strip() or "," in term or len(term.encode("utf-8")) > 1024:
            raise ValidationError("Use a non-empty Catalog search term without commas, up to 1024 bytes.")
        if any(ord(char) < 32 for char in term):
            raise ValidationError("Catalog search terms cannot contain control characters.")
        if not 1 <= limit <= 100:
            raise ValidationError("Catalog search page size must be between 1 and 100.")
        if project and not all(char.isascii() and (char.isalnum() or char == "_") for char in project):
            raise ValidationError("The project must be a MaxCompute project identifier.")
        identity, _ = self.whoami_info()
        verified = identity.get("semantic_namespace")
        hint = environment_sts_account_id(getattr(self, "resolved_auth", None))
        if hint is not None:
            account = namespace_id(hint)
            if verified is not None:
                if verified != account:
                    raise ValidationError("MAXCOMPUTE_ACCOUNT_ID conflicts with the account returned by whoami.")
                namespace = account
            else:
                principal = identity.get("principal_id")
                if (identity.get("principal_type") not in {"RAM_USER", "RAM_ROLE"} or not principal
                        or principal in {account, "p4_" + account, "v4_" + account}):
                    raise ValidationError("Cannot use this identity and MAXCOMPUTE_ACCOUNT_ID for catalog search.")
                namespace = account
        else:
            namespace = namespace_id(verified)
        legacy_scope = ["catalog-search", namespace, self.semantic_endpoint(), project, schema, qualifier, term, limit]
        scope = [*legacy_scope, identity.get("principal_id")]
        try:
            token, state = source_continuation(cursor, scope)
        except ValidationError:
            token, state = source_continuation(cursor, legacy_scope)
            if state is not None:
                raise ValidationError("Use the source continuation from the same command and scope.")
        else:
            if token is not None and state is None:
                raise ValidationError("Catalog search continuation state is missing. Restart the same search.")
        scope_digest = _digest(json.dumps(scope, separators=(",", ":")))
        seen = self._catalog_search_seen(state, scope_digest, token)
        filters = ["type=TABLE", f"{qualifier}:{term}"]
        if project:
            filters.append(f"project={project}")
        params = {"query": ",".join(filters), "pageSize": limit, "orderBy": "default"}
        if token is not None:
            params["pageToken"] = token
        response = self._account_catalog_request(
            "POST", f"/api/catalog/v1alpha/namespaces/{namespace}:search",
            params=params, mutation=False,
        )
        entries = response.get("entries", [])
        next_cursor = response.get("nextPageToken")
        if not isinstance(entries, list) or len(entries) > limit or (
            next_cursor not in (None, "") and (not isinstance(next_cursor, str) or len(next_cursor) > 4096
                                               or next_cursor == token or "\x00" in next_cursor)
        ):
            raise SemanticError("CATALOG_INVALID_RESPONSE", "Catalog returned an invalid search page.")
        rows = []
        identities = []
        for entry in entries:
            resource = entry.get("name") if isinstance(entry, dict) else None
            parts = resource.split("/") if isinstance(resource, str) else []
            if parts[:1] == ["namespaces"]:
                if parts[1:2] != [namespace]:
                    raise SemanticError("CATALOG_SCOPE_MISMATCH", "Catalog returned a different namespace.")
                parts = parts[2:]
            if len(parts) == 4 and parts[0::2] == ["projects", "tables"]:
                entry_project, table = parts[1], parts[3]
                entry_schema = None
            elif len(parts) == 6 and parts[0::2] == ["projects", "schemas", "tables"]:
                entry_project, entry_schema, table = parts[1], parts[3], parts[5]
            else:
                raise SemanticError("CATALOG_INVALID_RESPONSE", "Catalog returned an invalid table identity.")
            if not all(parts) or project and entry_project != project:
                raise SemanticError("CATALOG_SCOPE_MISMATCH", "Catalog returned a different table scope.")
            if schema is not None and (entry_schema or "default") != schema:
                continue
            identity_digest = _digest(json.dumps([entry_project, entry_schema, table], separators=(",", ":")))
            if identity_digest in seen:
                continue
            seen.add(identity_digest)
            identities.append(identity_digest)
            rows.append({
                "project": entry_project,
                "schema_name": entry_schema,
                "table_name": table,
                "qualified_name": ".".join(parts[1::2]),
                "resource_name": resource,
                "description": entry.get("description", ""),
            })
        if not next_cursor:
            return rows, None

        cache = self._catalog_cache
        if cache is not None:
            # Store this immutable page once. Retrying a parent cursor or requesting
            # it concurrently cannot change the identities seen by another page.
            page = json.dumps({
                "scope": scope_digest, "next_token": _digest(next_cursor),
                "identities": identities, "previous": state,
            }, separators=(",", ":"))
            state = _digest(page)
            cache.set_kv(_SEARCH_PAGE_KEY + state, page)
        return rows, source_cursor(next_cursor, scope if cache is not None else legacy_scope, state=state)

    def catalog_search_tables(
        self,
        keyword: str,
        *,
        schema: 'str | None' = None,
        project: 'str | None' = None,
        page_size: int = 50,
    ) -> 'list[dict[str, Any]] | None':
        """Search tables via Catalog API server-side full-text search.

        Args:
            keyword: Search term — matched against table name (substring).
            schema: Optional schema to scope the search.
            project: Optional project to scope the search; default = config's
                default_project.
            page_size: Results per page (max 100).

        Returns:
            List of dicts with keys: name, schema, comment, owner.
            Returns None if Catalog API is unavailable (caller should fallback).

        Raises:
            Nothing — exceptions are caught and None is returned to signal
            fallback to the caller.
        """
        catalog_rest = self._catalog_rest
        tenant_id = self._tenant_id
        if catalog_rest is None or tenant_id is None:
            return None

        try:
            base = (catalog_rest.endpoint or "").rstrip("/")
            if not base:
                return None
            url = f"{base}/api/catalog/v1alpha/namespaces/{tenant_id}:search"

            # Build query string per Catalog API spec:
            #   name:{keyword}  — substring match on entity name
            #   type=TABLE      — required filter
            #   project={proj}  — scope to project
            parts = ["type=TABLE"]
            project = project or self.config.default_project
            if project:
                parts.append(f"project={project}")
            if keyword:
                parts.append(f"name:{keyword}")
            query = ",".join(parts)

            params = {
                "query": query,
                "pageSize": str(min(page_size, 100)),
                "orderBy": "default",
            }

            resp = catalog_rest.request(url, "post", params=params, curr_project=project)
            body = resp.text if hasattr(resp, "text") else resp.content.decode("utf-8")
            data = json.loads(body)

            entries = data.get("entries") or []
            matches: list[dict[str, Any]] = []
            for entry in entries:
                if entry is None:
                    continue

                display_name = entry.get("displayName", "")
                full_name = entry.get("name", "")  # projects/X/schemas/Y/tables/Z
                entry_schema = ""
                if full_name:
                    path_parts = full_name.split("/")
                    for i, p in enumerate(path_parts):
                        if p == "schemas" and i + 1 < len(path_parts):
                            entry_schema = path_parts[i + 1]
                            break

                # Filter by schema if requested
                if schema and entry_schema and entry_schema.lower() != schema.lower():
                    continue

                qualified_name = (
                    f"{entry_schema}.{display_name}" if entry_schema else display_name
                )
                matches.append({
                    # Canonical Agent-facing table identity.
                    "table_name": display_name,
                    "schema_name": entry_schema or None,
                    "qualified_name": qualified_name,
                    "description": entry.get("description", ""),
                    # Compatibility aliases for existing direct backend users.
                    "name": display_name,
                    "schema": entry_schema,
                    "comment": entry.get("description", ""),
                    "owner": "",
                })

            return matches

        except Exception:
            logger.debug("Catalog API search failed, will fallback to client-side", exc_info=True)
            return None
