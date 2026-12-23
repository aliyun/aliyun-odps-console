"""Project namespace hints. Schema visibility still comes from the live API."""

from hashlib import sha256

from ...exceptions import TwoTierNamespaceError

SCHEMA_PROPERTY = "odps.schema.model.enabled"


def _project_prefix(project):
    # Enabling schemas changes the project for all cached identities.
    return "namespace:v1:" + sha256(project.lower().encode()).hexdigest() + ":"


def _cache_key(backend, project):
    auth = getattr(backend, "resolved_auth", None)
    if not getattr(auth, "access_id", None) or not getattr(auth, "endpoint", None):
        # A proxy or external provider may switch principals between commands.
        return None
    identity = f"{auth.endpoint}\0{auth.access_id}"
    return _project_prefix(project) + sha256(identity.encode()).hexdigest()


def invalidate_namespace(backend, project):
    try:
        backend._cache.delete_kv_prefix(_project_prefix(project))
    except Exception:
        # The local cache is optional and must not mask the upgrade result.
        pass


def remember_namespace(backend, project, model):
    key = _cache_key(backend, project)
    if key:
        try:
            backend._cache.set_kv(key, model)
        except Exception:
            pass  # A read-only or unavailable cache must not break discovery.


def namespace_model(backend, project):
    key = _cache_key(backend, project)
    if key:
        try:
            cached = backend._cache.get_kv(key, max_age_hours=1)
        except Exception:
            cached = None
        if cached in ("2-tier", "3-tier"):
            return cached

    try:
        value = backend.client.get_project(project).get_property(SCHEMA_PROPERTY, None)
    except Exception:
        # Older services and restricted accounts can still list schemas.
        return None
    model = {"true": "3-tier", "false": "2-tier"}.get(str(value).strip().lower())
    if model:
        remember_namespace(backend, project, model)
    return model


def two_tier_error(project):
    return TwoTierNamespaceError(
        f"Project '{project}' does not use the 3-tier "
        "namespace model, so it has no schemas.",
        suggestion=(
            "Use `maxc meta list-tables` instead. Schemas only "
            "exist on projects with 3-tier mode enabled."
        ),
    )
