"""Regression tests for SQL-free two-tier discovery across CLI invocations."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from odps.errors import InvalidParameter, NoPermission, ODPSError

from maxc_cli.backends.fe.meta import MetaMixin
from maxc_cli.backends.fe.namespace import SCHEMA_PROPERTY
from maxc_cli.bootstrap import OdpsBackend
from maxc_cli.exceptions import MaxCError, PermissionDeniedError, TwoTierNamespaceError
from maxc_cli.state.cache import LocalCache


def backend(tmp_path, value="false", identity="one", endpoint="https://example.invalid"):
    api = MetaMixin()
    api.project = "p"
    api._cache = LocalCache(tmp_path)
    api.resolved_auth = SimpleNamespace(access_id=identity, endpoint=endpoint)
    api.client = Mock()
    api.client.get_project.return_value.get_property.return_value = value
    api.client.list_schemas.return_value = [SimpleNamespace(name="default")]
    return api


def test_two_tier_skips_sql_across_invocations(tmp_path):
    for cold in (True, False):
        api = backend(tmp_path)
        with pytest.raises(TwoTierNamespaceError):
            api.list_schemas(project="other")
        api.client.list_schemas.assert_not_called()
        if cold:
            api.client.get_project.assert_called_once_with("other")
            api.client.get_project.return_value.get_property.assert_called_once_with(SCHEMA_PROPERTY, None)
        else:
            api.client.get_project.assert_not_called()


def test_three_tier_rechecks_visibility_and_isolates_cached_models(tmp_path):
    with pytest.raises(TwoTierNamespaceError):
        backend(tmp_path).list_schemas()
    for args, project in [({"identity": "two"}, "p"), ({"endpoint": "https://other.invalid"}, "p"),
                          ({"identity": None}, "p"), ({}, "other")]:
        api = backend(tmp_path, "true", **args)
        assert api.list_schemas(project=project) == [{"name": "default"}]
        api.client.get_project.assert_called_once_with(project)
    api = backend(tmp_path, identity="two")
    api.client.list_schemas.side_effect = NoPermission("denied")
    with pytest.raises(PermissionDeniedError):
        api.list_schemas()
    api.client.get_project.assert_not_called()


@pytest.mark.parametrize("value", [None, "", "unknown", "0"])
def test_unknown_property_preserves_legacy_list(tmp_path, value):
    api = backend(tmp_path, value)
    assert api.list_schemas() == [{"name": "default"}]
    api.client.list_schemas.assert_called_once_with(project="p")


@pytest.mark.parametrize("error", [NoPermission("denied"), TimeoutError(), InvalidParameter("400"),
                                   ODPSError("unrelated", code="ODPS-0110061")])
def test_failed_requests_are_not_two_tier_evidence(tmp_path, error):
    api = backend(tmp_path)
    api.client.get_project.side_effect = NoPermission("unavailable")
    api.client.list_schemas.side_effect = error
    with pytest.raises(MaxCError) as raised:
        api.list_schemas()
    assert not isinstance(raised.value, TwoTierNamespaceError)
    assert backend(tmp_path, "true").list_schemas() == [{"name": "default"}]


def test_legacy_two_tier_error_is_remembered(tmp_path):
    api = backend(tmp_path, None)
    api.client.list_schemas.side_effect = ODPSError(
        "Invalid database operations on two-tier model", code="ODPS-0110061"
    )
    with pytest.raises(TwoTierNamespaceError):
        api.list_schemas()
    again = backend(tmp_path)
    with pytest.raises(TwoTierNamespaceError):
        again.list_schemas()
    again.client.get_project.assert_not_called()
    again.client.list_schemas.assert_not_called()


def test_expiry_and_optional_cache(tmp_path):
    api = backend(tmp_path, "true")
    api._cache = Mock()
    api._cache.get_kv.return_value = None
    api._cache.set_kv.side_effect = OSError()
    assert api.list_schemas()
    assert api._cache.get_kv.call_args.kwargs == {"max_age_hours": 1}
    api._cache.get_kv.side_effect = OSError()
    assert api.list_schemas()


@pytest.mark.parametrize("current", ["true", "false"])
def test_enable_schema_evicts_all_identities(tmp_path, monkeypatch, current):
    api = backend(tmp_path)
    with pytest.raises(TwoTierNamespaceError):
        api.list_schemas()
    monkeypatch.setattr("maxc_cli.bootstrap.project_operation", Mock(return_value={"value": current}))
    monkeypatch.setattr("maxc_cli.bootstrap.OperationSources", Mock())
    OdpsBackend.native_project(backend(tmp_path, identity="two"), "meta.project.enable-schema",
                               "p", confirm_project="p")
    assert backend(tmp_path, "true").list_schemas() == [{"name": "default"}]


def test_uncertain_upgrade_invalidates_concurrent_hint(tmp_path, monkeypatch):
    def upgrade(project):
        with pytest.raises(TwoTierNamespaceError):
            backend(tmp_path).list_schemas(project=project)
        raise TimeoutError()

    monkeypatch.setattr("maxc_cli.bootstrap.project_operation", Mock(return_value={"value": "false"}))
    monkeypatch.setattr("maxc_cli.bootstrap.OperationSources", lambda _: SimpleNamespace(enable_project_schema=upgrade))
    with pytest.raises(TimeoutError):
        OdpsBackend.native_project(backend(tmp_path), "meta.project.enable-schema", "p", confirm_project="p")
    assert backend(tmp_path, "true").list_schemas() == [{"name": "default"}]
