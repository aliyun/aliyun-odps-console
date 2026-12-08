"""Read and set boolean configuration for the authenticated MaxCompute tenant."""

from ..exceptions import BackendConnectionError, MaxCError, ValidationError
from .operation_sources import OperationSources

_GENERAL_KEYS = (
    "namespaceSchema", "openStorage", "httpAccess", "internetEndpointAccess",
    "isKpAccess", "xcopyEnable", "searchCheckPermissions", "storageTierPrivilege",
)
_TUNING_KEY = "sql-ai-tuning"
_TUNING_FEATURE = "AI_TUNNING"
_GENERAL_PATH = "/api/v1/tenants/settings"
_FEATURE_PATH = "/api/v1/maxagent/tenantFeatureSwitch"

TENANT_SETTING_KEYS = (*_GENERAL_KEYS, _TUNING_KEY)
EXPOSURE_ACKNOWLEDGEMENTS = {
    "internetEndpointAccess": "acknowledge_public_exposure_risk",
    "httpAccess": "acknowledge_insecure_http_risk",
}


def _row(enabled, source):
    state = "unconfigured" if enabled is None else "enabled" if enabled else "disabled"
    return {"state": state, "enabled": enabled, "source": source}


def _read_general(api):
    values, source = api.maxcompute("GetTenantSetting", _GENERAL_PATH)
    if any(type(values[key]) is not bool for key in _GENERAL_KEYS if key in values):
        raise BackendConnectionError("The source returned a non-boolean tenant setting.", context=source)
    return {key: _row(values[key], source) for key in _GENERAL_KEYS if key in values}, source


def _read_tuning(api):
    action = "ListTenantFeatureSwitch"
    reply = api.read(action, _FEATURE_PATH, query={"featureCode": _TUNING_FEATURE})
    source = api.provenance(action, reply.get("requestId"), service="MaxCompute")
    records = reply.get("data")
    if not isinstance(records, list) or len(records) > 1:
        raise BackendConnectionError("The source returned an invalid tenant feature list.", context=source)
    if not records:
        return _row(None, source)
    record = records[0]
    if (not isinstance(record, dict) or record.get("featureCode") != _TUNING_FEATURE
            or type(record.get("enabled")) is not bool):
        raise BackendConnectionError("The source returned an invalid SQL AI Tuning switch.", context=source)
    return _row(record["enabled"], source)


def _read_one(api, key):
    if key == _TUNING_KEY:
        return _read_tuning(api)
    rows, source = _read_general(api)
    if key not in rows:
        raise BackendConnectionError("The source did not report the requested tenant setting.", context=source)
    return rows[key]


def read_tenant_settings(backend, key=None):
    api = OperationSources(backend)
    if key is not None:
        return {"settings": {key: _read_one(api, key)}}
    rows, _ = _read_general(api)
    return {"settings": {**rows, _TUNING_KEY: _read_tuning(api)}}


def set_tenant_setting(backend, key, enabled, *, acknowledge_exposure=False):
    if key not in TENANT_SETTING_KEYS or type(enabled) is not bool:
        raise ValidationError("Specify a supported tenant setting and a boolean value.")
    if enabled and key in EXPOSURE_ACKNOWLEDGEMENTS and not acknowledge_exposure:
        flag = EXPOSURE_ACKNOWLEDGEMENTS[key].replace("_", "-")
        raise ValidationError(f"Explicitly acknowledge the exposure change with --{flag}.")

    api = OperationSources(backend)
    previous = _read_one(api, key)
    if previous["enabled"] == enabled:
        return {"key": key, **previous, "changed": False, "verification": "read_back"}
    if key == _TUNING_KEY:
        create = previous["enabled"] is None
        action = "CreateTenantFeatureSwitch" if create else "UpdateTenantFeatureSwitch"
        reply = api._request(action, _FEATURE_PATH, method="POST" if create else "PUT",
                             body={"featureCode": _TUNING_FEATURE, "enabled": enabled}, write=True)
    else:
        action = "UpdateTenantSetting"
        reply = api._request(action, f"{_GENERAL_PATH}/{key}", method="POST",
                             query={"isOpen": enabled}, write=True)
    source = api.provenance(action, reply.get("requestId"), service="MaxCompute")

    try:
        current = _read_one(api, key)
    except MaxCError as exc:
        raise BackendConnectionError(
            "The tenant setting write returned but readback failed.",
            context={**source, "readback": exc.context or {"code": exc.error_code}},
        ) from exc
    if current["enabled"] != enabled:
        raise BackendConnectionError("The source did not read back the requested tenant setting value.",
                                     context={**source, "readback": current})
    return {"key": key, **current, "changed": True, "writeSource": source, "verification": "read_back"}
