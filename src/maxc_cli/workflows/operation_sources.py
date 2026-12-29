"""Choose the FE, Tunnel or signed source for a resolved operation."""

import json
import re
from contextlib import closing

from ..backends.bss import BSSOpenAPI
from ..backends.fe.resources import FE, NATIVE_READS, native_read
from ..backends.openapi import source_provenance
from ..backends.pop.client import MaxComputePOP
from ..backends.tunnel.preview import TUNNEL, read_preview
from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    NotFoundError,
    ValidationError,
)

_LOGVIEW_LIMIT = 4 * 1024 * 1024


def _queueing_evidence(doc, project, instance, region):
    """Project only queue facts bound to this archive, never raw SDK properties."""
    def unwrap(value):
        # Java's JSON tree can wrap scalar values and object members.
        while isinstance(value, dict) and len(value) == 1 and ("value" in value or "members" in value):
            value = next(iter(value.values()))
        return value

    basic = doc.get("basicModel")
    extra = doc.get("extraInfoModel")
    if not isinstance(basic, dict) or not isinstance(extra, dict):
        return None
    if (basic.get("projectName") != project or basic.get("id", basic.get("instanceId")) != instance
            or basic.get("instanceId", instance) != instance or basic.get("regionId", region) != region):
        return None
    queue = unwrap(extra.get("queueingInfo"))
    props = unwrap(queue.get("properties")) if isinstance(queue, dict) else None
    if not isinstance(props, dict):
        return None
    for key, expected in (("projectName", project), ("instanceId", instance), ("regionId", region)):
        if key in props and unwrap(props[key]) != expected:
            return None
    fields = {}
    for key in ("taskStartTime", "fuxiFirstResAssignTime", "queueLength", "waitPos"):
        value = unwrap(props.get(key))
        if (type(value) is int and 0 <= value < 2**63) or (isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value)):
            fields[key] = value
    return {"source": "extraInfoModel.queueingInfo.properties", **fields} if fields else None


class OperationSources:
    def __init__(self, backend):
        self.backend = backend
        self.region = backend.settings.get("region_name")
        self.internal = getattr(getattr(backend, "config", None), "mode", "public") == "internal"

    def _require_region(self):
        # An internal deployment selects its own host and has no region to validate.
        if self.internal:
            return
        if not self.region or not re.fullmatch(r"[a-z][a-z0-9-]{1,62}", self.region):
            raise FeatureUnavailableError(
                "Configure the current MaxCompute connection region.",
                suggestion="Set auth.region_name or default_region in the selected MaxC config.",
            )

    @staticmethod
    def native_read_source(action, path):
        # Object grants use the FE security command even for the virtual catalog.
        if action == "GetRoleAclOnObject":
            return FE
        parts = path.split("/", 5)
        if action not in NATIVE_READS or (len(parts) > 4 and parts[4].upper() == "SYSTEM_CATALOG"):
            return None
        return TUNNEL if action == "PreviewTable" else FE

    def read(self, action, path, *, method="GET", query=None, body=None, service="maxcompute"):
        provider = self.native_read_source(action, path) if service == "maxcompute" else None
        # The native FE description does not expose the control-plane sections.
        if action == "GetProject" and query and query.get("verbose") == "true":
            provider = None
        if provider == TUNNEL:
            return {**read_preview(self.backend.client, path, query or {}), "_provider": TUNNEL}
        if provider == FE:
            return {**native_read(self.backend, action, path, query or {}, body), "_provider": FE}
        result = self._request(action, path, method=method, query=query, body=body, service=service)
        if "_provider" in result:
            return {key: value for key, value in result.items() if key != "_provider"}
        return result

    def request_storage_estimate(self, action, path, query):
        # This GET can create a project task. Apply write timeout and retry policy.
        return self._request(action, path, query=query, write=True)

    def trigger_sql_diagnosis(self, project, instance):
        action = "TriggerSQLJobDiagnosis"
        response = self._request(action, "/api/v1/jobinsight/sql", method="POST", write=True,
                                 query={"projectName": project, "instanceId": instance, "region": self.region})
        return response.get("data"), self.provenance(action, response.get("requestId"), service="MaxCompute")

    def enable_project_schema(self, project):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", project):
            raise ValidationError("Use an exact ODPS project name, without qualifiers.")
        action = "UpdateProjectModelTier"
        envelope = self._request(action, f"/api/v1/projects/{project}/modelTier", method="PUT", write=True)
        if envelope.get("data") != "success":
            raise BackendConnectionError("Project upgrade outcome is unverified; read back before any further action.",
                                         context={"action": action})
        return self.provenance(action, envelope.get("requestId"), service="MaxCompute")

    def save_logview(self, project, instance):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", project or "") or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", instance or ""
        ):
            raise ValidationError("Use an exact project name and original instance ID.")
        action = "SaveLogview"
        reply = self._request(action, f"/api/v1/inner/logview/project/{project}/instance/{instance}/save",
                              binary=True)
        headers = {key.lower(): value for key, value in (reply.get("headers") or {}).items()}
        source = self.provenance(action, headers.get("x-acs-request-id"), service="MaxCompute")
        value = reply.get("body")
        if isinstance(value, bytes):
            raw = value
        elif hasattr(value, "read") and hasattr(value, "close"):
            try:
                with closing(value):
                    raw = value.read(_LOGVIEW_LIMIT + 1)
            except OSError as exc:
                raise BackendConnectionError("The LogView attachment did not finish downloading.", context=source) from exc
        else:
            raw = b""
        if (not isinstance(raw, bytes) or not 0 < len(raw) <= _LOGVIEW_LIMIT or
                reply.get("statusCode") != 200 or
                not str(headers.get("content-disposition", "")).lower().startswith("attachment") or
                str(headers.get("content-type", "")).lower().split(";")[0].strip() != "application/octet-stream"):
            raise BackendConnectionError("The source did not return a bounded LogView attachment.", context=source)
        try:
            doc = json.loads(raw)
        except (ValueError, RecursionError) as exc:
            raise BackendConnectionError("The LogView attachment is not valid JSON.", context=source) from exc
        if (not isinstance(doc, dict) or not {"version", "basicModel"} <= doc.keys() or
                {"errorCode", "errorMsg", "code"} & doc.keys() or json.dumps(instance).encode() not in raw):
            raise BackendConnectionError("The LogView attachment did not match the requested instance.", context=source)
        return raw, source, _queueing_evidence(doc, project, instance, self.region)

    def _request(self, action, path, *, method="GET", query=None, body=None, service="maxcompute",
                 write=False, binary=False, request_body_type="json"):
        self._require_region()
        adapter = {"maxcompute": MaxComputePOP, "bss": BSSOpenAPI}[service]
        return adapter(self.backend.client.account, self.region).request(
            action, path, method=method, query=query, body=body, write=write, binary=binary,
            request_body_type=request_body_type,
        )

    def maxcompute(self, action, path, *, not_found_if_empty=False, **options):
        envelope = self.read(action, path, **options)
        data = envelope.get("data")
        origin = self.provenance(action, envelope.get("requestId"), service=envelope.get("_provider", "MaxCompute"))
        if action == "GetQuotaSchedule" and isinstance(data, list):
            data = {"schedules": data}
        if data is None and not_found_if_empty:
            raise NotFoundError("The source has no record for the exact job.", context=origin)
        if not isinstance(data, dict):
            raise BackendConnectionError("The MaxCompute source returned an invalid data object.", context=origin)
        return data, origin

    def provenance(self, action, request_id=None, *, service):
        return source_provenance(self.region, action, request_id, service=service)
