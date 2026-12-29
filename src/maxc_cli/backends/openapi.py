"""Shared Tea signing and response handling for Alibaba Cloud OpenAPI adapters."""

import json
import re

from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    NotFoundError,
    PermissionDeniedError,
    TuningTimeoutError,
    ValidationError,
)
from .enterprise_tls import merged_ca_bundle_path
from .request_context import outbound_http_user_agent

_SQL_AI_TUNING_READS = {"GetSqlAiTuningStats", "GetSqlAiTuningSavingsRanking", "ListSqlAiTuningTopJobs"}


def source_provenance(region, action, request_id=None, *, service, host=None):
    if not isinstance(request_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", request_id):
        request_id = None
    provenance = {"provider": service, "action": action, "requestId": request_id, "region": region}
    if host:
        provenance["host"] = host
    return provenance


class SignedOpenAPI:
    def __init__(self, account, region, *, service, endpoint, version, style):
        self.account = account
        self.region = region
        self.service = service
        self.endpoint = endpoint
        self.version = version
        self.style = style

    def provenance(self, action, request_id=None, *, service):
        return source_provenance(self.region, action, request_id, service=service, host=self.endpoint)

    def request(self, action, path, *, method, query, body, write, binary, request_body_type, decimal_text):
        from alibabacloud_tea_openapi.client import Client
        from alibabacloud_tea_openapi.models import Config, OpenApiRequest, Params
        from alibabacloud_tea_util.models import RuntimeOptions

        account = self.account
        access = getattr(account, "access_id", None)
        secret = getattr(account, "secret_access_key", None)
        token = getattr(account, "sts_token", None)
        if not isinstance(access, str) or not access or not isinstance(secret, str) or not secret:
            raise FeatureUnavailableError("The current identity does not provide credentials for this OpenAPI source.")
        request = OpenApiRequest(query={
            key: str(value).lower() if isinstance(value, bool) else str(value)
            for key, value in (query or {}).items() if value is not None
        }, body=body)
        client = Client(Config(
            access_key_id=access, access_key_secret=secret, security_token=token, endpoint=self.endpoint,
            region_id=self.region, protocol="https", signature_algorithm="ACS3-HMAC-SHA256",
            user_agent=outbound_http_user_agent(),
        ))
        body_type = "binary" if binary else "string" if decimal_text else "json"
        options = Params(
            action=action, version=self.version, protocol="HTTPS", pathname=path, method=method,
            style=self.style,
            auth_type="AK", req_body_type=request_body_type, body_type=body_type,
        )
        # TopConsole can poll a historical SQL query for 180 seconds.
        history = action in _SQL_AI_TUNING_READS
        try:
            result = client.call_api(options, request, RuntimeOptions(
                autoretry=False, max_attempts=1, connect_timeout=10000, read_timeout=200_000 if history else 60_000,
                ca=merged_ca_bundle_path(),
            ))
        except Exception as exc:
            exc = getattr(exc, "last_exception", None) or exc
            status = getattr(exc, "status_code", None)
            code = getattr(exc, "code", "") or ""
            context = {"action": action}
            details = getattr(exc, "data", None)
            if isinstance(details, dict):
                request_id = details.get("RequestId") or details.get("requestId")
                source = self.provenance(action, request_id, service=self.service)
                if source["requestId"]:
                    context["requestId"] = source["requestId"]
            if isinstance(status, int):
                context["httpStatus"] = status
            if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", code):
                context["sourceCode"] = code
            if history:
                from requests.exceptions import Timeout

                if str(status) == "504" or code == "SqlAiTuningStatsTimeout" or isinstance(exc, (Timeout, TimeoutError)):
                    raise TuningTimeoutError(context=context) from exc
            if self.service == "DataWorks":
                context.update(provider=self.service, region=self.region)
                msg = details.get("Message") or details.get("message") if isinstance(details, dict) else None
                if isinstance(msg, str) and not re.search(
                    r"(?i)access.?key|credential|secret|password|signature|token|authorization|bearer|https?://|LTAI", msg
                ):
                    context["sourceMessage"] = " ".join(msg.split())[:512]
                if msg == "ResourceNotAuthorized.Api" or code == "ResourceNotAuthorized.Api":
                    raise PermissionDeniedError(f"DataWorks denied access to {action}.", context=context) from exc
            if str(status) in {"401", "403"} or code in {"Forbidden", "NoPermission", "AccessDenied", "Unauthorized"}:
                verb = "modify" if write else "read"
                raise PermissionDeniedError(f"The current identity cannot {verb} the requested resource.", context=context) from exc
            if str(status) == "404":
                if action in _SQL_AI_TUNING_READS and code == "OBJECT_NOT_EXIST" and isinstance(details, dict):
                    message = details.get("Message") or details.get("message")
                    if message == "Tenant feature switch does not exist":
                        raise FeatureUnavailableError(
                            "SQL AI Tuning is not enabled for the current MaxCompute tenant.",
                            suggestion="Ask your MaxCompute tenant administrator to check the switch with "
                                       "maxc tenant settings get sql-ai-tuning, enable it, and configure "
                                       "the projects to tune in MaxAgent, then retry.",
                            context={**context, "feature": "AI_TUNNING", "reason": "tenant_feature_switch_missing"},
                        ) from exc
                raise NotFoundError("The requested source resource was not found.", context=context) from exc
            if str(status) == "400" and action in {"CreateQuotaPlan", "UpdateQuotaPlan"} and code == "QUOTA_PLAN_DUPLICATE":
                raise ValidationError(
                    "OpenAPI rejected the Quota plan: QUOTA_PLAN_DUPLICATE.",
                    suggestion="Use quota plan list to check existing names and allocations before submitting changes.",
                    context=context,
                ) from exc
            if not write and str(status) == "400" and (
                code in ("QUOTA_PLAN_SCHEMA_INVALID", "QUOTA_UNKNOWN_NICKNAME")
                or (action == "GetQuotaSchedule" and code == "ILLEGAL_REQUEST")
            ):
                raise ValidationError(f"OpenAPI rejected the Quota request: {code}.", context=context) from exc
            message = getattr(exc, "message", "")
            if str(status) == "400" and code == "ILLEGAL_ARGUMENT" and isinstance(message, str):
                if action == "GetAutoMvDetail" and "cannot find auto mv, name:" in message.lower():
                    raise NotFoundError(
                        "The requested automatic materialized view was not found.",
                        suggestion="Check the project, schema and name with maxc optimize materialized-view auto list "
                                   "--view project --project PROJECT --from YYYY-MM-DD --to YYYY-MM-DD.",
                        context=context,
                    ) from exc
                if action == "ListJobMetric":
                    lag = re.search(r"\brecent (1|24) hours data is not ready\.", message)
                    if lag:
                        raise FeatureUnavailableError(
                            "The source has not aggregated job metrics for the requested window yet.",
                            suggestion="Query an earlier completed interval, or check again after aggregation.",
                            context={**context, "aggregationPeriodHours": int(lag[1])},
                        ) from exc
                if action == "QueryQuotaMetric" and "cannot find quota, nickname:" in message:
                    raise FeatureUnavailableError(
                        "The historical metrics source could not resolve the requested Quota.",
                        context=context,
                    ) from exc
            message = (
                "Change outcome is unverified; read back before any further action." if write
                else "The OpenAPI endpoint did not return a usable response."
            )
            raise BackendConnectionError(message, context=context) from exc
        if binary and isinstance(result, dict):
            return result
        payload = result.get("body") if isinstance(result, dict) else None
        if decimal_text and isinstance(payload, (bytes, str)):
            try:
                payload = json.loads(payload, parse_float=str)
            except ValueError as exc:
                raise BackendConnectionError("The billing source returned malformed JSON.") from exc
        request_id = (payload.get("requestId") or payload.get("RequestId")) if isinstance(payload, dict) else None
        if not request_id and isinstance(result, dict):
            headers = {key.lower(): value for key, value in (result.get("headers") or {}).items()}
            request_id = self.provenance(action, headers.get("x-acs-request-id"), service=self.service)["requestId"]
        if history and isinstance(payload, dict) and (
            payload.get("errorCode") == "SqlAiTuningStatsTimeout" or str(payload.get("httpCode")) == "504"
        ):
            context = self.provenance(action, request_id, service=self.service)
            if payload.get("errorCode") == "SqlAiTuningStatsTimeout":
                context["sourceCode"] = payload["errorCode"]
            if str(payload.get("httpCode")) == "504":
                context["httpStatus"] = 504
            raise TuningTimeoutError(context=context)
        self._validate_response(action, payload, request_id)
        if request_id and not payload.get("requestId"):
            payload = {**payload, "requestId": request_id}
        if write:
            code = payload.get("errorCode")
            status = payload.get("httpCode")
            if code or (type(status) is int and not 200 <= status < 300) or payload.get("data") is False:
                source = self.provenance(action, payload.get("requestId"), service="MaxCompute")
                if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", code):
                    source["sourceCode"] = code
                if type(status) is int:
                    source["httpStatus"] = status
                raise BackendConnectionError("OpenAPI rejected the requested change.", context=source)
        return payload

    def _validate_response(self, action, payload, request_id):
        if not isinstance(payload, dict) or payload.get("Success") is False or (
            payload.get("isSuccess") is False or payload.get("success") is False
        ):
            origin = self.provenance(action, request_id, service=self.service)
            code = payload.get("errorCode") if isinstance(payload, dict) else None
            if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", code):
                origin["sourceCode"] = code
            raise BackendConnectionError(
                "The OpenAPI endpoint rejected the request or returned an invalid response.", context=origin,
            )
