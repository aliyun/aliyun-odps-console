"""Signed MaxCompute POP endpoints and response encodings."""

import os

from ...exceptions import FeatureUnavailableError
from ..endpoints import validated_host
from ..openapi import SignedOpenAPI

_DECIMAL_ACTIONS = {"SumBills", "SumDailyBillsByItem", "SumBillsByDate"}


def configured_openapi_endpoint():
    return os.environ.get("MAXCOMPUTE_OPENAPI_ENDPOINT") or os.environ.get("MAXC_OPS_MAXCOMPUTE_ENDPOINT")


def resolved_endpoint(region):
    """The operator's host when configured, otherwise the regional public host."""
    configured = configured_openapi_endpoint()
    if configured:
        return validated_host(configured, "MaxCompute OpenAPI")
    if not region:
        raise FeatureUnavailableError(
            "No MaxCompute OpenAPI endpoint is configured for this connection.",
            suggestion="Set MAXCOMPUTE_OPENAPI_ENDPOINT to the deployment's OpenAPI endpoint (hostname and optional port).",
        )
    return f"maxcompute.{region}.aliyuncs.com"


class MaxComputePOP(SignedOpenAPI):
    def __init__(self, account, region):
        super().__init__(account, region, service="maxcompute", endpoint=resolved_endpoint(region),
                         version="2022-01-04", style="ROA")

    def request(self, action, path, **options):
        return super().request(action, path, decimal_text=action in _DECIMAL_ACTIONS, **options)
