"""Signed MaxCompute POP endpoints and response encodings."""

import os

from ...exceptions import ValidationError
from ..openapi import SignedOpenAPI

_DECIMAL_ACTIONS = {"SumBills", "SumDailyBillsByItem", "SumBillsByDate"}


def configured_openapi_endpoint():
    return os.environ.get("MAXCOMPUTE_OPENAPI_ENDPOINT") or os.environ.get("MAXC_OPS_MAXCOMPUTE_ENDPOINT")


class MaxComputePOP(SignedOpenAPI):
    def __init__(self, account, region):
        endpoint = f"maxcompute.{region}.aliyuncs.com"
        configured = configured_openapi_endpoint()
        if configured:
            allowed = {endpoint, f"maxcompute-pre.{region}.aliyuncs.com", f"maxcompute-vpc-pre.{region}.aliyuncs.com"}
            if configured not in allowed:
                raise ValidationError("Select the MaxCompute OpenAPI host for the current connection region.")
            endpoint = configured
        super().__init__(account, region, service="maxcompute", endpoint=endpoint, version="2022-01-04", style="ROA")

    def request(self, action, path, **options):
        return super().request(action, path, decimal_text=action in _DECIMAL_ACTIONS, **options)
