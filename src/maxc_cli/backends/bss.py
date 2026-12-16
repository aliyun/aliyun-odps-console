"""Business Support System billing adapter."""

import os

from .endpoints import validated_host
from .openapi import SignedOpenAPI


def configured_bss_endpoint():
    return os.environ.get("MAXCOMPUTE_BSS_ENDPOINT") or os.environ.get("MAXC_OPS_BSS_ENDPOINT")


def resolved_endpoint():
    """The operator's host when configured, otherwise the public BSS host."""
    configured = configured_bss_endpoint()
    if configured:
        return validated_host(configured, "BSS OpenAPI")
    return "business.aliyuncs.com"


class BSSOpenAPI(SignedOpenAPI):
    def __init__(self, account, region):
        super().__init__(account, region, service="bss", endpoint=resolved_endpoint(),
                         version="2017-12-14", style="RPC")

    def request(self, action, path, **options):
        return super().request(action, path, decimal_text=True, **options)
