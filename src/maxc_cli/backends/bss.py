"""Business Support System billing adapter."""

from .openapi import SignedOpenAPI


class BSSOpenAPI(SignedOpenAPI):
    def __init__(self, account, region):
        super().__init__(account, region, service="bss", endpoint="business.aliyuncs.com", version="2017-12-14", style="RPC")

    def request(self, action, path, **options):
        return super().request(action, path, decimal_text=True, **options)
