"""Operator endpoint overrides for the signed OpenAPI and MCP sources."""

import pytest

from maxc_cli.backends.bss import BSSOpenAPI
from maxc_cli.backends.bss import resolved_endpoint as bss_endpoint
from maxc_cli.backends.maxagent_mcp import configured_endpoint, resolve_endpoint
from maxc_cli.backends.pop.client import MaxComputePOP
from maxc_cli.backends.pop.client import resolved_endpoint as pop_endpoint
from maxc_cli.exceptions import ValidationError

_ENDPOINT_ENVS = (
    "MAXCOMPUTE_OPENAPI_ENDPOINT",
    "MAXC_OPS_MAXCOMPUTE_ENDPOINT",
    "MAXCOMPUTE_BSS_ENDPOINT",
    "MAXC_OPS_BSS_ENDPOINT",
    "MAXC_MCP_ENDPOINT",
)


@pytest.fixture(autouse=True)
def clear_endpoint_env(monkeypatch):
    for name in _ENDPOINT_ENVS:
        monkeypatch.delenv(name, raising=False)


def test_pop_defaults_to_the_regional_public_host():
    assert pop_endpoint("cn-hangzhou") == "maxcompute.cn-hangzhou.aliyuncs.com"
    assert MaxComputePOP(object(), "cn-hangzhou").endpoint == "maxcompute.cn-hangzhou.aliyuncs.com"


@pytest.mark.parametrize("env", ("MAXCOMPUTE_OPENAPI_ENDPOINT", "MAXC_OPS_MAXCOMPUTE_ENDPOINT"))
@pytest.mark.parametrize("host", (
    "maxcompute-staging.example.invalid",
    "maxcompute.edge.example.invalid",
    "pop-internal",
    "192.0.2.7:8443",
))
def test_pop_accepts_any_bare_host(monkeypatch, env, host):
    monkeypatch.setenv(env, host)
    assert pop_endpoint("cn-hangzhou") == host
    assert MaxComputePOP(object(), "cn-hangzhou").endpoint == host


@pytest.mark.parametrize("host", (
    "   ",
    "https://maxcompute.cn-hangzhou.aliyuncs.com",
    "maxcompute.cn-hangzhou.aliyuncs.com/api",
    "user:secret@maxcompute.cn-hangzhou.aliyuncs.com",
    "maxcompute.cn-hangzhou.aliyuncs.com:0",
    "maxcompute.cn-hangzhou.aliyuncs.com:70000",
    "maxcompute .aliyuncs.com",
))
def test_pop_rejects_urls_paths_and_credentials(monkeypatch, host):
    monkeypatch.setenv("MAXCOMPUTE_OPENAPI_ENDPOINT", host)
    with pytest.raises(ValidationError):
        pop_endpoint("cn-hangzhou")


def test_pop_treats_an_empty_override_as_unset(monkeypatch):
    monkeypatch.setenv("MAXCOMPUTE_OPENAPI_ENDPOINT", "")
    assert pop_endpoint("cn-hangzhou") == "maxcompute.cn-hangzhou.aliyuncs.com"


def test_bss_defaults_to_the_public_host():
    assert bss_endpoint() == "business.aliyuncs.com"
    assert BSSOpenAPI(object(), "cn-hangzhou").endpoint == "business.aliyuncs.com"


@pytest.mark.parametrize("env", ("MAXCOMPUTE_BSS_ENDPOINT", "MAXC_OPS_BSS_ENDPOINT"))
def test_bss_accepts_an_operator_host(monkeypatch, env):
    monkeypatch.setenv(env, "bss.edge.example.invalid")
    assert BSSOpenAPI(object(), "cn-hangzhou").endpoint == "bss.edge.example.invalid"


def test_bss_rejects_a_url(monkeypatch):
    monkeypatch.setenv("MAXCOMPUTE_BSS_ENDPOINT", "https://business.aliyuncs.com")
    with pytest.raises(ValidationError):
        BSSOpenAPI(object(), "cn-hangzhou")


def test_mcp_defaults_to_the_public_endpoint():
    assert resolve_endpoint("cn-shanghai") == "https://mcp.cn-shanghai.maxcompute.aliyun.com/mcp"
    assert configured_endpoint() is None


def test_mcp_environment_override_wins_over_config(monkeypatch):
    monkeypatch.setenv("MAXC_MCP_ENDPOINT", "https://mcp.edge.example.invalid/mcp")
    assert resolve_endpoint("cn-shanghai", "https://mcp.example.com/mcp") == "https://mcp.edge.example.invalid/mcp"


def test_mcp_validates_the_configured_endpoint():
    assert resolve_endpoint("cn-shanghai", "https://mcp.example.com/mcp") == "https://mcp.example.com/mcp"
    with pytest.raises(ValidationError):
        resolve_endpoint("cn-shanghai", "http://mcp.example.com/mcp")
    with pytest.raises(ValidationError):
        resolve_endpoint("cn-shanghai", "https://user:secret@mcp.example.com/mcp")


@pytest.mark.parametrize("url", (
    "http://mcp.edge.example.invalid/mcp",
    "https://user:secret@mcp.edge.example.invalid/mcp",
    "https://mcp.edge.example.invalid/mcp?token=abc",
))
def test_mcp_rejects_plaintext_and_embedded_credentials(monkeypatch, url):
    monkeypatch.setenv("MAXC_MCP_ENDPOINT", url)
    with pytest.raises(ValidationError):
        configured_endpoint()


def test_signed_provenance_reports_the_host():
    provenance = MaxComputePOP(object(), "cn-hangzhou").provenance("ListJobs", "req-1", service="MaxCompute")
    assert provenance["host"] == "maxcompute.cn-hangzhou.aliyuncs.com"
    assert provenance["requestId"] == "req-1"
