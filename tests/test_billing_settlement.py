from unittest.mock import Mock

import pytest

from maxc_cli.exceptions import PermissionDeniedError, ValidationError
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit

REQUEST = {"kind": "settlement", "billingCycle": "2026-11", "recordId": "target", "page": {"limit": 3}}
ENTRY = {"RecordID": "target", "OwnerID": "123456", "PipCode": "odps", "Currency": "CNY",
         "PretaxGrossAmount": 0}


def page(request_id, rows, token=None):
    return {"RequestId": request_id,
            "Data": {"BillingCycle": "2026-11", "Items": {"Item": rows}, "NextToken": token}}


@pytest.fixture
def lookup(monkeypatch):
    app = OperationWorkflows()
    app.semantic_namespace = lambda: "123456"
    api = Mock()
    api.provenance.side_effect = lambda action, request_id, **_: {"action": action, "requestId": request_id}
    monkeypatch.setenv("MAXC_BSS_PIP_CODE", "odps")
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda _: api)
    return lambda request=REQUEST: app.read_ops("billing_actual_query", request), api


def test_exact_billing_hit_keeps_the_old_source_and_cursor(lookup):
    read, api = lookup
    api.read.side_effect = [page("exact", [ENTRY], "exact-next"), page("exact-continuation", [ENTRY])]
    result = read()
    assert result["provenance"]["requestId"] == "exact"
    assert result["entries"][0]["recordId"] == "target"
    assert api.read.call_count == 1
    read({**REQUEST, "page": {"limit": 3, "cursor": result["nextCursor"]}})
    assert api.read.call_args.kwargs["query"]["NextToken"] == "exact-next"
    assert api.read.call_args.kwargs["query"]["RecordID"] == "target"


def test_settlement_empty_exact_lookup_resumes_product_page_with_same_scope(lookup):
    read, api = lookup
    api.read.side_effect = [
        page("exact-miss", []),
        page("scoped-first", [{**ENTRY, "OwnerID": "999999"}, {**ENTRY, "PipCode": "other"},
                              {**ENTRY, "OwnerID": None}], "list-next"),
        page("scoped-second", [{**ENTRY, "RecordID": "other"}, ENTRY]),
    ]
    first = read()
    assert first["entries"] == []
    assert first["provenance"]["requestId"] == "scoped-first"
    assert api.read.call_args.kwargs["query"] == {
        "BillOwnerId": "123456", "ProductCode": "odps", "BillingCycle": "2026-11",
        "IsHideZeroCharge": False, "MaxResults": 3, "NextToken": None,
    }
    next_page = {"limit": 3, "cursor": first["nextCursor"]}
    with pytest.raises(ValidationError):
        read({**REQUEST, "recordId": "other", "page": next_page})
    assert api.read.call_count == 2
    result = read({**REQUEST, "page": next_page})
    assert api.read.call_count == 3
    assert api.read.call_args.kwargs["query"]["NextToken"] == "list-next"
    assert [row["recordId"] for row in result["entries"]] == ["target"]
    assert result["entries"][0]["amounts"]["original"] == "0"
    assert result["nextCursor"] is None
    assert result["provenance"]["requestId"] == "scoped-second"


def test_settlement_source_permission_error_does_not_fall_back(lookup):
    read, api = lookup
    api.read.side_effect = PermissionDeniedError("source rejected the request")
    with pytest.raises(PermissionDeniedError):
        read()
    assert api.read.call_count == 1
