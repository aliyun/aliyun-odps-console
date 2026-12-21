import json
from io import StringIO
from unittest.mock import Mock

from maxc_cli.cli import build_parser
from maxc_cli.contracts.resource_writes import OPS_WRITES
from maxc_cli.models import Envelope
from maxc_cli.workflows.operation_writes import _request_parts


def test_batch_create_initializes_elastic_capacity_without_resetting_existing_children():
    args = build_parser().parse_args([
        "quota", "sub-quota", "batch-update", "--quota", "pool",
        "--create", "new", "FUXI_OFFLINE", "0", "1",
        "--update", "active", "FUXI_OFFLINE", "1", "2",
        "--delete", "old", "--allow-write", "--json",
    ])
    app = Mock()
    app.ops_write.return_value = Envelope(command=args.resolved_command, status="success")
    args.handler(app, args, StringIO())
    command, request = app.ops_write.call_args.args
    _, body = _request_parts(OPS_WRITES[command], request, "cn-shanghai")
    by_action = {item["action"]: item["quota"] for item in json.loads(body)}
    assert by_action["create"]["parameter"] == {
        "minCU": 0, "maxCU": 1, "elasticMinCU": 0, "elasticMaxCU": 0, "elasticReservedCU": 0,
    }
    assert by_action["update"]["parameter"] == {"minCU": 1, "maxCU": 2}
    assert by_action["delete"] == {"nickName": "old"}
