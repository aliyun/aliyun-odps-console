"""Synthetic DataWorks reads used by the installed-package TLS checks."""

from urllib.parse import parse_qs

from . import dw_inspect, dw_publish
from .services import dataworks_page

HOSTS = {"dataworks.cn-shanghai.aliyuncs.com", "dw-fixture.invalid"}
PRIVATE = "must-not-be-projected"


def response(action, method, query, body, headers, publication=None):
    internal = headers["Host"] == "dw-fixture.invalid"
    legacy = action in {"GetMetaTableLineage", "GetMetaTableOutput", "GetMetaColumnLineage", "GetProject",
                        "GetBaseline", "GetBaselineStatus"}
    version = "2020-09-18" if internal else "2020-05-18" if legacy else "2024-05-18"
    if headers.get("x-acs-version") != version:
        return None
    if headers.get("x-acs-security-token") != ("fixture-session" if internal else None):
        return None
    if action in {"GetMetaTableLineage", "GetMetaTableOutput"}:
        if action == "GetMetaTableOutput" and query.get("PageSize") == ["50"]:
            page = dataworks_page(action, dict(query, PageSize=["1"]))
            if page:
                page["PageSize"] = 50
                page["DataEntityList"][0].update(TaskId="43", TaskInstanceId=1002)
        else:
            page = dataworks_page(action, query)
        if method != "POST" or body or not page:
            return None
        return {"Data": page} if internal else {"Success": True, "Data": page}
    inspection = None if body else dw_inspect.response(action, method, query, internal)
    if inspection is not None:
        return inspection
    env = "EnvType" if internal else "ProjectEnv"
    common = {"PageNumber": 1, "PageSize": 10}
    pagination = {**common, "TotalCount": 1}
    task = {"Id": 42, "Name": "events", "ProjectId": 17, env: "Prod", "ScriptParameters": PRIVATE}
    instance = {"Id": 1001, "TaskId": 42, "TaskName": "events", "ProjectId": 17, env: "Prod",
                "Status": "Failure", "Bizdate": 1797264000000, "Script": {"Content": PRIVATE}}
    scan = {"Id": 5, "ProjectId": 17, "Name": "events", "Spec": PRIVATE}
    run = {"Id": 42, "Status": "Pass", "Parameters": [PRIVATE]}
    col = {"ColumnGuid": "odps.test_project.raw_events.id", "ColumnName": "id"}
    # Two isolated cycles exercise the graph commands, without changing the single-read fixtures.
    if query.get("Id") in (["2001"], ["2002"]) and method == "GET" and not body:
        i = int(query["Id"][0])
        day = 1797264000000 + (i - 2001) * 86400000
        trigger = day + 86400000
        if action == "GetTaskInstance" and set(query) == {"Id"}:
            return {"TaskInstance": {**instance, "Id": i, "Bizdate": day, "WorkflowInstanceType": "Normal",
                                     "BaselineId": 88,
                                     "PeriodNumber": 1, "RunNumber": 1, "Status": "Success", "TaskType": "ODPS_SQL",
                                     "TriggerTime": trigger, "WaitingResourceTime": trigger + 1000,
                                     "StartedTime": trigger + 3000, "FinishedTime": trigger + (5000 if i == 2001 else 7000)}}
        if (action in {"ListUpstreamTaskInstances", "ListDownstreamTaskInstances"}
                and query == {"Id": [str(i)], "PageNumber": ["1"], "PageSize": ["50"]}):
            return {"PagingInfo": {"PageNumber": 1, "PageSize": 50, "TotalCount": 0, "TaskInstances": []}}
        return None

    # Spell out each transport separately from the product's routing code.
    routes = {
        "GetBaseline": ("POST", "query", {"ProjectId": 17, "BaselineId": 88},
                        {"Data": {"BaselineId": 88, "ProjectId": 17, "NodeIds": [42], "Enabled": True,
                                  "OverTimeSettings": [{"Cycle": 1, "Time": "00:30"}]}}),
        "GetBaselineStatus": ("POST", "form",
                              {"BaselineId": 88, "Bizdate": "2026-12-16T00:00:00+0800", "InGroupId": 1},
                              {"Data": {"BaselineId": 88, "ProjectId": 17, "Bizdate": 1797350400000,
                                        "InGroupId": 1, "FinishStatus": "FINISH", "Status": "OVER",
                                        "SlaTime": 1797436800000, "FinishTime": 1797436807000,
                                        "LastInstance": {"InstanceId": 2002, "NodeId": 42, "Owner": PRIVATE}}}),
        "GetMetaColumnLineage": ("POST", "query",
                                {"ColumnGuid": "odps.test_project.events.id", "Direction": "up",
                                 "PageNum": 1, "PageSize": 10},
                                {"Data": {"PageNum": 1, "PageSize": 10, "TotalCount": 1,
                                          "DataEntityList": [col]}}),
        "GetProject": ("POST", "query", {"ProjectId": 17},
                       {"Data": {"ProjectId": 17, "ProjectIdentifier": "test_project", "Appkey": PRIVATE}}),
        "ListTasks": ("POST", "form", {**common, "ProjectId": 17, "Name": "events", env: "Prod"},
                      {"PagingInfo": {**pagination, "Tasks": [task]}}),
        "ListTaskInstances": ("POST", "form", {**common, "ProjectId": 17, "Bizdate": 1797264000000,
                                                "Status": "Failure", env: "Prod"},
                              {"PagingInfo": {**pagination, "TaskInstances": [instance]}}),
        "GetTaskInstance": ("GET", "query", {"Id": 1001}, {"TaskInstance": instance}),
        "ListUpstreamTaskInstances": ("GET", "query", {**common, "Id": 1001},
                                      {"PagingInfo": {**pagination, "UpstreamTaskInstances": [
                                          {"TaskInstance": {**instance, "Id": 999}, "DependencyType": "Normal"}]}}),
        "ListDownstreamTaskInstances": ("GET", "query", {**common, "Id": 1001},
                                        {"PagingInfo": {**common, "TotalCount": 0, "DownstreamTaskInstances": []}}),
        "ListDataQualityScans": ("POST", "query", {**common, "ProjectId": 17},
                                 {"PageInfo": {**pagination, "DataQualityScans": [scan]}}),
        "ListDataQualityScanRuns": ("POST", "query", {**common, "ProjectId": 17, "DataQualityScanId": 5},
                                    {"PageInfo": {**pagination, "DataQualityScanRuns": [run]}}),
        "GetDataQualityScanRun": ("POST", "query", {"Id": 42}, {"DataQualityScanRun": {
            **run, "Scan": scan, "Results": [{"Status": "Pass", "Sample": PRIVATE, "Details": PRIVATE}]}}),
    }
    if internal:
        routes["ListProjectsOfMember"] = ("GET", "query", {**common, "MemberBaseId": "WB001"},
                                           {"Data": {"PageSize": "10", "PageNumber": 1, "TotalCount": "1",
                                                     "Projects": [{"ProjectId": 17, "ProjectName": "test_project"}]}})
    else:
        routes["ListProjects"] = ("POST", "form", common,
                                  {"PagingInfo": {**pagination, "Projects": [{"Id": 17, "Name": "test_project"}]}})
    if action not in routes and publication is not None:
        return dw_publish.response(publication, action, method, query, body, internal)
    if action not in routes:
        return None
    verb, placement, params, result = routes[action]
    if method != verb:
        return None
    if placement == "form":
        if query or not headers.get("Content-Type", "").startswith("application/x-www-form-urlencoded"):
            return None
        query = parse_qs(body.decode(), keep_blank_values=True)
    elif body:
        return None
    return result if query == {k: [str(v)] for k, v in params.items()} else None


def cases(internal):
    # CLI arguments, HTTP method + Action and a result field to verify.
    scope = "--workspace-id 17"
    yield ("catalog.column.lineage", "--column-guid odps.test_project.events.id --direction up",
           "POST GetMetaColumnLineage", "columns.0.column_name", "id")
    yield ("dataworks.column.lineage", "--column-guid odps.test_project.events.id --direction up",
           "POST GetMetaColumnLineage", "columns.0.column_name", "id")
    yield ("dataworks.table.lineage", "events --project test_project --direction up --limit 1",
           "POST GetMetaTableLineage", "tables.0.table_name", "raw_events")
    yield ("dataworks.table.outputs", "--table-guid odps.test_project.events --limit 1 --start-date 2026-12-14 --end-date 2026-12-15",
           "POST GetMetaTableOutput", "outputs.0.dw_task_instance_id", 1001)
    if internal:
        yield "dataworks.workspace.list", "--member-id WB001", "GET ListProjectsOfMember", "scope", "member"
    else:
        yield "dataworks.workspace.list", "--tenant", "POST ListProjects", "scope", "tenant"
    yield "dataworks.workspace.get", scope, "POST GetProject", "workspace.workspace_id", 17
    yield "dataworks.task.list", scope + " --env Prod --name events", "POST ListTasks", "tasks.0.task_id", 42
    yield ("dataworks.instance.list", scope + " --env Prod --biz-date 2026-12-15 --status Failure",
           "POST ListTaskInstances", "instances.0.instance_id", 1001)
    yield "dataworks.instance.get", "--instance-id 1001", "GET GetTaskInstance", "instance.status", "Failure"
    yield ("dataworks.instance.dependencies", "--instance-id 1001 --direction up",
           "GET ListUpstreamTaskInstances", "dependencies.0.instance_id", 999)
    yield ("dataworks.instance.dependencies", "--instance-id 1001 --direction down",
           "GET ListDownstreamTaskInstances", "dependencies", [])
    yield "dataworks.quality.scans", scope, "POST ListDataQualityScans", "scans.0.scan_id", 5
    yield "dataworks.quality.runs", scope + " --scan-id 5", "POST ListDataQualityScanRuns", "runs.0.run_id", 42
    yield "dataworks.quality.get", "--run-id 42", "POST GetDataQualityScanRun", "run.rule_statuses", ["Pass"]
