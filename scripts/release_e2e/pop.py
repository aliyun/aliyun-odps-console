"""Loopback protocol fixtures for signed MaxCompute and billing requests."""

import json
import ssl
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from . import dataworks, dw_inspect, dw_publish, fe_ops, observations
from .services import WireHandler, server

HOSTS = {"maxcompute.cn-shanghai.aliyuncs.com", "business.aliyuncs.com", *dataworks.HOSTS}
REQUEST_ID = "fixture-pop-verified"
CASES_FILE = Path(__file__).with_name("pop_cases.json")
DIAGNOSIS = {"projectName": "test_project", "instanceId": "fixture-job", "jobInsightId": "fixture-diagnosis"}
MV_RECOMMENDATION = {"id": "fixture-recommendation", "projectLocated": "test_project"}
MV_DETAIL_ROUTES = {
    "detail": ("GetMvRecommendationByProject", "/api/v2/mvRecommendations/fixture-recommendation/projects/test_project"),
    "project-detail": ("GetProjectMvRecommendation", "/api/v2/projects/test_project/mvRecommendations/fixture-recommendation"),
}
TOKEN = "ACS3-HMAC-SHA256 Credential=fixture,"
FIXTURE_USER_AGENT = "AlibabaCloud-Agent-Skills/alibabacloud-maxcompute-cli/0123456789abcdef0123456789abcdef"
SETTLEMENT = {"billingCycle": "2026-11", "recordId": "fixture-settlement", "page": {"limit": 1}}


def settlement_page(query):
    base = {"BillOwnerId": ["123456"], "BillingCycle": [SETTLEMENT["billingCycle"]], "MaxResults": ["1"]}
    product = {**base, "ProductCode": ["fixture-product"], "IsHideZeroCharge": ["false"]}
    entry = {"PipCode": "fixture-product", "RecordID": SETTLEMENT["recordId"], "OwnerID": "123456",
             "Currency": "CNY", "PretaxGrossAmount": 0}
    if query == {**base, "RecordID": [SETTLEMENT["recordId"]]}:
        rows, next_token = [], None
    elif query == product:
        rows, next_token = [{**entry, "OwnerID": "654321"}], "fixture-next"
    elif query == {**product, "NextToken": ["fixture-next"]}:
        rows, next_token = [entry], None
    else:
        return None
    return {"RequestId": REQUEST_ID,
            "Data": {"BillingCycle": SETTLEMENT["billingCycle"], "Items": {"Item": rows}, "NextToken": next_token}}


@contextmanager
def pop_proxy(root, certificate):
    """Terminate the fixed public host names on loopback. Never forward requests."""
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(certificate, root / "fixture-key.pem")
    traffic = []
    cases = json.loads(CASES_FILE.read_text(encoding="utf-8"))
    write_actions = {wire.split(" ", 2)[1] for case in cases["writes"].values()
                     for wire in case["wire"] if not wire.startswith("GET ")}
    settings = {"namespaceSchema": True}
    feature = {}
    analyses = {}
    diagnoses_waiting = set()
    publications = {host: {} for host in dataworks.HOSTS}

    class PopHandler(WireHandler):
        def dispatch(self):
            request = urlsplit(self.path)
            query = parse_qs(request.query, keep_blank_values=True)
            action = self.headers.get("x-acs-action") or query.get("Action", [""])[0]
            body = self.read_body()
            host = self.headers.get("Host")
            signature = self.headers.get("Authorization", "")
            user_agent = self.headers.get("User-Agent", "")
            accepted = host in HOSTS and signature.startswith(TOKEN) and FIXTURE_USER_AGENT in user_agent
            traffic.append((f"{self.command} {action} {request.path}", accepted))
            if not accepted:
                self.respond({"Code": "INVALID_FIXTURE_REQUEST", "RequestId": REQUEST_ID}, status=400)
                return
            if host in dataworks.HOSTS:
                result = dataworks.response(action, self.command, query, body, self.headers, publications[host])
                if result is None:
                    self.respond({"Code": "BAD_DATAWORKS_REQUEST", "RequestId": REQUEST_ID}, status=400)
                else:
                    self.respond({"RequestId": REQUEST_ID, **result})
                return
            data = observations.response(action, request.path, query, body)
            if data is not None:
                self.respond({"data": data, "requestId": REQUEST_ID})
                return
            if action == "GetTenant" and not query and not body:
                data = {"tenantId": "tenant-fixture", "settings": {"modelEnabled": True}}
            elif action == "GetTenantSetting" and not query:
                data = dict(settings)
            elif action == "UpdateTenantSetting" and query == {"isOpen": ["false"]}:
                settings["namespaceSchema"] = False
                data = "success"
            elif action == "ListTenantFeatureSwitch" and query == {"featureCode": ["AI_TUNNING"]}:
                data = [dict(feature)] if feature else []
            elif action in {"CreateTenantFeatureSwitch", "UpdateTenantFeatureSwitch"}:
                data = json.loads(body)
                expected = {"featureCode": "AI_TUNNING", "enabled": not feature}
                if data != expected or bool(feature) != (action == "UpdateTenantFeatureSwitch"):
                    self.respond({"Code": "INVALID_FIXTURE_REQUEST", "RequestId": REQUEST_ID}, status=400)
                    return
                feature.update(data)
            elif action.startswith(("CreateQuota", "GetQuota")) and any(
                marker in action for marker in ("HistoryRequestAnalysis", "ScheduleEffectAnalysis", "ScheduleSuggestion")
            ):
                if self.command == "POST":
                    submitted = json.loads(body)
                    if (
                        action == "CreateQuotaHistoryRequestAnalysisWithProjects"
                        and submitted.get("projectList") == ["no_history_project"]
                    ):
                        self.respond({"requestId": REQUEST_ID})
                        return
                    analyze_id = f"fixture-analysis-{len(analyses) + 1}"
                    analyses[analyze_id] = (action.removeprefix("Create"), request.path, submitted)
                    data = {"analyzeId": analyze_id}
                else:
                    analyze_id = request.path.rsplit("/", 1)[1]
                    stage, path, submitted = analyses[analyze_id]
                    assert action == "Get" + stage and request.path == path + "/" + analyze_id
                    data = {
                        "analyzeId": analyze_id, "nickname": path.split("/")[4],
                        "beginDate": int(submitted["beginDate"]), "endDate": int(submitted["endDate"]),
                        "region": "cn-shanghai", "status": "ok",
                    }
                    points = [{"normal": 1, "delayed": 0}] * 1440
                    if "WithProjects" in stage:
                        data.update(projectList=submitted["projectList"], projectsUsage=points)
                    if "HistoryRequest" in stage:
                        data.update(quotaUsage=points, validDateNum=7)
                    else:
                        data.update(quotaPlan={"prepayCU": 1}, baselineEffect=[
                            {"baselineTime": value, "satisfyRatio": 100, "delayTime": 0}
                            for value in submitted["baselineTimes"]
                        ])
            elif action == "GetTimeTask":
                data = {"taskId": query["taskId"][0], "agentType": "MaxAgent-Ops"}
            elif action in {"ListTimeTask", "ListTimeTaskExecution"}:
                data = []
            elif action in {"CreateTimeTask", "TriggerTimeTask"}:
                data = {"taskId": "fixture-task", "executionId": "fixture-execution"}
            elif action == "TriggerSQLJobDiagnosis" and all(
                query.get(key) == [value] for key, value in DIAGNOSIS.items() if key != "jobInsightId"
            ):
                diagnoses_waiting.add(DIAGNOSIS["jobInsightId"])
                data = dict(DIAGNOSIS)
            elif action == "GetSQLJobDiagnosis" and all(
                query.get(key) == [value] for key, value in DIAGNOSIS.items()
            ):
                diagnosis_id = query["jobInsightId"][0]
                if diagnosis_id in diagnoses_waiting:
                    diagnoses_waiting.remove(diagnosis_id)
                    data = dict(DIAGNOSIS)
                else:
                    data = {**DIAGNOSIS, "status": "Success", "sceneResults": []}
            elif action == "ListEndpointByRegion" and query.get("region") == ["cn-shanghai"]:
                data = {"region": "cn-shanghai"}
            elif action == "ListNetworkLinks":
                data = {"networkLinkInfoList": []}
            elif action == "GetNetworkLink":
                data = {"name": request.path.rsplit("/", 1)[-1]}
            elif action == "ListDisasterRecoveryAz" and request.path == "/api/v1/disasterRecoveries/test_dr_status/az" and query == {"region": ["cn-shanghai"]}:
                data = {}
            elif action == "GetDisasterRecovery" and request.path == "/api/v1/disasterRecoveries/test_dr_status" and not query:
                data = {"projectName": "test_dr_status", "azStatusDetail": {"cn-shanghai-f": {"storageAzStatus": "inuse"}}}
            elif (action, request.path) in MV_DETAIL_ROUTES.values() and query == {"createDate": ["20260107"]}:
                data = MV_RECOMMENDATION
            elif action == "GetMvRecommendationsUtilityByProject" and request.path == "/api/v2/projects/no_mv_utility/mvRecommendationsUtility":
                self.respond({"requestId": REQUEST_ID})
                return
            elif action == "QuerySettleBill" and (settlement := settlement_page(query)) is not None:
                self.respond(settlement)
                return
            elif request.path.startswith(("/api/v1/quotas/standard_pool/", "/api/v1/quotas/ha_pool/")):
                source = request.path.startswith("/api/v1/quotas/standard_pool/")
                root = {"id": "1" if source else "2", "nickName": "standard_pool" if source else "ha_pool",
                        "regionId": "cn-shanghai", "tenantId": "123456", "status": "ON", "type": "FUXI_OFFLINE",
                        "parameter": {"minCU": 8, "maxCU": 8},
                        "billingPolicy": {"billingMethod": "subscription",
                                          "odpsSpecCode": "OdpsPlusStandard" if source else "OdpsPlusHa"}}
                child = {"id": "3" if source else "4", "nickName": "default_src" if source else "default_dst",
                         "parentId": root["id"], "createTime": 1, "type": "FUXI_OFFLINE",
                         "parameter": {"minCU": 8, "maxCU": 8}}
                plan = {"name": "Default", "quota": {**root, "subQuotaInfoList": [child]}}
                data = {"QueryQuota": root, "GetEffectivePlan": plan, "ListQuotasPlans": {"planList": [plan]},
                        "GetQuotaSchedule": []}[action]
            elif action == "QueryQuota":
                data = {"nickName": "analytics", "name": "analytics", "id": "10001", "tenantId": "123456",
                        "type": "FUXI_OFFLINE", "regionId": "cn-shanghai"}
            elif action == "GetQuota" and request.path == "/api/v1/quotas/fixture":
                data = {"nickName": "fixture", "regionId": "cn-shanghai",
                        "subQuotaInfoList": [{"nickName": "fixture_child", "id": "10002",
                                              "parameter": {"minCU": 0, "maxCU": 1}}]}
            elif action in {"GetSqlAiTuningStats", "GetSqlAiTuningSavingsRanking", "ListSqlAiTuningTopJobs"}:
                assert query["bizDate"] == ["20260101"]
                row = {"projectName": "report", "periodicSqlJobCount": 4, "aiTuningAppliedJobCount": 3,
                       "jobCuTotal": 8, "periodicSqlJobCuTotal": 8, "aiTuningSavedCuTotal": 2,
                       "signatureId": "sig", "sql": "excluded"}
                if action == "GetSqlAiTuningStats":
                    assert query["includeDailySummary"] == ["true"]
                    self.respond({"requestId": REQUEST_ID, "data": [row], "dailySummary": [
                        {**row, "bizDate": "20260101", "aiTuningCredits": 0}
                    ]})
                    return
                data = [row]
            elif action == "GetMaxAgentQuotaUsageDetailStatistics":
                assert query == {"agentType": ["Sql-Ai-Tuning"], "startTime": ["1767196800000"],
                                 "endTime": ["1767283199999"]}
                data = {"totalCredits": 0, "recordCount": 0}
            elif action == "UpdateProjectModelTier":
                data = "success"
            elif action == "SaveLogview":
                archive = {"version": "2", "basicModel": {"id": "fixture-job", "projectName": "test_project"},
                           "extraInfoModel": {"queueingInfo": {"properties": {"queueLength": 4, "waitPos": 0}}}}
                self.respond(json.dumps(archive),
                             content_type="application/octet-stream",
                             headers=(("Content-Disposition", "attachment; filename=logview.json"),
                                      ("x-acs-request-id", REQUEST_ID)))
                return
            elif action in write_actions:
                # The tests require the exact signed action and path. The source
                # receipt stays synthetic and never changes an actual resource.
                if self.command not in {"POST", "PUT", "DELETE", "PATCH"}:
                    self.respond({"Code": "INVALID_FIXTURE_METHOD", "RequestId": REQUEST_ID}, status=400)
                    return
                data = "success"
            else:
                self.respond({"Code": "AccessDenied", "Message": "Fixture source denied this read",
                              "RequestId": REQUEST_ID}, status=403)
                return
            self.respond({"data": data, "requestId": REQUEST_ID})

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = dispatch

    class Proxy(WireHandler):
        def do_CONNECT(self):
            if self.path not in {f"{host}:443" for host in HOSTS}:
                self.send_error(502)
                return
            self.send_response_only(200)
            self.end_headers()
            self.wfile.flush()
            with tls.wrap_socket(self.connection, server_side=True) as connection:
                PopHandler(connection, self.client_address, self.server)

    with server(Proxy) as endpoint:
        yield endpoint, traffic


def check_exchange(cli, name, args, wire, traffic, *, request=None, allowed=True):
    start = len(traffic)
    result = cli.process(name, [*name.split("."), *args, "--user-agent", FIXTURE_USER_AGENT, "--json"],
                         input_text=json.dumps(request) if request is not None else None)
    try:
        envelope = json.loads(result.stdout)
    except ValueError:
        cli.fail(name, f"Expected a JSON response, received exit {result.returncode}")
        return {}
    error = envelope.get("error") or {}
    expected = (result.returncode == 0 and envelope.get("status") == "success") if allowed else (
        result.returncode != 0 and error.get("code") == "PERMISSION_DENIED"
        and (error.get("context") or {}).get("requestId") == REQUEST_ID
    )
    cli.expect(name, expected, f"Unexpected response at the POP fixture: {error}")
    cli.expect(name, traffic[start:] == [(event, True) for event in wire],
               f"Signed requests did not match {wire}: {traffic[start:]}")
    return envelope.get("data") or {}


def check_fe_exchange(cli, name, args, wire, traffic, fe_traffic, *, request=None):
    start = len(fe_traffic)
    data = check_exchange(cli, name, args, [], traffic, request=request)
    observed = fe_traffic[start:]
    cli.expect(name, wire in observed, f"FE did not receive {wire}: {observed}")
    return data


def dataworks_commands(cli, traffic):
    dw_inspect.exercise(cli, traffic, check_exchange, "MAXCOMPUTE_DATAWORKS_ENDPOINT" in cli.env)
    dw_publish.exercise(cli, traffic, check_exchange, "MAXCOMPUTE_DATAWORKS_ENDPOINT" in cli.env)
    name = "catalog.table.lineage"
    args = ["events", "--project", "test_project", "--direction", "up", "--limit", "1"]
    wire = ["POST GetMetaTableLineage /"]
    data = check_exchange(cli, name, args, wire, traffic)
    cursor = data.get("pagination", {}).get("next_cursor")
    cli.expect(name, data.get("tables") == [{"table_guid": "odps.test_project.raw_events", "table_name": "raw_events"}]
               and cursor and data["source"]["requestId"] == REQUEST_ID, "Missing lineage or continuation")
    if cursor:
        last = check_exchange(cli, name, [*args, "--cursor", cursor], wire, traffic)
        cli.expect(name, last.get("tables") == [] and last["pagination"]["has_more"] is False, "Invalid last page")
    name = "catalog.table.outputs"
    data = check_exchange(cli, name, ["--table-guid", "odps.test_project.events", "--limit", "1",
                                      "--start-date", "2026-12-14", "--end-date", "2026-12-15"],
                          ["POST GetMetaTableOutput /"], traffic)
    cli.expect(name, data.get("outputs") and data["outputs"][0]["dw_task_instance_id"] == 1001
               and data["pagination"]["total"] == 1, "DataWorks output record missing")

    reads = ["GET GetTaskInstance /", "GET ListUpstreamTaskInstances /", "GET ListDownstreamTaskInstances /"]
    current = reads + ["POST GetBaseline /", "POST GetBaselineStatus /"]
    name = "dataworks.instance.trace"
    data = check_exchange(cli, name, ["--instance-id", "2002"], current, traffic)
    cli.expect(name, data.get("sla", {}).get("breached") is True, "Expected verified baseline status")
    cli.expect(name, data.get("scope") == "single_node" and dataworks.PRIVATE not in json.dumps(data),
               "Expected a projected trace without task scripts")
    name = "dataworks.instance.compare"
    data = check_exchange(cli, name, ["--instance-id", "2002", "--reference-dw-instance-id", "2001"],
                          current + reads, traffic)
    cli.expect(name, data.get("sla", {}).get("overdue_sec") == 7, "Expected actual baseline deadline")
    cli.expect(name, data.get("finish_drift_sec") == 2 and dataworks.PRIVATE not in json.dumps(data),
               "Expected a two-second drift without task scripts")

    for name, args, event, field, expected in dataworks.cases("MAXCOMPUTE_DATAWORKS_ENDPOINT" in cli.env):
        data = check_exchange(cli, name, args.split(), [event + " /"], traffic)
        cli.expect(name, dataworks.PRIVATE not in json.dumps(data), "Unexpected raw DataWorks content")
        value = data
        try:
            for key in field.split("."):
                value = value[int(key) if key.isnumeric() else key]
        except (IndexError, KeyError, TypeError):
            value = None
        cli.expect(name, value == expected and data["source"]["requestId"] == REQUEST_ID,
                   f"Unexpected DataWorks result for {field}")


def native_rules(cli, traffic):
    job = ["fixture-job", "--project", "test_project"]
    poll = "GET GetSQLJobDiagnosis /api/v1/jobinsight/sql"
    started = check_exchange(cli, "job.rules", [*job, "--start"],
                             ["POST TriggerSQLJobDiagnosis /api/v1/jobinsight/sql", poll, poll], traffic)
    cli.expect("job.rules", started.get("diagnosisId") == "fixture-diagnosis", "Missing native ID")
    read = check_exchange(cli, "job.rules", [*job, "--diagnosis-id", "fixture-diagnosis"], [poll], traffic)
    cli.expect("job.rules", read.get("sourceStatus") == "Success" and read.get("rules") == [],
               "Reading a completed task with no findings should return an empty list")


def control_plane_commands(cli, proxy, traffic, fe_traffic):
    cases = json.loads(CASES_FILE.read_text(encoding="utf-8"))
    cli.env.update({
        "HTTPS_PROXY": proxy, "HTTP_PROXY": proxy,
        "TIMEZONE": "Asia/Shanghai", "MAXC_BSS_PIP_CODE": "fixture-product",
        "MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED": "1",
        # Deliberately different from auth.region_name in the selected config.
        "ALIBABA_CLOUD_REGION": "cn-hangzhou", "MAXC_CLI_NAME": "aliyun maxc",
    })
    dataworks_commands(cli, traffic)
    # A separate synthetic STS identity must use the internal version and host.
    original = cli.env["MAXC_CONFIG"]
    config = json.loads(Path(original).read_text(encoding="utf-8"))
    config["mode"] = "internal"
    config["auth"].update(provider="sts_token", security_token="fixture-session")
    internal = cli.home / "dw-internal.yaml"
    internal.write_text(json.dumps(config), encoding="utf-8")
    cli.env.update(MAXC_CONFIG=str(internal), MAXCOMPUTE_DATAWORKS_ENDPOINT="dw-fixture.invalid")
    try:
        dataworks_commands(cli, traffic)
    finally:
        cli.env["MAXC_CONFIG"] = original
        cli.env.pop("MAXCOMPUTE_DATAWORKS_ENDPOINT")
    observations.exercise(cli, traffic, check_exchange, REQUEST_ID)
    allowed_reads = {"permission.audit.project", "network.link.list", "network.link.get", "network.endpoint.list", "schedule.maxagent.get", "schedule.maxagent.list", "schedule.maxagent.runs"}
    for name, case in cases["reads"].items():
        if name == "data.preview":
            continue  # Covered against the Tunnel emulator in job_commands.
        if name == "tenant.get":
            for args, request in (([], None), (["--stdin"], case["request"])):
                data = check_exchange(cli, name, args, case["wire"], traffic, request=request)
                cli.expect(name, data.get("value") == {"tenantId": "tenant-fixture", "settings": {"modelEnabled": True}},
                           "Current tenant lookup lost its ID or settings")
        elif name.startswith("optimize.sql."):
            args = ["--biz-date", "20260101"]
            if name == "optimize.sql.stats":
                args.append("--include-daily-summary")
            if "limit" in case["request"]:
                args.extend(["--limit", str(case["request"]["limit"])])
            result = check_exchange(cli, name, args, case["wire"], traffic)
            cli.expect(name, result.get("provenance", {}).get("requestId") == REQUEST_ID, "Missing source receipt")
            if name == "optimize.sql.credits":
                cli.expect(name, result.get("totalCredits") == 0, "Lost actual zero Credits")
            else:
                rows = result.get("rows") or [{}]
                cli.expect(name, rows[0].get("optimizationPercent") == 20 and "sql" not in rows[0],
                           "Incorrect tuning projection")
                if name == "optimize.sql.stats":
                    cli.expect(name, (result.get("dailySummary") or [{}])[0].get("coveragePercent") == 75,
                               "Missing daily coverage")
        elif name in fe_ops.READS:
            check_fe_exchange(cli, name, [*case.get("args", []), "--stdin"], fe_ops.READS[name], traffic, fe_traffic, request=case["request"])
        else:
            check_exchange(cli, name, [*case.get("args", []), "--stdin"], case["wire"], traffic,
                           request=case["request"], allowed=name in allowed_reads)
    name = "quota.ha-restore.plan"
    wire = [f"GET {action} /api/v1/quotas/{pool}/{suffix}" for pool in ("standard_pool", "ha_pool")
            for action, suffix in (("QueryQuota", "query"), ("GetEffectivePlan", "effectivePlan/"),
                                   ("ListQuotasPlans", "plans"), ("GetQuotaSchedule", "schedule"))]
    plan = check_exchange(cli, name, ["--stdin"], wire, traffic,
                          request={"source": "standard_pool", "target": "ha_pool", "timezone": "UTC+8"})
    cli.expect(name, plan.get("status") == "verified" and plan.get("childMapping") == {"default_src": "default_dst"}
               and "nextStep" in plan and plan["nextStep"] is None, "Matching HA pools must need no changes")
    name = "billing.settlement.get"
    wire = "POST QuerySettleBill /"
    first = check_exchange(cli, name, ["--stdin"], [wire, wire], traffic, request=SETTLEMENT)
    cli.expect(name, first.get("entries") == [] and bool(first.get("nextCursor")),
               "A product page must suppress wrong-account rows and keep the continuation")
    final = check_exchange(cli, name, ["--stdin"], [wire], traffic,
                           request={**SETTLEMENT, "page": {**SETTLEMENT["page"], "cursor": first.get("nextCursor")}})
    rows = final.get("entries") or []
    cli.expect(name, len(rows) == 1 and rows[0].get("recordId") == SETTLEMENT["recordId"]
               and rows[0].get("amounts", {}).get("original") == "0" and final.get("nextCursor") is None
               and (final.get("provenance") or {}).get("requestId") == REQUEST_ID,
               "The settlement continuation must return the exact zero-charge record and source receipt")
    name = "recovery.same-city.zones"
    project_path = "/api/v1/disasterRecoveries/test_dr_status"
    data = check_exchange(cli, name, ["--stdin"], [
        f"GET ListDisasterRecoveryAz {project_path}/az", f"GET GetDisasterRecovery {project_path}",
    ], traffic, request={"project": "test_dr_status"})
    zones = (data.get("value") or {}).get("disasterRecoveriesAvailableZones")
    cli.expect(name, zones == [{"projectName": "test_dr_status", "region": "cn-shanghai",
                               "availableZone": "cn-shanghai-f", "status": {"storageAzStatus": "inuse"}}]
               and (data.get("coverage") or {}).get("statusOnly") is True
               and (data.get("provenance") or {}).get("action") == "GetDisasterRecovery",
               "Missing verified zone status from exact same-city recovery details")
    name = "optimize.materialized-view.recommendation-utility"
    data = check_exchange(cli, name, ["--stdin"], [
        "GET GetMvRecommendationsUtilityByProject /api/v2/projects/no_mv_utility/mvRecommendationsUtility",
    ], traffic, request={"project": "no_mv_utility"})
    cli.expect(name, data.get("project") == "no_mv_utility" and "estimatedUtility" in data
               and data["estimatedUtility"] is None and (data.get("provenance") or {}).get("requestId") == REQUEST_ID,
               "Missing recommendation metrics must preserve the project and source receipt")
    name = "optimize.materialized-view.recommendations"
    target = {"project": MV_RECOMMENDATION["projectLocated"], "id": MV_RECOMMENDATION["id"]}
    for view, (action, path) in MV_DETAIL_ROUTES.items():
        args = ["--view", view, "--stdin"]
        start = len(traffic)
        rejected = cli.process(name, [*name.split("."), *args, "--json"], input_text=json.dumps(target))
        error = json.loads(rejected.stdout).get("error") or {}
        cli.expect(name, rejected.returncode != 0 and error.get("code") == "VALIDATION_ERROR"
                   and len(traffic) == start, "An undated recommendation detail reached the source")
        data = check_exchange(cli, name, args, [f"GET {action} {path}"], traffic,
                              request={**target, "createDate": "2026-01-07"})
        cli.expect(name, data.get("value") == MV_RECOMMENDATION, "The dated recommendation did not match")
    for name, case in cases["writes"].items():
        request = case["request"]
        if name == "catalog.schema.create":
            request = {**request, "project_name": fe_ops.SCHEMA_PROJECT}
        req = ["--request-json", json.dumps(request)]
        start, fe_start = len(traffic), len(fe_traffic)
        rejected = cli.process(name, [*name.split("."), *req, "--json"])
        try:
            error = json.loads(rejected.stdout).get("error") or {}
        except ValueError:
            error = {}
        cli.expect(name, rejected.returncode == 2 and error.get("code") == "WRITE_OPT_IN_REQUIRED"
                   and len(traffic) == start and len(fe_traffic) == fe_start,
                   "Mutation reached the source without explicit opt-in")
        if name in fe_ops.WRITES:
            data = check_fe_exchange(cli, name, [*req, "--allow-write"], fe_ops.WRITES[name], traffic, fe_traffic)
            received = (data.get("source") or {}).get("provider") == "MaxCompute FE"
            if name == "storage.tier.set":
                received = received and data.get("result") == []
        else:
            data = check_exchange(cli, name, [*req, "--allow-write"], case["wire"], traffic)
            received = (data.get("source") or {}).get("requestId") == REQUEST_ID
        cli.expect(name, received and data.get("verification") == "read_back_required", "Missing source receipt")

    quota_analysis_commands(cli, traffic)

    get = "tenant.settings.get"
    set_command = "tenant.settings.set"
    settings_read = "GET GetTenantSetting /api/v1/tenants/settings"
    feature_path = "/api/v1/maxagent/tenantFeatureSwitch"
    feature_read = f"GET ListTenantFeatureSwitch {feature_path}"
    baseline = check_exchange(cli, get, [], [settings_read, feature_read], traffic)
    rows = baseline.get("settings") or {}
    cli.expect(get, rows.get("namespaceSchema", {}).get("enabled") is True
               and rows.get("sql-ai-tuning", {}).get("state") == "unconfigured",
               "Expected the current general value and unconfigured tuning state")
    for key, enabled, wire in (
        ("namespaceSchema", "false", [settings_read,
         "POST UpdateTenantSetting /api/v1/tenants/settings/namespaceSchema", settings_read]),
        ("sql-ai-tuning", "true", [feature_read, f"POST CreateTenantFeatureSwitch {feature_path}", feature_read]),
        ("sql-ai-tuning", "false", [feature_read, f"PUT UpdateTenantFeatureSwitch {feature_path}", feature_read]),
    ):
        args = [key, "--enabled", enabled]
        start = len(traffic)
        rejected = cli.process(set_command, [*set_command.split("."), *args, "--json"])
        error = json.loads(rejected.stdout).get("error") or {}
        cli.expect(set_command, rejected.returncode == 2 and error.get("code") == "WRITE_OPT_IN_REQUIRED"
                   and len(traffic) == start, "Tenant write reached the source without explicit opt-in")
        receipt = check_exchange(cli, set_command, [*args, "--allow-write"], wire, traffic)
        cli.expect(set_command, receipt.get("verification") == "read_back"
                   and receipt.get("enabled") is (enabled == "true"), "The mutation readback must match the request")
    state = check_exchange(cli, get, ["sql-ai-tuning"], [feature_read], traffic)
    rows = state.get("settings") or {}
    cli.expect(get, set(rows) == {"sql-ai-tuning"} and rows["sql-ai-tuning"].get("enabled") is False,
               "Expected a scoped read for the disabled feature")
    unchanged = check_exchange(cli, set_command, ["sql-ai-tuning", "--enabled", "false", "--allow-write"],
                               [feature_read], traffic)
    cli.expect(set_command, unchanged.get("changed") is False, "Same-state set must not send another mutation")
    start = len(traffic)
    rejected = cli.process(set_command, [*set_command.split("."), "httpAccess", "--enabled", "true",
                                         "--allow-write", "--json"])
    error = json.loads(rejected.stdout).get("error") or {}
    cli.expect(set_command, rejected.returncode != 0 and error.get("code") == "VALIDATION_ERROR"
               and "--acknowledge-insecure-http-risk" in error.get("message", "") and len(traffic) == start,
               "Enabling HTTP must require the existing exposure acknowledgement")

    attachment = cli.home / "offline-logview.json"
    receipt = check_exchange(cli, "job.logview.save", ["fixture-job", "--project", "test_project", "--output", str(attachment)],
                             ["GET SaveLogview /api/v1/inner/logview/project/test_project/instance/fixture-job/save"], traffic)
    cli.expect("job.logview.save", receipt.get("queueing") == {
        "source": "extraInfoModel.queueingInfo.properties", "queueLength": 4, "waitPos": 0,
    }, "The archive receipt did not preserve the source queue fields")
    cli.expect("job.logview.save", attachment.is_file(), "The exact source attachment was not published")
    native_rules(cli, traffic)
    diagnosis_request = {"source": "native_rules", "project": "test_project", "instance_id": "fixture-job"}
    start = len(traffic)
    denied = cli.process("job.diagnose", ["job", "diagnose", "--stdin", "--json"],
                         input_text=json.dumps(diagnosis_request))
    try:
        denied_code = (json.loads(denied.stdout).get("error") or {}).get("code")
    except ValueError:
        denied_code = None
    cli.expect("job.diagnose", denied.returncode == 2 and denied_code == "WRITE_OPT_IN_REQUIRED"
               and not traffic[start:], "Native diagnosis sent a request without business-write permission")
    started = check_exchange(cli, "job.diagnose", ["--stdin", "--allow-write"],
                             ["POST TriggerSQLJobDiagnosis /api/v1/jobinsight/sql",
                              "GET GetSQLJobDiagnosis /api/v1/jobinsight/sql",
                              "GET GetSQLJobDiagnosis /api/v1/jobinsight/sql"],
                             traffic, request=diagnosis_request)
    cli.expect("job.diagnose", (started.get("diagnosis") or {}).get("diagnosisId") == "fixture-diagnosis",
               "Native diagnosis did not return the accepted ID")
    completed = check_exchange(cli, "job.diagnose",
                               ["fixture-job", "--project", "test_project", "--diagnosis-id", "fixture-diagnosis"],
                               ["GET GetSQLJobDiagnosis /api/v1/jobinsight/sql"], traffic)
    cli.expect("job.diagnose", (completed.get("diagnosis") or {}).get("diagnosisId") == "fixture-diagnosis",
               "Resumption did not return the original diagnosis")
    check_exchange(cli, "project.enable-schema",
                   ["--project", "test_project", "--confirm-project", "test_project", "--allow-write"],
                   ["PUT UpdateProjectModelTier /api/v1/projects/test_project/modelTier"], traffic)
    cli.env.pop("HTTPS_PROXY")
    cli.env.pop("HTTP_PROXY")



def quota_analysis_commands(cli, traffic):
    demand, assess, recommend, resume = (
        "quota.analysis." + mode for mode in ("demand", "assess", "recommend", "resume")
    )
    # The release fixture requires the same identity marker as production agent calls.
    def call(name, *args, **options):
        return cli.call(name, "--user-agent", FIXTURE_USER_AGENT, *args, **options)

    quota = ["--quota", "fixture_quota"]
    dates = ["--start-date", "2026-11-01", "--end-date", "2026-11-07"]
    start = len(traffic)
    rejected = cli.process(demand, [*demand.split("."), *quota, *dates, "--json"])
    cli.expect(demand, rejected.returncode != 0 and len(traffic) == start
               and json.loads(rejected.stdout)["error"]["code"] == "WRITE_OPT_IN_REQUIRED",
               "Require approval before submitting an analysis")
    pending = call(demand, *quota, *dates, "--allow-write", "--wait", "0", statuses=("pending",))
    if pending.get("analysisRef"):
        result = call(resume, pending["analysisRef"])
        segment = "/api/v1/quotas/fixture_quota/historyRequestAnalysis"
        analyze_id = pending["stages"]["demand"]["analyzeId"]
        cli.expect(resume, traffic[start:] == [
            (f"POST CreateQuotaHistoryRequestAnalysis {segment}", True),
            (f"GET GetQuotaHistoryRequestAnalysis {segment}/{analyze_id}", True),
        ] and len(result.get("stages", {}).get("demand", {}).get("result", {}).get("quotaUsage", [])) == 1440,
            "Resume must read the original task without submitting it again")
    else:
        cli.fail(resume, "Demand submission did not return a receipt.")
    start = len(traffic)
    result = call(assess, "--projects", "example_b,example_a", "--target-quota", "fixture_quota",
                      *dates, "--baseline", "07:00", "--allow-write")
    actions = [wire.split()[1] for wire, _accepted in traffic[start:]]
    cli.expect(assess, actions == [
        "CreateQuotaHistoryRequestAnalysisWithProjects", "GetQuotaHistoryRequestAnalysisWithProjects",
        "CreateQuotaScheduleEffectAnalysisWithProjects", "GetQuotaScheduleEffectAnalysisWithProjects",
    ] and result.get("request", {}).get("projects") == ["example_a", "example_b"],
        "Assess migration using the same projects and preset Quota in every stage")
    start = len(traffic)
    result = call(recommend, "--projects", "example_a", *dates, "--target", "07:00=10m", "--allow-write")
    actions = [wire.split()[1] for wire, _accepted in traffic[start:]]
    cli.expect(recommend, actions == [
        "CreateQuotaHistoryRequestAnalysisWithProjects", "GetQuotaHistoryRequestAnalysisWithProjects",
        "CreateQuotaScheduleSuggestionWithProjects", "GetQuotaScheduleSuggestionWithProjects",
    ] and set(result.get("stages", {})) == {"demand", "recommend"},
        "Size a new Quota without evaluating an existing plan")
    start = len(traffic)
    result = call(recommend, "--projects", "no_history_project", *dates, "--target", "07:00=10m", "--allow-write")
    if result.get("analysisRef"):
        resumed = call(resume, result["analysisRef"], "--allow-write")
        cli.expect(resume, resumed == result and len(traffic) == start + 1,
                   "A no-data receipt is terminal and resume must not poll or resubmit it")
    cli.expect(recommend, result.get("analysisStatus") == "no_data" and result.get("reason") == "insufficient_history"
               and len(traffic) == start + 1 and traffic[-1][0].startswith("POST CreateQuotaHistoryRequestAnalysisWithProjects ")
               and result.get("stages", {}).get("demand", {}).get("submitSource", {}).get("requestId") == REQUEST_ID,
               "An HTTP 200 without an analysis ID must return a no-data result and preserve the request ID")
