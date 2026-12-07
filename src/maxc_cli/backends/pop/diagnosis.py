"""Signed SQL diagnosis lookups."""

from ...exceptions import BackendConnectionError

_RULES_PATH = "/api/v1/jobinsight/sql"


def read_sql_job_diagnosis(api, target, diagnosis_id=None):
    query = {"projectName": target["project"], "instanceId": target["instanceId"], "region": api.region}
    if diagnosis_id is not None:
        query["jobInsightId"] = diagnosis_id
    result, source = api.maxcompute("GetSQLJobDiagnosis", _RULES_PATH, query=query)
    if (result.get("projectName") != target["project"] or result.get("instanceId") != target["instanceId"]
            or diagnosis_id is not None and result.get("jobInsightId") != diagnosis_id):
        raise BackendConnectionError("The rules source returned a different diagnostic target.", context=source)
    return result, source
