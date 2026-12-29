"""Bounded read-only RPCs for inspecting DataWorks development objects."""

import time

from ..exceptions import BackendConnectionError, ValidationError
from .dataworks import DataWorksOpenAPI, DataWorksRequests, _number, check_output

# Explicit allow-list: caller input never determines the service action.
_READS = {
    "GetMetaTableOutput",
    "GetMetaTableProducingTasks",
    "GetTask",
    "GetTaskInstance",
    "GetSnapshot",
    "ListSnapshots",
    "GetNode",
    "ListNodes",
    "ListNodeDependencies",
    "ListUpstreamTasks",
    "ListDownstreamTasks",
    "ListTaskOperationLogs",
    "ListTaskInstanceOperationLogs",
    "ListWorkflowDefinitions",
    "GetWorkflowDefinition",
    "ListPipelineRuns",
    "ListFunctions",
    "GetFunction",
    "ListResources",
    "GetResource",
    "ListDataSources",
}
_INTERNAL = {
    "GetNode": "GetIdeNode",
    "ListNodes": "ListIdeNodes",
    "ListPipelineRuns": "ListDeploymentPipelines",
}


class InspectionAPI:
    def __init__(self, connection, internal):
        self.connection = connection
        self.internal = internal
        self._requests = DataWorksRequests(internal, time)
        self.sources = self._requests.sources

    def read(self, action, **params):
        if action not in _READS or (not self.internal and action == "GetMetaTableProducingTasks"):
            raise ValidationError("Unsupported DataWorks inspection action.")
        if self.internal:
            action = _INTERNAL.get(action, action)
            if "ProjectEnv" in params:
                params["EnvType"] = params.pop("ProjectEnv")
        api = DataWorksOpenAPI(self.connection, internal=self.internal, action=action)
        post = action == "GetMetaTableOutput" or (
            not self.internal and action in {"ListSnapshots", "GetSnapshot"}
        )
        return self._requests.call(api, action, method="POST" if post else "GET", query=params)

    def checked(self, record, **expected):
        if not isinstance(record, dict) or any(
            str(record.get(k)) != str(v) for k, v in expected.items()
        ):
            raise BackendConnectionError(
                "Missing or out-of-scope DataWorks object.", context=self.sources[-1]
            )
        return record

    def page(self, action, field, page, limit, **params):
        if not 1 <= limit <= 100:
            raise ValidationError("Use --limit between 1 and 100.")
        if (
            not self.internal
            and limit < 10
            and action
            in {
                "ListNodes",
                "ListNodeDependencies",
                "ListFunctions",
                "ListResources",
                "ListWorkflowDefinitions",
                "ListPipelineRuns",
            }
        ):
            raise ValidationError(
                "This public DataWorks operation requires --limit of at least 10."
            )
        result = self.read(action, PageNumber=page, PageSize=limit, **params)
        key = (
            "Data"
            if action == "GetMetaTableOutput" or (self.internal and action == "ListDataSources")
            else "PagingInfo"
        )
        container = result.get(key)
        if not isinstance(container, dict):
            raise BackendConnectionError("Missing DataWorks page.", context=self.sources[-1])
        if action == "ListPipelineRuns" and self.internal:
            field = "Deployments"
        total = _number(container.get("TotalCount"))
        number = _number(container.get("PageNumber", page))
        size = _number(container.get("PageSize", limit))
        rows = container.get(field)
        if field not in container and field in ("UpstreamTasks", "DownstreamTasks"):
            rows = container.get("Tasks")
        # Empty pages of these actions may omit the collection on the wire.
        if (
            field not in container
            and total == 0
            and action
            in {"ListTaskInstanceOperationLogs", "ListTaskOperationLogs", "ListDataSources"}
        ):
            rows = []
        # Both dialects may impose an effective size of 20 on node dependencies.
        if action == "ListNodeDependencies" and size == 20:
            limit = size
        if (
            not isinstance(rows, list)
            or not all(isinstance(row, dict) for row in rows)
            or number != page
            or size != limit
            or len(rows) > limit
        ):
            raise BackendConnectionError("Invalid DataWorks page.", context=self.sources[-1])
        for row in rows:
            self._check_row(action, row, params)
        seen = (page - 1) * limit + len(rows)
        more = None
        if total is not None and total >= seen and (len(rows) == limit or total == seen):
            more = total > seen
        return rows, {"page": page, "limit": limit, "total": total, "has_more": more}

    def _check_row(self, action, row, params):
        if action == "GetMetaTableOutput":
            check_output(row, params, self.sources[-1], internal=self.internal)
        elif action == "ListSnapshots":
            self.checked(row, **params)
        elif action == "ListTaskOperationLogs":
            self.checked(row, TaskId=params["Id"])
        elif action == "ListTaskInstanceOperationLogs":
            self.checked(row, TaskInstanceId=params["Id"])
        elif action == "ListDataSources" and self.internal and row.get("Shared") is True:
            # A workspace can consume a shared source owned by another project.
            return
        elif "ProjectId" in params and "ProjectId" in row and action != "ListNodeDependencies":
            self.checked(row, ProjectId=params["ProjectId"])
