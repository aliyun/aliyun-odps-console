"""The development RPC dialect is selected once per invocation. No write fallback."""

import json
import time

from ..exceptions import BackendConnectionError
from .dataworks import DataWorksOpenAPI, DataWorksRequests


class DevelopmentAPI(DataWorksOpenAPI):
    def __init__(self, connection, *, internal, workspace):
        super().__init__(connection, internal=internal, action="CreateNode")
        self.internal = internal
        self.workspace = workspace
        self._requests = DataWorksRequests(internal, time)
        self.sources = self._requests.sources

    def _rpc(self, action, *, query=None, form=None):
        write = form is not None
        return self._requests.call(
            self, action, query=query, form=form, method="POST" if write else "GET", write=write
        )

    def _scoped(self, result, key, identifier):
        obj = result.get(key)
        if (
            not isinstance(obj, dict)
            or str(obj.get("ProjectId")) != str(self.workspace)
            or str(obj.get("Id")) != str(identifier)
        ):
            raise BackendConnectionError(
                "Missing or out-of-scope DataWorks response.", context=self.sources[-1]
            )
        return obj

    def node(self, node_id):
        result = self._rpc(
            "GetIdeNode" if self.internal else "GetNode",
            query={"ProjectId": self.workspace, "Id": node_id},
        )
        return self._scoped(result, "Node", node_id)

    def save(self, spec, node_id):
        form = {
            "ProjectId": self.workspace,
            "Spec": json.dumps(spec, ensure_ascii=False, separators=(",", ":")),
        }
        if node_id is None:
            result = self._rpc("CreateNode", form=dict(form, Scene="DATAWORKS_PROJECT"))
            identifier = str(result.get("Id"))
            if (
                identifier.isascii()
                and identifier.isdecimal()
                and 0 < len(identifier) <= 20
                and int(identifier) > 0
            ):
                return int(identifier)
        elif self._rpc("UpdateNode", form=dict(form, Id=node_id)).get("Success") is True:
            return node_id
        raise BackendConnectionError(
            "Node save outcome unknown. Inspect the workspace before retrying.",
            context=self.sources[-1],
        )

    def submit(self, node_id):
        form = {
            "ProjectId": self.workspace,
            "Type": "Online",
            "ObjectIds": json.dumps([str(node_id)]),
        }
        if not self.internal:
            form["RunMode"] = "Normal"
        return self._rpc(
            "CreateDeployment" if self.internal else "CreatePipelineRun", form=form
        ).get("Id")

    def pipeline(self, identifier):
        result = self._rpc(
            "GetDeploymentPipeline" if self.internal else "GetPipelineRun",
            query={"ProjectId": self.workspace, "Id": identifier},
        )
        return self._scoped(result, "Pipeline", identifier)

    def advance(self, identifier, code):
        result = self._rpc(
            "ExecDeploymentStage" if self.internal else "ExecPipelineRunStage",
            query={"ProjectId": self.workspace},
            form={"Id": identifier, "Code": code},
        )
        if result.get("Success") is not True:
            raise BackendConnectionError(
                "Stage outcome unknown. Check deployment status before retrying.",
                context=self.sources[-1],
            )

    def production(self, task_id):
        env = "EnvType" if self.internal else "ProjectEnv"
        result = self._rpc("GetTask", query={"Id": task_id, env: "Prod"})
        task = self._scoped(result, "Task", task_id)
        if task.get(env) != "Prod":
            raise BackendConnectionError(
                "Cannot confirm production task environment.", context=self.sources[-1]
            )
        return task
