# Request DataWorks access

For a permission question, give the user the relevant request steps without making a cloud call. Skip this workflow for ordinary MaxCompute table descriptions, SQL and job inspection.

| Requested read | MaxC command | DataWorks API |
| --- | --- | --- |
| Table production script | `dataworks table code` | GetMetaTableOutput, GetTaskInstance, GetTask. Internal empty history may require GetMetaTableProducingTasks. Node resolution adds ListNodes/GetNode (ListIdeNodes/GetIdeNode internally). |
| Version list and code | `dataworks node versions/code/diff` | ListSnapshots and GetSnapshot, or GetNode for the development script |
| Task and instance scripts or changes | `dataworks task code/operations`, `dataworks instance code/operations` | GetTask, GetTaskInstance, ListTaskOperationLogs, ListTaskInstanceOperationLogs |
| Upstream or downstream tables | `dataworks table lineage` | [GetMetaTableLineage](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-getmetatablelineage) |
| Historical task and instance records for a table | `dataworks table outputs` | [GetMetaTableOutput](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-getmetatableoutput) |
| Upstream or downstream fields | `dataworks column lineage` | [GetMetaColumnLineage](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-getmetacolumnlineage) |
| Workspace discovery and details | `dataworks workspace list/get` | `ListProjectsOfMember` internally or [ListProjects](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2024-05-18-listprojects) for public tenant scope, then `GetProject` |
| Find tasks and check instances | `dataworks task list`, `dataworks instance list/get` | `ListTasks`, [ListTaskInstances](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2024-05-18-listtaskinstances), `GetTaskInstance` |
| Direct instance dependencies | `dataworks instance dependencies` | `ListUpstreamTaskInstances` or `ListDownstreamTaskInstances` |
| Trace or compare scheduling cycles | `dataworks instance trace/compare` | Instance detail and direct dependency reads above, `ListTaskInstances` for date lookup, optional `GetBaseline` and `GetBaselineStatus` for delivery commitments, and `GetTaskInstanceLog` for SQL candidates. Starting from a job also needs MaxCompute source XML access. Two saved trace files require no cloud calls. |
| Existing quality checks | `dataworks quality scans/runs/get` | [ListDataQualityScans](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2024-05-18-listdataqualityscans), `ListDataQualityScanRuns`, `GetDataQualityScanRun` |

Use the selected account, region and target. Check the installed command with `{{cli}} agent manifest --command catalog.table.lineage --json`, replacing the path with the relevant command. Local discovery and a successful MaxCompute login cannot establish DataWorks access.

## Public cloud

Ask the account administrator to review the authorization tables in the linked DataWorks API docs for the selected RAM user or role. Request the needed reads together and confirm visibility of the target with the workspace administrator. The API names above identify operations. Do not infer a RAM policy from them or grant a wildcard policy automatically.

If identifiers are missing, include the relevant discovery reads in the same request. These are optional DataWorks OpenAPI lookups outside the MaxC commands above.

- Starting with a MaxCompute project, use [GetMetaDBInfo](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-getmetadbinfo) with `AppGuid=odps.<project>`. Check `Data.ProjectId` and `Data.EnvType` against the intended workspace and environment. A workspace with the same name can point elsewhere.
- Starting with a workspace, [ListCalcEngines](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-listcalcengines) can confirm the ODPS binding. Check the region, environment and `EngineInfo.projectName`. Keep connection details private.
- For table and column identifiers, use [GetMetaDBTableList](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-getmetadbtablelist) and [GetMetaTableColumn](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2020-05-18-getmetatablecolumn). Copy `TableGuid` and `ColumnGuid` exactly, including any schema.

An example request for both reads is “Please enable DataWorks table lineage and output history for my current RAM role in the specified region and workspace. I need to trace dependencies and check recent output for the named table. No changes to data or scheduling are needed.” Include the actual scope through the approved request channel. Never include credentials.

## Internal mode

Use the internal DataWorks OpenAPI access console with the actual calling identity. Follow the internal ODPS Skill's batch request guide if available. Compare the required API names with active grants and pending requests. For a known table, select the missing reads above together. For discovery or operational diagnosis, include only the additional reads needed for that workflow. Have the account holder review the terms and submit. Wait until the relevant grants are active before calling DataWorks.

Use only an approved DataWorks OpenAPI host in `MAXCOMPUTE_DATAWORKS_ENDPOINT`. Never substitute a MaxCompute endpoint or change identity or environment to retry a denial.

## Verify access

Run the requested [catalog](command-patterns.md#trace-a-table-in-dataworks) or [DataWorks](dataworks.md) read with a small first page where applicable. For output history use a known date window. Check `status`, `data.source`, pagination and warnings. A successful empty page confirms only that the page was read. If denied, report the affected operation, sanitized upstream code and request ID. Check API grants separately from workspace and table permissions. A generic HTTP 403 alone does not identify the missing permission.

## Periodic node changes

For requested changes, scope permissions to the workspace and each authorized phase. Node reads use GetIdeNode internally and GetNode on public cloud. Saves need CreateNode or UpdateNode and readback. Offline sync uses a DI development node. Internal publication uses CreateDeployment, GetDeploymentPipeline and ExecDeploymentStage. Public publication uses CreatePipelineRun, GetPipelineRun and ExecPipelineRunStage. Verification also needs GetTask for production. Keep IDE node, deployment and scheduler task identifiers separate.
