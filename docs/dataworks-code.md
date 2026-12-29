# MaxC DataWorks Read-Only Inspection Commands

The DataWorks inspection commands provide a read-only workflow for locating producers, confirming exact entities, inspecting code and snapshots, and checking related metadata. Commands use standalone `maxc`; every command supports `--json` for structured output.

## Find a table producer

```bash
maxc dataworks table code <project.table> --resolve-node --json
```

This finds table producers and reads the current production script. `--resolve-node` also looks for the matching development node; it does not guarantee a unique match.

Specify the MaxCompute project separately or identify the table by its exact DataWorks ODPS GUID:

```bash
maxc dataworks table code <table> --project <project> --resolve-node
maxc dataworks table code --table-guid <exact-table-guid> --resolve-node
```

Include the schema in the GUID when applicable.

The table commands use the project in `project.table` even if your configured project differs. An explicit `--project` must agree with that name. For a schema-qualified table, use `--table-guid`.

When several tasks write the table, check the candidates and select the intended producer by task ID. The command checks the output history again and verifies the task against its instance. Add a known development node ID to confirm its workspace and task without scanning the node list.

```bash
maxc dataworks table code <project.table> --task-id <task-id> --node-id <node-id>
```

## Scripts and Snapshot Diffs

Keep the retrieval scopes separate: `table code` and `task code` read current production scripts; `node code` reads a development script or snapshot; `instance code` reads the script reported by an instance. The service does not guarantee that this is the final expanded SQL.

```bash
maxc dataworks task code --task-id <task-id>
maxc dataworks instance code --instance-id <instance-id>
```

The first reads the current production task script; the second reads that instance’s reported script.

```bash
maxc dataworks node code --workspace-id <workspace-id> --node-id <node-id>
```

Without `--snapshot-id`, this reads the current development script, not the latest deployed snapshot.

```bash
maxc dataworks node versions --workspace-id <workspace-id> --node-id <node-id> --type Deployed
maxc dataworks node versions --workspace-id <workspace-id> --node-id <node-id> --type Saved
maxc dataworks node code --workspace-id <workspace-id> --node-id <node-id> --snapshot-id <snapshot-id>
```

The first two commands list `Deployed` and `Saved` snapshots respectively (`Deployed` is the default `--type`; `UnDeployed` is also available). Choose a snapshot ID from either result and pass it to `node code --snapshot-id` to read exactly that deployed or saved version.

```bash
maxc dataworks node diff --workspace-id <workspace-id> --node-id <node-id> --from <base-snapshot-id> --to <target-snapshot-id>
```

This compares the explicit base snapshot in `--from` with the explicit target snapshot in `--to` for the same node. A diff exposes source changes between those snapshots; it does not prove runtime execution or identify the expansion used by a particular instance.

## Explicit ID Checks and Related Metadata

After discovery, use explicit IDs to inspect a known entity exactly. Check a production task's upstream dependencies and its operation records:

```bash
maxc dataworks task dependencies --task-id <task-id> --direction up
maxc dataworks task operations --task-id <task-id> --date <YYYY-MM-DD>
```

For a known instance, retrieve its available operation history:

```bash
maxc dataworks instance operations --instance-id <instance-id> --date <YYYY-MM-DD>
```

`--date` is optional on both operations commands and defaults to the service's current day (UTC+08). Operation records are corroborating metadata only: their presence does not establish any execution outcome that you have not independently observed.

Finally, look up resources in a workspace or retrieve one resource's metadata:

```bash
maxc dataworks resource list --workspace-id <workspace-id> --page <page> --limit <limit>
maxc dataworks resource get --workspace-id <workspace-id> --resource-id <resource-id>
```

Pagination starts at page 1, with a default limit of 10 and a maximum limit of 100 (some public lists require a minimum of 10).

For table and column lineage and output history, use `dataworks table lineage`, `dataworks column lineage` and `dataworks table outputs`. Existing catalog paths remain available. The access guide lists required permissions.

## Coverage and private files

Table discovery checks seven calendar days in UTC+08 by default. Set both `--start-date` and `--end-date` to change the window. Automatic scans check up to 150 records per lookup. The group environment reads IDE nodes in pages of 20 to limit response size. If the result is partial, narrow the window or inspect the explicit paged lists. For a known candidate, pass `--node-id` to `dataworks table code` to verify its workspace and task directly. A mismatch fails closed. With `--resolve-node`, an unavailable development mapping leaves the verified production script available. Older workspaces may not support node lookup. A snapshot delivered only by signed URL requires separate retrieval.

Use `--output-file new.sql` with a code command to save the full script privately. The destination must be new. Standard output then contains metadata, the digest and the file path. Treat scripts and diffs as sensitive and never execute retrieved text automatically.
