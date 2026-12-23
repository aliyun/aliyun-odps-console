# Remote semantic packages

Use `{{cli}} semantic package` for account-scoped Catalog packages. `semantic annotation`
manages local annotations and never silently synchronizes with a remote package.
Read the live help/manifest before choosing arguments.

## Discover and read

Omit `--namespace` to resolve it from verified authenticated account identity.
If discovery cannot prove the parent account, pass an independently verified
main-account ID; neither a standalone RAM principal ID nor a project tenant ID
is interchangeable with this namespace. `auth whoami` exposes the resolution
under `data.identity.semantic_namespace` and its source. The active authentication and Catalog endpoint
select the caller and region. Follow `nextPageToken` with `--page-token` until
the intended exact name is found. Authorization remains server-enforced.

```bash
{{cli}} semantic package list --namespace <account_id> --user-agent "$UA" --json
{{cli}} semantic package get <name> --namespace <account_id> --source PUBLISHED --revision <revision> --user-agent "$UA" --json
```

`get` returns complete editable sections and version metadata; a missing
USER_DRAFT returns a first-draft template from the object's data scope. A missing
Published or Suggestions version fails. `revisions` enumerates at most the most
recent 20 publication summaries. Reading an older immutable revision does not
promise that DataBridge can search/analyze that revision.

Use `get --sections dataReferences,glossary` for a bounded projection. Use
`--compare-to SYSTEM_SUGGESTIONS` with a different primary source to compare two
versions of the same package. Pass `--expected-spec-id` when continuing on a
previously observed object. Use `get --overview` for the package identity and
its available version IDs. Add `--metadata-only` to get section names and
hashes without their content.

`semantic context search --query <query>` discovers Published packages within
the account's visible Catalog page. Add `--project`, `--schema`, `--table` or
repeat `--tables` to restrict the search. For a fixed context use
`--name <name> --expected-spec-id <id> --revision <revision>`. Run the returned
`readNext.argv` to continue one omitted section with the same namespace, package,
revision and section hash. If `continuationUnavailable` is returned, report that
the section exceeds the budget. Use `incomplete` and section coverage when
judging whether there is enough context.

## Create and edit

Use `--table PROJECT.TABLE` or `--table PROJECT.SCHEMA.TABLE` for each of 1–20 distinct
physical tables. Verify the account, package name and complete scope before the
user-authorized create. This step creates an unpublished package without a Draft.

```bash
{{cli}} semantic package create sales --table demo.sales.orders --table demo.sales.users --description 'Order facts' --tag finance --yes --allow-write --user-agent "$UA" --json
```

For metadata or scope changes, pass `--description`, repeated `--tag`, `--clear-tags`
or repeated `--table` directly. Tags and tables each replace their complete list.
An existing Draft keeps its content. A first Draft starts with the selected scope.
Review `changes` from `diff` and save the returned `planDigest`. Only after approval,
repeat the same edits with `apply`, the reviewed digest and both confirmations.
If anything changes, review a fresh diff.

```bash
{{cli}} semantic package diff sales --description 'Daily order facts' --user-agent "$UA" --json
{{cli}} semantic package apply sales --description 'Daily order facts' --plan-digest "$PLAN_DIGEST" --yes --allow-write --user-agent "$UA" --json
```

For edits to content sections, use the exported document in place of the edit flags.

1. Export USER_DRAFT to a new file. A new package yields `revisionId: null`.
2. Edit only `object` and `content`. Keep identity, endpoint, source and revision
   unchanged. Preserve all unrelated entries and nested fields of each supplied
   section. An omitted top-level section stays unchanged; an explicit empty
   array clears it. `dataReferences` must remain nonempty. To import other
   content, copy only reviewed sections into a fresh target USER_DRAFT export.
3. Run `diff`, review its complete `changes`, and record `planDigest`. The digest
   binds this file to the observed target and revision. Metadata/dataScope
   updates have no server-side CAS; a preflight check cannot remove that race.
4. After authorization for that exact plan, run `apply` with its digest and
   `--yes --allow-write`. Success includes the new revision and verified content SHA-256.
   On conflict, export again, reconcile the changes, and review a new diff.

```bash
{{cli}} semantic package export <name> --namespace <account_id> --output draft.json --user-agent "$UA" --json
{{cli}} semantic package diff <name> --namespace <account_id> --file draft.json --user-agent "$UA" --json
{{cli}} semantic package apply <name> --namespace <account_id> --file draft.json --plan-digest <reviewed_digest> --yes --allow-write --user-agent "$UA" --json
```

The portable `maxc.semantic/v1` document strips server-generated `tableId` from
physical references; identity stays in its separate envelope. Existing unknown
nested fields are preserved. Unknown top-level content sections fail closed.
Local content hashes describe normalized editable JSON, not server section-hash
canonicalization. Exports use owner-only files and reject symlink/reparse paths.
New files are published by hard link where supported. Otherwise an exclusive
copy protects existing files but may be visible while being written. Replacing
a file requires explicit `--overwrite`. Prefer a real existing
working directory over a symlink such as macOS `/tmp`.

## Publish and delete

Publication is separate from saving Draft. Review physical table/field/type
references, metric definitions, joins, SQL validity and trusted-query provenance
before proposing publication. Server acceptance checks structure/internal
references and is not evidence of business correctness or executed SQL. Keep
unreviewed query provenance untrusted. User Draft is the default source.
For explicitly authorized publication of reviewed System Suggestions, add
`--source SYSTEM_SUGGESTIONS` and use that version's revision ID.

After the user authorizes the exact Draft revision, publish with both its
`--expected-spec-id` and `--expected-revision`, plus `--yes --allow-write`. The command verifies
the resulting immutable Published content. Preserve the receipt. If the response
is `SEMANTIC_WRITE_UNCERTAIN`, inspect that object and publication history before
any retry: the server has no publish idempotency key.

## Generate and review suggestions

1. Run `semantic suggestions generate <name> --selection auto` to identify the
   package's linked scan or a required selection. Confirm the exact strategy
   and use `--yes --allow-write` to trigger an existing scan or create the selected scan.
   For creation supply the `--data-scan-name` and `--execution-project`.
2. Observe the same scan using `semantic suggestions status <scan>`. When the
   accepted or previously observed job ID is available, pass `--job-id`
   and continue with the returned cursor until that exact job is found.
3. Read the exact suggestions and current Draft. After review and authorization,
   run `semantic suggestions apply <name> --expected-suggestions-revision <id>
   --sections <comma-separated-sections> --yes --allow-write`. Include
   `--expected-draft-revision` when a Draft exists. Verify the returned Draft
   revision and the applied sections.

Delete requires a fresh `specId`, exact-target authorization and
`--expected-spec-id ... --yes --allow-write`. It is deletion, not archival. The server identity
guard protects a subsequently recreated object with the same name.

## Completion

A successful edit requires readback at the returned Draft revision. A successful
publish requires matching immutable content and source revision. For cross-client
acceptance, read the same `specId` and Published revision through DataAgent or the
console. Command success alone does not prove a deployment, permanent retention,
or historical-version search. Service-side validation, compilation and approval
use their owning workflows.

### Column lineage

Use `semantic package get <name> --lineage --source PUBLISHED --json` for the current graph. Select `USER_DRAFT` or `SYSTEM_SUGGESTIONS` explicitly when requested. Use `--lineage-page-size 100` and the next offset with the same `--expected-revision`, or select a known node index with `--lineage-node`. Use `semantic package export <name> --include-lineage --output draft.json` before editing a graph and the existing reviewed diff/apply workflow. An omitted graph preserves it. An explicit null clears it.

Use `semantic suggestions generate --selection create-new --generation-scopes LINEAGE` with the exact package ID, DataScan name and project. Pass dates as a UTC half-open window using `--lineage-start-date` and `--lineage-end-date-exclusive`. Preview first. Generate and apply using the same reviewed identifiers and approvals, then publish the exact Draft revision with `--include-lineage` to check graph readback.
