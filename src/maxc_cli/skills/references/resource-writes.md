# MaxCompute resource writes

Read the exact target first. Check the command's `-h` for the required resource identifiers,
change options and confirmations. Use `--json` for the response envelope.

For example, after the user has confirmed the project and new description, run the following
command with the reviewed values.

```bash
{{cli}} project description update --project "$PROJECT" --description "$DESCRIPTION" --allow-write --json
```

Every resource write requires explicit `--allow-write`. Submit only the confirmed action and parameters.
The managed MaxAgent CLI will ask the user to approve the exact request. If the user denies the change,
report that outcome and stop. MaxCompute checks the caller's permissions at the selected service.

A source request ID identifies the write response. Always read the original resource independently to
confirm the resulting state. After a timeout or uncertain response, read back before proposing any
further write. For Quota and schedule updates, preserve the original resource identity and version
fields, and verify every affected object after a batch change.

## Security commands

When the user supplies a MaxCompute security command, send the exact command to the
project authorization service with `permission execute`. Use the typed permission reads
for ordinary lookups. This entry requires `--allow-write` even for a read. Confirm the
project and the complete command first. MaxAgent also requires approval for each call.
Pass a single quoted command without comments. Do not use `query` or `--force`.

For example, after confirming the existing Package, table, and default privileges:

```bash
{{cli}} permission execute --project "$PROJECT" --command 'ADD TABLE orders TO PACKAGE share_pkg' --allow-write --json
{{cli}} permission package get share_pkg --project "$PROJECT" --json
```

Preserve omitted privileges and explicit privileges as written. Check the readback
before continuing. A project allowed to install a Package still needs to install it.

## Quota schedules

Read the current schedule with `{{cli}} quota schedule get --quota analytics --json`.
The initial schedule and later updates both replace the full list. Check each plan name and
include every switch to keep. A confirmed two-switch schedule could use the following command.

```bash
{{cli}} quota schedule update --quota analytics --daily 08:00 UTC+8 day --daily 20:00 UTC+8 night --allow-write --json
```

Use at most one `--once PLAN`. Use `--clear` alone only when removal of every switch is approved.
After the write, read back the same Quota with `quota schedule get`.

## Existing automation

Where listed by `-h`, `--request-json` and `--request-file` each accept one legacy typed
object up to 96 KiB. Use one input method per command. Keep the same approval and read-back
steps. For the legacy field schema, inspect `request_schema` in
`{{cli}} agent manifest --command project.description.update --json`.
