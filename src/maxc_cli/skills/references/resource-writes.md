# MaxCompute resource writes

Discover the exact command with `maxc agent manifest --command project.description.update --json`.
Use the command's `request_schema` for the JSON input. Use `--request-json` for a single literal
object or `--request-file` for a file. The request names the exact resource and the desired change.

For example, to update a description after separately reading the project and confirming its new value:

```bash
maxc project description update --request-json '{"project_name":"<project>","comment":"<confirmed-description>"}' --allow-write --json
```

Every resource write requires explicit `--allow-write`. Submit only the confirmed action and parameters.
The managed MaxAgent CLI will ask the user to approve the exact request. If the user denies the change,
report that outcome and stop. MaxCompute authorizes the caller on the existing OpenAPI.

A source request ID identifies the write response. Always read the original resource independently to
confirm the resulting state. After a timeout or uncertain response, read back before proposing any
further write. For Quota and schedule updates, preserve the original resource identity and version
fields, and verify every affected object after a batch change.

Use `maxc quota schedule maxagent update` for both the initial daily schedule and later edits.
Read the current schedule first and submit the full desired list, including any rules you
want to keep. After approval, read it back with `maxc quota schedule maxagent get`.
