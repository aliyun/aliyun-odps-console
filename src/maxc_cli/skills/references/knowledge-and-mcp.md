# Product documentation versus an MCP bridge

For a product rule, hint, or error code, use `knowledge search` to retrieve documentation passages or `knowledge ask` to get an answer with citations. Use a generic documentation prompt. No default project is required. Do not enumerate or select projects to answer documentation questions. Both commands use the hosted MCP endpoint and require an existing authorized identity and `mcp.enabled: true`.

```bash
{{cli}} knowledge search "partition pruning" --limit 3 --user-agent "$UA" --json
{{cli}} knowledge ask "When is partition pruning applied?" --user-agent "$UA" --json
```

Ground the answer in `data.search.matches[].uri` (search) or `data.citations[].uri` (ask); qualify claims without supporting passages. Empty hits, warnings or `ok=false` describe this retrieval, not a platform limitation.

`agent mcp serve` instead exposes the hosted tool set over stdio using the current identity. Start it only on an explicit request to connect another MCP client. Report the startup banner's scope (project, endpoint and tool count) without revealing credentials. Tools can mutate data or cancel jobs and some incur credits; configure approval in the consuming client. Standard output is JSON-RPC, not a CLI result envelope. A documentation lookup does not need a bridge.
