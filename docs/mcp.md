# Read-only MCP endpoint

`POST /mcp` is disabled by default. To enable it, add this to the `melt serve`
TOML config and restart:

```toml
mcp_enabled = true
# Optional. Leave empty for native clients that do not send Origin.
mcp_allowed_origins = ["https://hf.example.com"]
```

The same keys work under `services.meltingface.settings` in the NixOS module.
The environment equivalents are `MELT_MCP_ENABLED=true` and, if needed,
`MELT_MCP_ALLOWED_ORIGINS='["https://hf.example.com"]'`.

Use exact HTTP(S) origins (scheme, host, optional port; no path or trailing
slash). A request with an `Origin` header is rejected unless the origin is in
the allowlist. Native clients can omit `Origin`. This is not a CORS allowlist:
cross-origin browser calls are not supported. Keep the service on loopback
for local use. For remote use, use HTTPS and restrict access at the proxy. Do
not configure the proxy to log authorization headers, URLs with query strings,
or request bodies, or to strip the `Origin` header.

## Connect a client

Create a dedicated `read` token for an account that has only the required repo
access. Do not use a site-admin account unless the client needs site-wide read
visibility. In the browser use **Settings → Access tokens**, or use the CLI as
the service account:

```sh
melt admin token create --data-dir /var/lib/meltingface --username automation --name mcp --scope read
```

Store the printed token in the client's secret store. Configure the MCP client
for **Streamable HTTP** at `https://hf.example.com/mcp` with an
`Authorization: Bearer <read-token>` header on **every** request. Write tokens,
Basic auth, cookies and query-string credentials are not accepted. Existing token
expiry, revocation, disabled-user checks and repo grants apply to every request.
To revoke the example token:

```sh
melt admin token revoke --data-dir /var/lib/meltingface --username automation --name mcp
```

The transport is stateless and uses JSON responses; it does not issue session IDs
or open an SSE stream. A client sends `Accept: application/json, text/event-stream`
and `Content-Type: application/json` on POST, negotiates a version with
`initialize`, sends `notifications/initialized`, and uses the negotiated
`MCP-Protocol-Version` header thereafter. Supported versions are `2025-11-25`,
`2025-06-18`, and `2025-03-26`. There is no OAuth discovery or legacy HTTP+SSE
endpoint. Use a client that supports configuring static Bearer headers.

## Tools and limits

| Tool | Arguments | Result |
| --- | --- | --- |
| `local_search` | `query`, optional `repo_type` and `limit` | Readable local repo IDs and basic metadata. Matches word prefixes in the repo ID only; newest updated first. No card, tag or upstream search. |
| `repo_inspect` | `repo_type`, `repo_id` | Basic metadata and the published commit on the local default branch (`sha: null` if the branch has no commit). |
| `mirror_status` | `repo_type`, `repo_id` | Local mirror state and last successful sync in Unix seconds, or `mirror: null` for a non-mirror. |

`repo_type` is `model` or `dataset`. `repo_id` accepts `namespace/name` and
legacy bare names. Successful tool results contain JSON in a text content item.
Inaccessible private repos look like missing repos. Search omits inaccessible
gated or disabled repos as well. No tool returns files, filesystem paths, raw
cards, job payloads/errors, upstream locations or upstream credential refs.
None fetches upstream, updates a repo or changes a mirror.

Requests are capped at 16 KiB, search queries at 256 bytes, and search results at
25 repos (default 10). There is one global budget of 60 requests per second and
eight concurrent requests, with a five-second processing deadline and a
separate audit deadline of five seconds. A timed-out blocking Git read keeps
its Git slot until it exits; at most eight Git reads can run or wait for a worker.
The endpoint uses the existing `audit_log` (`action = 'mcp.request'`), recording
a numeric account ID when known, a fixed operation category, outcome and HTTP
status. It does not log tokens, request IDs, arguments or repo names. Over-budget
requests are logged in the process log instead of queuing more audit writes.
Successful responses require a successful audit write.
Audit records are the only persistent changes made by the endpoint; it does
not update token last-used timestamps.

## Verify with an isolated fixture

With an existing `melt` binary, run from the repo root:

```sh
MELT_BIN="$PWD/target/debug/melt" uv run --no-project \
  --with 'mcp==1.26.0' --with 'httpx==0.28.1' --with 'pytest==8.4.2' \
  pytest -q tests/mcp
```

The suite uses the official MCP Python client, a temporary SQLite database and
bare Git repos on loopback. It checks handshake and tool calls, permissions,
revocation, redaction and audit records, and does not contact a real upstream.
