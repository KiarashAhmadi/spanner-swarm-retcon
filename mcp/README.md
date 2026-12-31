# Retcon Spanner MCP Server (`retcon-mcp`)

`retcon-mcp` is the only tracked-access gateway for agents and trusted `IMPORT` and `HUMAN` writers. Each server targets one Retcon-attached Cloud Spanner database. Connect any Model Context Protocol (MCP) client over stdio or streamable HTTP. The Python engine is private to the server; there is no standalone client package or public transaction callback.

On Cloud Run, give agents `roles/run.invoker` on the MCP service and a [caller binding](#authentication--caller-binding), not Spanner IAM. Direct writes outside the gateway have no Retcon lineage and are not monitored. For working synchronous and asynchronous HTTP clients, see the [demo client implementations](../demo/src/retcon_demo/portal/mcp_client.py).

## A turn over MCP

After MCP initialization, use `tools/list` to discover available tools. The [agent-only demo](../docs/demo-details.md#run-only-the-agents) seeds `trial1-c42` with `--prefix trial1-`. To read that customer's tier, send these `tools/call` parameters **one call at a time** as a caller allowed to use `agent-10`. Replace `<turn_id>` with the value returned by `begin_turn`.

```json
{"name":"begin_turn","arguments":{"agent_id":"agent-10"}}
```

```json
{"name":"run_demo_customer_tier","arguments":{"turn_id":"<turn_id>","params":{"cid":"trial1-c42"}}}
```

```json
{"name":"commit_turn","arguments":{"turn_id":"<turn_id>"}}
```

The query returns `rows` and `count`. The first read fixes the snapshot for the turn; no transaction stays open while a model thinks. Stage writes and outgoing handoffs with that same `turn_id` before committing. `commit_turn` rechecks quarantine and commits the business changes, lineage, handoff acknowledgements and sends, and turn completion atomically. Keep the returned `step_id` for incident investigation. To discard an open turn, use `abort_turn` instead.

HTTP is stateless: successive calls can reach different replicas because `retcon.PendingTurns` stores the turn. If a commit response is lost, retry `commit_turn` with the **same** principal and `turn_id`, not a new turn. A committed record returns the original `step_id` and `commit_ts` while retained. Do not blindly repeat staging calls.

## Tools

At startup the server builds the table and query tools from `INFORMATION_SCHEMA`, `retcon.TrackedTables`, `retcon.TablePolicies`, and enabled `retcon.NamedQueries`. Restart the process or roll a new Cloud Run revision after catalog changes, then check `tools/list` before switching clients. There is no raw SQL or GQL tool.

- **Turn lifecycle:** `begin_turn`, `commit_turn`, `abort_turn`
- **Reads (per table):** `get_<table>`, `query_<table>`, `aggregate_<table>` (requires a non-empty `where` filter, I11), `vector_search_<table>` (tables with a vector column)
- **Writes (per writable table):** `insert_<table>`, `update_<table>`, `delete_<table>` (omitted for `READ_ONLY_TRACKED` tables). Writable non-key `TIMESTAMP` columns with `OPTIONS (allow_commit_timestamp = true)` accept the write-only marker `{"$commit_timestamp": true}` to record the exact transaction commit timestamp (see [MCP server](../docs/contracts.md#mcp-server)).
- **Named queries (operator-registered):** `run_<name>` takes `turn_id` and the declared `params`. Operators specify the statement, typed parameters, `sources` (key and step columns for each contributing table), and `max_rows` (1–1000) under `queries:` in `retcon.yaml` (commented example in [retcon.example.yaml](../infra/retcon.example.yaml); active examples in [support-swarm.example.yaml](../demo/infra/support-swarm.example.yaml)). Returned source rows are checked for quarantine and recorded in lineage. Invalid or colliding definitions are logged and skipped.
- **Handoffs:** `send_handoff` stages a message in a turn. `receive_handoffs` runs outside a turn; pass the selected `handoff_id` to `begin_turn` to record the dependency and acknowledge it at commit.

Named-schema tables map `.` to `__` in tool names (for example `app.Assets` becomes `get_app__Assets`).

## Structured Tool Errors

Tool failures return `CallToolResult(is_error=True)` with `error`, `retryable`, `stop`, and `message` fields. When `stop` is true, stop processing that turn.

| Error | Retryable | Stop | When |
| :--- | :--- | :--- | :--- |
| `UNAUTHENTICATED` | no | yes | `cloud-run` mode: the Cloud Run ID token header is missing, malformed or unverified, or lacks an `email` claim (I13). |
| `FORBIDDEN_AGENT` | no | yes | `cloud-run` mode: the verified caller is unbound or not allowed to use the requested `agent_id`, step `kind`, consumed handoff `to_agent`, or `receive_handoffs` `to_agent` (I13). |
| `QUARANTINED` | no | yes | An early read check or `commit_turn` hit a quarantined step, row or cancelled handoff (I2). The `OPEN` turn row is deleted so the agent stops rather than retries. |
| `HANDOFF_CONSUMED` | no | yes | Another turn already consumed the handoff. |
| `UNKNOWN_TURN` | no | no | The turn ID is missing, expired, closed for this operation, or owned by another principal. Do not assume a lost commit failed. |
| `READ_ONLY_TABLE` | no | no | A write targeted a `READ_ONLY_TRACKED` table, even if a stale catalog exposed a write tool. |
| `UNBOUNDED_QUERY` | no | no | `aggregate_<table>` was called without a non-empty `where` filter, or `run_<name>` exceeded its `MaxRows` (I11). |
| `DUPLICATE_WRITE` | no | no | The turn already staged a write to the same row. |
| `TRANSACTION_STATE` | no | no | The call is invalid for the turn's current lifecycle state. |
| `TURN_TOO_LARGE` | no | no | Serialized turn state would exceed the 4 MiB UTF-8 limit. |
| `TURN_CONFLICT` | yes | no | Concurrent updates to the same `turn_id` exhausted the 3 optimistic-concurrency retries. |
| `TRANSIENT_ERROR` | yes | no | Transient Spanner error (`Aborted`, `DeadlineExceeded`, `ServiceUnavailable`). Reads and `commit_turn` are safe to retry. |
| `INVALID_ARGUMENT` | no | no | Malformed or missing arguments. |
| `UNKNOWN_TOOL` | no | no | The tool name is not in the catalog. |
| `INTERNAL_ERROR` | no | no | Any other failure, including permanent Spanner errors. |

## Authentication & caller binding

`cloud-run` mode relies on **Cloud Run IAM** to validate the ID token before the request reaches the server. The server reads the verified identity from the forwarded token; it does not independently verify JWT signatures. Keep the service private. `none` assigns all requests the principal `local` and does not enforce caller bindings; use it only for trusted local development.

- `--agent-bindings` / `RETCON_MCP_AGENT_BINDINGS`: JSON object mapping bare lowercased caller emails (no `serviceAccount:`/`user:` prefix) to `{"agents": ["refund-*"], "kinds": ["AGENT"]}`. Agent patterns use case-sensitive glob matching (`fnmatchcase`); `kinds` defaults to `["AGENT"]` and allows only `AGENT`, `HUMAN`, and `IMPORT` (`RETCON` is rejected). Omitting or emptying bindings fails closed in `cloud-run` mode.
- The [Terraform module](../infra/terraform/modules/retcon) instead takes `mcp_agent_bindings` keyed by IAM members (`serviceAccount:<email>` or `user:<email>`). It grants invocation and converts those keys to bare emails for the server. Bind agent identities to `AGENT` only; use separate trusted principals for imports and human edits, as in the [portal configuration](../demo/infra/terraform/live/support-portal/main.tf).
- In `cloud-run` mode, `X-Serverless-Authorization` takes precedence over `Authorization` when both are present (matching Cloud Run), with no fallback if present and empty/malformed. Every turn belongs to the verified `Principal` that began it (`UNKNOWN_TURN` on mismatch), `begin_turn` checks `agent_id`, `kind`, and consumed handoff `to_agent`, and `receive_handoffs` filters returned handoffs to the caller's bound agents.
- `begin_turn` and `commit_turn` emit one single-line structured JSON audit log record on the `retcon_mcp.audit` logger (`event`, `principal`, `agent_id`, `run_id`, `turn_id`, `step_id`, `status`).

## Running

Use [uv](https://docs.astral.sh/uv/) with Python 3.11+ and Application Default Credentials for the **server**. Set the target explicitly: `RETCON_SPANNER_PROJECT` (`--project`), `RETCON_SPANNER_INSTANCE` (`--instance`), and `RETCON_DATABASE` (`--database`). Use an isolated, run-owned database with the [core schema](../schema/README.md) and tracked tables already configured.

Optional environment variables (or equivalent CLI flags):

- `RETCON_MCP_TRANSPORT` / `--transport` — `http` (default) or `stdio`. HTTP serves `/mcp` and `GET /health` on `HOST` / `--host` (default `0.0.0.0`) and `PORT` / `--port` (default `8080`).
- `RETCON_MCP_TURN_TTL_SECONDS` / `--turn-ttl-seconds` — open turn lifetime from creation (default `1800` seconds).
- `RETCON_MCP_AUTH_MODE` / `--auth-mode` — `cloud-run` (HTTP default) or `none` (stdio default).
- `RETCON_MCP_AGENT_BINDINGS` / `--agent-bindings` — JSON caller-to-agent bindings map.

From the repository root, choose **one** transport. For a trusted local HTTP client, bind only to loopback. This example leaves ports 8080 and 8081 free for the coordinator and dashboard:

```bash
(cd mcp && uv run retcon-mcp --transport http --host 127.0.0.1 --port 8082 --auth-mode none)
```

Connect to `http://127.0.0.1:8082/mcp`; `GET /health` returns `{"status":"ok"}`. For stdio, have the MCP host launch the server instead:

```bash
(cd mcp && uv run retcon-mcp --transport stdio --auth-mode none)
```

## Container Build

With the [build infrastructure](../infra/README.md) configured and target project verified, run [build-images.sh](../infra/build-images.sh) from the repository root. It builds in Google Cloud Build (no local Docker) and publishes an immutable `@sha256:...` digest to Artifact Registry:

```bash
./infra/build-images.sh --images mcp
```

[deploy_inputs.py](../infra/deploy_inputs.py) stages the self-contained `mcp/` context for [cloudbuild.yaml](cloudbuild.yaml) and [Dockerfile](Dockerfile). Building does not deploy the service. Follow the [deployment guide](../infra/README.md#step-4-building-images--deploying-deploysh--teardownsh) to deploy the pinned digest. After a catalog change, roll a new revision and check `tools/list` and caller bindings before switching clients.

## Verification

Demonstrate changed turn behavior on the [persistent dev stack](../demo/infra/README.md#persistent-development-stack). For row-key changes, run `(cd mcp && uv run pytest -q tests/test_rowkey.py::test_rowkey_golden_vectors)` from the repository root and compare with the [Go check](../e2e/README.md#running). Both codecs must match the [shared vectors](../schema/rowkey_vectors.json).
