# Retcon Spanner MCP Server (`retcon-mcp`)

Model Context Protocol (MCP) server exposing any Retcon-attached Cloud Spanner database to MCP-compatible agent frameworks (ADK, LangGraph, CrewAI, or non-Python agents) and — under [D38](../docs/decisions.md) (M13) — serving as the sole tracked-access gateway for all callers, including trusted `IMPORT` and `HUMAN` backends (D25, D31, D38). The underlying Python engine lives privately under `mcp/src/retcon_mcp/_internal/` (never re-exported; see [D38](../docs/decisions.md)). In-flight turn state is persisted in `retcon.PendingTurns` (no in-process turn state or handoff cache), and the streamable HTTP transport defaults to stateless (`stateless_http=True`) so successive calls for a turn can land on different instances.

## Tools

All tools are generated dynamically from `INFORMATION_SCHEMA`, `retcon.TrackedTables`, `retcon.TablePolicies`, and enabled `retcon.NamedQueries`. No raw SQL tool is exposed.

- **Turn lifecycle:** `begin_turn`, `commit_turn`, `abort_turn`
- **Reads (per table):** `get_<table>`, `query_<table>`, `aggregate_<table>` (requires a non-empty `where` filter, I11), `vector_search_<table>` (tables with a vector column)
- **Writes (per writable table):** `insert_<table>`, `update_<table>`, `delete_<table>` (omitted for `READ_ONLY_TRACKED` tables). Writable non-key `TIMESTAMP` columns with `OPTIONS (allow_commit_timestamp = true)` accept the write-only marker `{"$commit_timestamp": true}` to record the exact transaction commit timestamp (see [docs/contracts.md](../docs/contracts.md) §14.1).
- **Named queries (operator-registered, D32):** `run_<name>({turn_id, params?})` generated for each valid enabled row in `retcon.NamedQueries` (managed via `queries:` in `retcon.yaml`). Runs via `turn.sql(..., max_rows=MaxRows)` so every declared source row is recorded in lineage and checked for quarantine (`I1`, `I2`); invalid, malformed, or colliding entries are logged as errors and skipped without crashing startup.
- **Handoffs:** `send_handoff`, `receive_handoffs`

Named-schema tables map `.` to `__` in tool names (for example `app.Assets` becomes `get_app__Assets`).

## Structured Tool Errors

Tool failures return `CallToolResult(is_error=True)` with JSON payload `{"error", "retryable", "stop", "message"}`:

- `UNAUTHENTICATED` (`retryable: false`, `stop: true`) — returned in `cloud-run` auth mode when the Cloud Run ID token header is missing, malformed, unverified, or lacks an `email` claim (`I13`).
- `FORBIDDEN_AGENT` (`retryable: false`, `stop: true`) — returned in `cloud-run` auth mode when the verified caller is unbound or not allowed to use the requested `agent_id`, step `kind`, consumed handoff `to_agent`, or explicit `receive_handoffs` `to_agent` (`I13`).
- `QUARANTINED` (`retryable: false`, `stop: true`) — returned when an early read check or `commit_turn` hits a quarantined step, row, or cancelled handoff (`I2`); the active `OPEN` turn row is deleted so the agent stops rather than retries.
- `READ_ONLY_TABLE` — returned if a stale tool cache attempts to write to a `READ_ONLY_TRACKED` table and is rejected by the internal engine's `ReadOnlyTableError`.
- `UNBOUNDED_QUERY` — returned when `aggregate_<table>` is invoked without a non-empty `where` filter or when `run_<name>` exceeds its configured `MaxRows` (`I11`).
- `TURN_CONFLICT` (`retryable: true`, `stop: false`) — returned when concurrent updates to the same `turn_id` exhaust the 3 optimistic-concurrency retries.
- `TRANSIENT_ERROR` (`retryable: true`, `stop: false`) — returned on transient Cloud Spanner errors (`Aborted`, `DeadlineExceeded`, `ServiceUnavailable`) so callers can safely retry idempotent reads or `commit_turn` without releasing reservations; permanent Spanner errors remain `INTERNAL_ERROR` (`retryable: false`).
- `TURN_TOO_LARGE` (`retryable: false`, `stop: false`) — returned when serialized pending turn state would exceed the 4 MiB UTF-8 limit.
- `LEGACY_ACTION_TURN` (`retryable: false`, `stop: true`) — returned when a persisted `OPEN` turn in `retcon.PendingTurns` contains a legacy staged external action from an older `retcon-mcp` (D34); nothing is read, staged, or committed and the row remains `OPEN` until the caller explicitly invokes `abort_turn`.

## Authentication & Caller Binding (D30, I13)

- `--auth-mode` / `RETCON_MCP_AUTH_MODE`: `cloud-run` (default for `--transport http`) or `none` (default for `--transport stdio`; caller principal is `local`).
- `--agent-bindings` / `RETCON_MCP_AGENT_BINDINGS`: JSON object mapping bare lowercased caller emails (no `serviceAccount:`/`user:` prefix) to `{"agents": ["refund-*"], "kinds": ["AGENT"]}`. Agent patterns use case-sensitive glob matching (`fnmatchcase`); `kinds` defaults to `["AGENT"]` and allows only `AGENT`, `HUMAN`, and `IMPORT` (`RETCON` is rejected). Omitting or emptying bindings fails closed in `cloud-run` mode.
- In `cloud-run` mode, `X-Serverless-Authorization` takes precedence over `Authorization` when both are present (matching Cloud Run), with no fallback if present and empty/malformed. Every turn belongs to the verified `Principal` that began it (`UNKNOWN_TURN` on mismatch), `begin_turn` checks `agent_id`, `kind`, and consumed handoff `to_agent`, and `receive_handoffs` filters returned handoffs to the caller's bound agents.
- `begin_turn` and `commit_turn` emit one single-line structured JSON audit log record on the `retcon_mcp.audit` logger (`event`, `principal`, `agent_id`, `run_id`, `turn_id`, `step_id`, `status`).

## Running

Required environment variables (or equivalent CLI flags):

- `RETCON_SPANNER_PROJECT`
- `RETCON_SPANNER_INSTANCE`
- `RETCON_DATABASE`

Optional environment variables (or equivalent CLI flags):

- `RETCON_MCP_TURN_TTL_SECONDS` / `--turn-ttl-seconds` — pending turn TTL in seconds (default `1800`).
- `RETCON_MCP_AUTH_MODE` / `--auth-mode` — `cloud-run` (HTTP default) or `none` (stdio default).
- `RETCON_MCP_AGENT_BINDINGS` / `--agent-bindings` — JSON caller-to-agent bindings map.

```bash
# Streamable HTTP (serves /mcp and GET /health on 0.0.0.0:${PORT:-8080}; defaults to --auth-mode cloud-run)
cd mcp && uv run retcon-mcp --transport http

# Local HTTP development without Cloud Run IAM
cd mcp && uv run retcon-mcp --transport http --auth-mode none

# Stdio transport (local agent frameworks)
cd mcp && uv run retcon-mcp --transport stdio
```

## Container Build

Per the standing cloud-only policy ([D38](../docs/decisions.md)), build and push images in Google Cloud Build (no local Docker) via [infra/build-images.sh](../infra/build-images.sh), which publishes an immutable `@sha256:...` digest to Artifact Registry:

```bash
./infra/build-images.sh --images mcp
```

`infra/deploy_inputs.py` stages the self-contained `mcp/` context and invokes [cloudbuild.yaml](cloudbuild.yaml) with [Dockerfile](Dockerfile).

## Development & Tests

```bash
cd mcp
uv run ruff check .
uv run ruff format --check .
uv run pytest -q -m "not integration"
```
