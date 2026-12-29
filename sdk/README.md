# Retcon Python SDK (`retcon-sdk`)

Python library (`retcon`) for consistent single-snapshot reads, transactional causal lineage capture, turn chaining, inter-agent handoffs, and serializable quarantine-gated commits on Cloud Spanner (see [docs/contracts.md](../docs/contracts.md) §12).

> **When to use the SDK vs. MCP (D29–D32):** Agents should connect through [`retcon-mcp`](../mcp/README.md) so agent identities hold `roles/run.invoker` on the MCP server and **no** Cloud Spanner IAM, with per-principal caller identity binding (D30), durable `retcon.PendingTurns` state (D31), and operator-registered named queries (D32). Use `retcon-sdk` inside `retcon-mcp` or in trusted in-process code such as the demo and test harnesses (which require direct Spanner IAM). The SDK remains supported here; [M13](../tasks/m13-fold-sdk-into-mcp.md) is a separate, unaccepted proposal and does not replace D29.

## Core Guarantees

- **Atomic lineage (`I1`, `I10`):** Business writes, `retcon.AgentSteps`, `retcon.RowWrites`, `retcon.StepInputs`, `retcon.StepScopes`, and `retcon.Handoffs`/`retcon_HandoffQueue` commit together in one mutations-only Spanner read-write transaction. Lineage rows store IDs, query scopes, and timestamps only (no payload copies).
- **Serializable quarantine gate (`I2`, `D8`):** Every read performs an early strong quarantine check and raises `QuarantinedError` early; `commit()` re-checks every read source step, previous turn, consumed handoff, and `[PoisonTs, RestoredTs)` row interval in `retcon.QuarantinedRows` inside the serializable commit transaction (and on every Spanner retry).
- **Lock-free thinking (`I3`):** The first read in a turn captures a strong single-use snapshot timestamp; all subsequent reads reuse that exact timestamp, keeping no transaction open during `turn.think(...)`.
- **Bounded queries (`I11`):** `turn.aggregate(...)` requires a `where` filter and caps rows locally (1,000 rows); `turn.sql(...)` rejects `GROUP BY`, `HAVING`, and SQL aggregate functions.
- **Multi-schema dynamic discovery:** Base tables outside `INFORMATION_SCHEMA`, `SPANNER_SYS`, and `retcon` are discovered automatically by merging `retcon.TrackedTables` with any remaining base tables carrying `RetconStepId` (`client.refresh_catalog()` reloads after DDL or tracking changes). Default-schema tables use their bare name (e.g. `Entities`); named-schema tables use `schema.table` (e.g. `app.Assets`).
- **Universal primary-key types:** Single and composite primary keys support all 7 Cloud Spanner scalar PK types: `STRING`, `INT64`, `BOOL`, `UUID`, `DATE`, `TIMESTAMP`, and `BYTES` (canonicalized per [docs/contracts.md](../docs/contracts.md) §1 and [schema/rowkey_vectors.json](../schema/rowkey_vectors.json)). Following `google-cloud-spanner`'s wire convention, `BYTES` values are standard padded RFC 4648 base64-encoded `bytes` (e.g. `b"3q2+7w=="`, `b""`; ASCII base64 `str` is also accepted) — raw non-base64 bytes are rejected and values are never double-encoded.
- **Zero-touch sidecar mode (`SIDECAR`):** Tables registered in `retcon.TrackedTables` with `TrackingMode = 'SIDECAR'` require zero tracking columns on the customer table. Writes atomically upsert or delete `(TableName, RowKey)` head pointers in `retcon.RowHeads` alongside the business mutation, and reads (`get`, `query`, `aggregate`, `vector_search`, and `sql`) batch-resolve `LastStepId` from `retcon.RowHeads` at the turn's exact `snapshot_ts` (missing rows default to `'untracked'`). For `turn.sql()` on a sidecar table, pass `RowSource(table="SidecarItems", key=["ItemId"], step=None)` (or omit `step` when `RetconStepId` is not selected); `INLINE` tables continue to require an explicit `step` column.
- **Per-table policy enforcement (`READ_ONLY_TRACKED`, M7.1):** `Catalog.load()` loads policies from `retcon.TablePolicies` onto `TableSchema.policy` (defaulting to `MVCC_RESTORE`). Calling `turn.insert`, `turn.update`, or `turn.delete` on a `READ_ONLY_TRACKED` table raises `ReadOnlyTableError`, and `commit()` re-reads `retcon.TablePolicies` inside the commit transaction so stale catalogs cannot write to newly read-only tables.

## Usage

```python
import retcon
from retcon import QuarantinedError, RowSource

with retcon.Client(project, instance, database) as client:
    agent = client.agent(
        agent_id="planner-agent", run_id="run-123"
    )  # resumes last turn if run_id exists
    turn = agent.turn()

    # 1. Read (all reads share one consistent snapshot; raises QuarantinedError if poisoned)
    entity = turn.get("Entities", "e42")
    asset = turn.get("app.Assets", "a42")
    records = turn.query("Records", where={"EntityId": "e42"}, order_by="RecordId ASC", limit=20)
    total_amount = turn.aggregate("Records", "SUM", column="Amount", where={"EntityId": "e42"})
    matches = turn.vector_search(
        "Embeddings", "Embedding", embedding_vec, k=5, where={"EntityId": "e42"}
    )

    # Custom SQL or Spanner Graph GQL requires explicit RowSource provenance declarations
    linked = turn.sql(
        "GRAPH EntityGraph MATCH (e:Entity {EntityId: @eid})-[:LinkedTo]->(other:Entity) "
        "RETURN other.EntityId AS EntityId, other.RetconStepId AS RetconStepId",
        params={"eid": "e42"},
        sources=[RowSource(table="Entities", key=["EntityId"], step="RetconStepId")],
    )

    # 2. Think (strictly outside any Spanner transaction; I3)
    decision = turn.think(call_llm, entity, asset, records, matches, linked)

    # 3. Stage writes and handoffs, then commit atomically
    turn.update("Entities", {"EntityId": "e42", "Notes": decision.note})
    turn.update("app.Assets", {"AssetId": "a42", "Status": decision.status})
    turn.handoff("worker-agent", {"entity_id": "e42", "reason": decision.reason})

    try:
        result = turn.commit()  # CommitResult(step_id=..., commit_ts=...)
    except QuarantinedError:
        # Upstream input was quarantined while the agent was thinking
        ...
```

Consuming queued handoffs from `retcon_HandoffQueue`:

```python
for handoff in client.receive_handoffs(max_duration="5s", to_agent="worker-agent"):
    turn = agent.turn(handoff=handoff)
    ...
    turn.commit()  # marks retcon.Handoffs.Status = 'CONSUMED' and acks retcon_HandoffQueue atomically
```

## Public API Summary

- **Client & turns:** `Client` (including `resume_turn(...)` to reconstruct a `Turn` from persisted metadata without querying Spanner), `Agent`, `Turn` (including `export_read_state()`, `restore_read_state(...)`, optional `handoff_id` on `handoff()`, and optional `step_id`/`in_transaction` on `commit()`), `CommitResult`, `Handoff`, `RowSource`
- **Catalog, policies & keys:** `Catalog`, `TableSchema`, `ColumnSchema`, `POLICY_MVCC_RESTORE`, `POLICY_APPEND_REVERSAL`, `POLICY_DELTA_RECONCILE`, `POLICY_REVIEW_ALWAYS`, `POLICY_READ_ONLY_TRACKED`, `encode_row_key`, `parse_row_key`
- **Errors:** `RetconError`, `QuarantinedError`, `ReadOnlyTableError`, `UnboundedQueryError`, `HandoffConsumedError`, `DuplicateWriteError`, `TransactionStateError`

## Development & Tests

Requires Python 3.11+ and `uv`.

```bash
cd sdk
uv run ruff check .
uv run ruff format --check .
uv run pytest -q -m "not integration"
```

Integration tests run against a real Cloud Spanner Enterprise instance via the repo root target (`make check-integration`, or the focused `make check-integration-core` target during iteration; both provision and drop temporary databases automatically).
