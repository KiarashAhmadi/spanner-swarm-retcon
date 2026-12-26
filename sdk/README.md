# Retcon Python SDK (`retcon-sdk`)

Python agent SDK (`retcon`) for consistent single-snapshot reads, transactional causal lineage capture, turn chaining, inter-agent handoffs, escrowed external actions, and serializable quarantine-gated commits on Cloud Spanner (see [docs/contracts.md](../docs/contracts.md) §12).

## Core Guarantees

- **Atomic lineage (`I1`, `I10`):** Business writes, `AgentSteps`, `RowWrites`, `StepInputs`, `StepScopes`, `Handoffs`/`HandoffQueue`, and `Actions`/`ActionQueue` commit together in one mutations-only Spanner read-write transaction. Lineage rows store IDs, query scopes, and timestamps only (no payload copies).
- **Serializable quarantine gate (`I2`, `D8`):** Every read performs an early strong quarantine check and raises `QuarantinedError` early; `commit()` re-checks every read source step, previous turn, consumed handoff, and `[PoisonTs, RestoredTs)` row interval inside the serializable commit transaction (and on every Spanner retry).
- **Lock-free thinking (`I3`):** The first read in a turn captures a strong single-use snapshot timestamp; all subsequent reads reuse that exact timestamp, keeping no transaction open during `turn.think(...)`.
- **Bounded queries (`I11`):** `turn.aggregate(...)` requires a `where` filter and caps rows locally (1,000 rows); `turn.sql(...)` rejects `GROUP BY`, `HAVING`, and SQL aggregate functions.
- **Dynamic schema discovery:** Business tables (tables carrying `RetconStepId`), columns, and primary keys are discovered automatically from `INFORMATION_SCHEMA` (`client.refresh_catalog()` reloads after DDL changes).

## Usage

```python
import retcon
from retcon import QuarantinedError, RowSource

with retcon.Client(project, instance, database) as client:
    agent = client.agent(
        agent_id="support-agent", run_id="run-123"
    )  # resumes last turn if run_id exists
    turn = agent.turn()

    # 1. Read (all reads share one consistent snapshot; raises QuarantinedError if poisoned)
    customer = turn.get("Customers", "c42")
    orders = turn.query("Orders", where={"CustomerId": "c42"}, order_by="OrderId ASC", limit=20)
    total_cents = turn.aggregate("Orders", "SUM", column="AmountCents", where={"CustomerId": "c42"})
    memories = turn.vector_search(
        "AgentMemory", "Embedding", embedding_vec, k=5, where={"CustomerId": "c42"}
    )

    # Custom SQL or Spanner Graph GQL requires explicit RowSource provenance declarations
    linked = turn.sql(
        "GRAPH SupportGraph MATCH (c:Customer {CustomerId: @cid})-[:LinkedTo]->(other:Customer) "
        "RETURN other.CustomerId AS CustomerId, other.RetconStepId AS RetconStepId",
        params={"cid": "c42"},
        sources=[RowSource(table="Customers", key=["CustomerId"], step="RetconStepId")],
    )

    # 2. Think (strictly outside any Spanner transaction; I3)
    decision = turn.think(call_llm, customer, orders, memories, linked)

    # 3. Stage writes, handoffs, and escrowed external actions, then commit atomically
    turn.update("Customers", {"CustomerId": "c42", "Notes": decision.note})
    turn.handoff("billing-agent", {"customer_id": "c42", "reason": decision.reason})
    turn.action("refund_standard", {"order_id": "o42-1", "amount_cents": 2500})

    try:
        result = turn.commit()  # CommitResult(step_id=..., commit_ts=...)
    except QuarantinedError:
        # Upstream input was quarantined while the agent was thinking
        ...
```

Consuming queued handoffs from `HandoffQueue`:

```python
for handoff in client.receive_handoffs(max_duration="5s", to_agent="billing-agent"):
    turn = agent.turn(handoff=handoff)
    ...
    turn.commit()  # marks Handoffs.Status = 'CONSUMED' and acks HandoffQueue atomically
```

## Public API Summary

- **Client & turns:** `Client`, `Agent`, `Turn`, `CommitResult`, `Handoff`, `RowSource`
- **Catalog & keys:** `Catalog`, `TableSchema`, `ColumnSchema`, `encode_row_key`, `parse_row_key`
- **Errors:** `RetconError`, `QuarantinedError`, `UnboundedQueryError`, `HandoffConsumedError`, `DuplicateWriteError`, `TransactionStateError`

## Development & Tests

Requires Python 3.11+ and `uv`.

```bash
cd sdk
uv run ruff check .
uv run ruff format --check .
uv run pytest -q -m "not integration"
```

Integration tests run against a real Cloud Spanner Enterprise instance via the repo root target (`make check-integration`, which provisions and drops a temporary database automatically).
