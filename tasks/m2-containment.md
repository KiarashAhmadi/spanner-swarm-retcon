# M2 — Containment and Kill Switch

The [containment protocol](../docs/contracts.md#6-containment-protocol) cancels pending internal handoffs (I4). M2.4 remains deferred: recording `StepScopes` does not catch a reader that missed a poisoned-away row. The commit gate now runs inside [retcon-mcp](../mcp/README.md).

- [x] **M2.1 Live containment sweep and queue kill switch**
  - **Needs:** M1.2, M1.4
  - **Files:** `controlplane/internal/contain/`
  - **Scope:** Quarantine contaminated steps in small batches, delete their pending queue messages in the same transaction, and repeat sweeps with strong reads until nothing new is found.
  - **Done when:** Tests naming I4, I5, and I6 pass and verify batched quarantine, atomic pending-message deletion, convergence on strong reads, and untouched healthy state.

- [x] **M2.2 Mid-thought commit-gate race test**
  - **Needs:** M2.1
  - **Files:** `e2e/`
  - **Scope:** Exercise an agent paused between read and commit against concurrent containment in both orderings: rejected at commit when quarantine lands first, caught by the next sweep when the agent commits first.
  - **Done when:** Tests naming I2 and I5 pass for both race orderings.

- [x] **M2.3 Crash-safe coordinator service**
  - **Needs:** M2.1
  - **Files:** `controlplane/cmd/coordinator/`, `controlplane/internal/contain/`, `controlplane/internal/api/`
  - **Scope:** Accept a flagged step, persist progress exclusively in Spanner, run containment, and resume cleanly after a crash at any step.
  - **Done when:** Tests naming I8 pass and verify that killing and restarting the coordinator mid-containment completes cleanly from Spanner state.

## Deferred past MVP: don't start

- [ ] **M2.4 Missing-row readers**
  - **Needs:** M2.1
  - **Files:** `controlplane/internal/lineage/`, `controlplane/internal/contain/`, `sdk/src/retcon/`
  - **Scope:** Use `StepScopes` in the containment sweep and the SDK commit gate so a step that queried a scope from which poison removed a row (a poisoned delete, or a poisoned update that moved the row out of the query's filter) is treated as contaminated.
  - **Done when:** Tests verify that a step whose query missed a poisoned-away row is caught by containment and blocked by the commit gate.
