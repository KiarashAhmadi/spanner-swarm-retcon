# Invariants

These rules come from [design.md](design.md) and must hold in every change. Under [D43](decisions.md), the **Evidence and gaps** column records available coverage, not a mandatory suite. Keep it current as tests change or are retired. A missing automated test does not retire an invariant. There are 12 active invariants. I9 stays in the table so historical references keep their meaning.

The [seed and note examples](../e2e/README.md#running) are **manual** checks on the [persistent dev stack](../e2e/README.md#on-the-persistent-dev-stack). The [local checks](../e2e/README.md#focused-local-checks) cover CLI rendering, deployment safeguards, standalone operation without the demo, the two independent web proxies and shared row-key vectors. They do not exercise recovery transactions.

[M15.4](../tasks/m15-faster-verification.md#delivery) removed automated recovery coverage, including cases with no replacement. It also retired the swarm performance checks, browser component tests, private engine import checks, onboarding and upgrade tests, and deployed multi-database and portal suites. Earlier milestone results are historical, not current coverage.

| ID | Rule | Evidence and gaps |
| :--- | :--- | :--- |
| I1 | Lineage is written in the same transaction as the data it describes. | Seed and note: compare the committed step with its row writes. No atomicity, interrupted-commit, retry or sidecar tests. |
| I2 | A commit fails if anything it read is quarantined. The check runs inside the commit transaction. | No commit-gate test. Masking a quarantined note does not exercise rejection of a turn already in flight. |
| I3 | No LLM call happens inside a Spanner transaction. | No transaction-lifetime or snapshot-consistency test. A successful worker response cannot establish where inference ran. |
| I4 | Quarantining a step and deleting its pending handoff queue messages happen in one transaction. | No atomic queue-cancellation test. The note sends no handoff. |
| I5 | Containment ends only when a sweep using a strong read finds nothing new. | No strong-read or mid-sweep race test. A one-step incident reaching `CONTAINED` does not establish convergence under concurrent writes. |
| I6 | Recovery changes nothing outside the contaminated set. | Note: compare one unrelated case before and after recovery. No cross-database recovery, cascade or referential-integrity tests. |
| I7 | A healthy edit on top of poisoned data is never silently overwritten: merge if the columns don't overlap, subtract the poisoned delta for columns explicitly designated additive under `DELTA_RECONCILE` (D21), otherwise send it to a person. | No independent-edit test. Coverage of overlap, same-value writes, additive reconciliation and review decisions was removed. |
| I8 | All coordinator state lives in Spanner. A restart at any point resumes correctly. | No crash, restart, resume or replay-idempotency tests. |
| I9 | ~~External actions leave only through the dispatcher, after their hold window, and only if their source step is clean.~~ *(Retired in M11.4 per [D34](decisions.md); external actions and the dispatcher were removed. ID retained without renumbering.)* | — *(retired)* |
| I10 | Lineage rows hold IDs, query scope, and timestamps, never copies of payloads. | No payload-exclusion test. Inspecting selected API fields cannot establish what the lineage tables store. |
| I11 | Agent tools can't run unbounded global aggregates. | No aggregate or named-query bounds tests. |
| I12 | A dry run shows the full blast radius and changes nothing. | Seed and note: compare the expected rows with preview and check that no incident opened. No exhaustive cone or zero-mutation test. |
| I13 | A turn is attributed only to an agent ID bound to the caller's verified identity, and only the caller that began a turn can use it. | No cross-caller or unbound-agent tests. Proxy checks cover web identities, not MCP turn ownership. |
