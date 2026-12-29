# Retcon: live recovery for AI agents on Cloud Spanner

A support agent mistakes a customer's claim of VIP status for a verified fact. Other agents read the new tier, store it in memory, and request refunds. Meanwhile, a support representative corrects the customer's email address.

Restoring the database to a point before the mistake would also discard the email correction. Restoring just the customer row would still leave the derived memories and refund requests in place. **Retcon follows the dependencies of a bad decision rather than rolling back a time range.** It stops affected work, repairs what it can, and leaves unrelated traffic running.

## 1. What Retcon recovers

The unit of recovery is a **step**: one committed agent turn. An operator or guardrail identifies the bad step. Retcon does not decide whether a model's answer was wrong.

The flagged step and its direct and indirect dependents form the **causal cone**. Its **blast radius** includes the rows those steps wrote and the handoffs they sent. Retcon is conservative: a read means the model *could* have used a value, not that it did.

Recovery proceeds in three stages:

- **Containment** blocks new commits that depend on quarantined inputs and cancels pending work. The bad values may still be in the database.
- **Resolution** repairs affected rows according to per-table recovery policies (MVCC restore/merge, append-only reversal, additive delta reconciliation, or mandatory human review) and routes ambiguous edits to a person.
- **Healing replay** optionally returns legitimate incoming work to the queue so agents can process it against current data; applications own deduplication and idempotency for any external side effects triggered when replayed work executes.

## 2. Architecture

The [Retcon Spanner MCP server](../mcp/README.md) (backed by its private Python engine under `mcp/src/retcon_mcp/_internal/`, never re-exported, per [D38](decisions.md)) and [Go control plane](../controlplane/README.md) communicate solely through the shared [Spanner schema](../schema/README.md) (D4, D38) isolated in the `retcon` named schema (D18). Under D38 (superseding the standalone-SDK clauses of D1, D4, D25, and D29), `retcon-mcp` is the **sole tracked-access gateway** for all callers — agents and trusted `IMPORT`/`HUMAN` writers alike (including the M5 demo, Cloud Support Portal controller, and E2E/deployed smoke suites). Agent and worker identities hold `roles/run.invoker` on the MCP service and zero Spanner IAM, so the commit gate (I2), atomic lineage (I1), and read-only table policies cannot be bypassed. `retcon-mcp` authenticates each caller from its Cloud Run-verified ID token (preferring `X-Serverless-Authorization` over `Authorization`) and enforces per-principal agent ID and step-kind bindings as well as turn ownership (D30, I13). Direct untracked Spanner writes remain outside Retcon lineage (no asynchronous monitoring is reintroduced, and recovery policies are unchanged). For the Cloud Support Portal, direct controller mutations are confined strictly to untracked `portal.*` tables, while tightly scoped read-only operational projections are permitted for display, quarantine masking, handoff/replay discovery, and commit verification without substituting for tracked turn inputs ([contracts.md](contracts.md) §16). Recovery can follow committed steps immediately, without waiting for a separate tracing system.

![retcon-mcp commits data, lineage, and queued handoffs to Spanner. The coordinator manages recovery.](images/architecture.png)

The **coordinator** serves the recovery, governance, and trigger HTTP API and stores progress in Spanner so it can resume after a crash (I8). A single coordinator can manage multiple registered Spanner databases (`/v1/databases` and `/v1/db/{id}/...`, D24), isolating Spanner clients and service-account impersonation per database. A scheduled per-database **guard** job evaluates SQL invariant rules (`retcon.GuardRules`). The `retcon` CLI handles brownfield onboarding (`inspect`, `attach`, `detach`), additive in-place schema upgrades (`upgrade`), quarantine-filtering views (`views`), and declarative `retcon.yaml` reconciliation (`apply`, `registry`).

Operators use the [dashboard](../dashboard/README.md) to switch databases, inspect lineage and policies/alerts, compare row versions, and run recovery. In the [Cloud Run deployment](../infra/README.md) (managed by reusable Terraform modules in `infra/terraform/`, D27), the dashboard proxy verifies the operator's Identity-Aware Proxy (IAP) identity, stamps `flagged_by` and `resolved_by` server-side on both unprefixed (`/api/...`) and database-prefixed (`/api/db/{db}/...`) routes, and refuses `/api/triggers` and `/api/db/{db}/triggers` with HTTP `403` because anomaly triggers are strictly machine-to-machine. The dashboard calls the coordinator and has no direct Spanner access.

## 3. How a turn records its dependencies

Business tables are discovered dynamically from `INFORMATION_SCHEMA` and `retcon.TrackedTables` across both the default schema and customer named schemas (`schema.table`), supporting all seven Cloud Spanner scalar primary-key types (`STRING`, `INT64`, `BOOL`, `UUID`, `DATE`, `TIMESTAMP`, `BYTES`). Tables can be tracked in two modes:

- **`INLINE` mode** adds two tracking columns (`RetconStepId` and `RetconCommitTs`, optionally `HIDDEN`) to the business table.
- **`SIDECAR` mode** leaves the customer table completely untouched and stores per-row head lineage in `retcon.RowHeads`, updated atomically with each business write and batch-read at the turn's exact snapshot timestamp.

Tables marked `READ_ONLY_TRACKED` in `retcon.TablePolicies` are readable with full lineage capture, while writes are rejected by the internal engine (cached and re-checked inside the commit transaction) and write tools are omitted by `retcon-mcp`.

1. **Read.** The first strong read establishes a snapshot timestamp. Subsequent reads use that timestamp, including SQL, graph queries, and vector searches. The engine records row identities and query scopes, and checks for quarantine so it can fail early. Custom SQL and graph queries must identify their source rows. Aggregates require a filter and run locally over a bounded set of rows (I11).
2. **Think.** The model runs with no Spanner transaction open (I3). Other agents can commit, and an operator can start recovery, while the model is working. With `retcon-mcp`, the model thinks between tool calls (`begin_turn` → read/write tools → `commit_turn`), and in-flight turn state lives in `retcon.PendingTurns` (D31; cleared to `'{}'` on commit with a 1-day row deletion policy) rather than server memory so any stateless instance can serve the next call while preserving I3.
3. **Commit.** A short serializable transaction checks the inputs again (I2). If they pass, it writes the business changes, lineage, and outgoing handoffs together (I1). It also acknowledges any handoff the turn consumed. A transaction retry repeats the checks, not the model call.

`retcon.AgentSteps` records the turn. `retcon.StepInputs` links it to the writers of rows it read, its previous turn in the conversation, and the sender of any handoff it consumed. `retcon.RowWrites` records its inserts, updates, and deletes. The lineage records hold identifiers, scopes, and timestamps rather than copies of business payloads (I10). Spanner exposes these same tables as `retcon.RetconGraph`.

## 4. How containment catches work in flight

An optional read-only **preview** shows the blast radius and proposed repairs without writing anything (I12). The results can change as agents commit new work.

Flagging (via an operator or a guardrail trigger) opens an incident and quarantines the root step in one transaction. The coordinator then searches forward, one hop at a time, using two rules:

- **Follow step dependencies.** Include readers, subsequent conversation turns, and handoff consumers of every affected step.
- **Follow the row across writers.** Include readers of an affected row from the contaminated write until restoration, even if a later writer replaced its `RetconStepId` (or `retcon.RowHeads.LastStepId`).

The second rule matters for the VIP example. Suppose the representative updates only `Email` without reading the bad tier. That edit is independent. A refund agent reading the row afterward still sees `Tier = VIP`, even though the representative is now the last writer. Retcon includes the refund agent, not the representative, in the cone.

The coordinator quarantines newly discovered steps in small batches. Each batch records the affected rows' earliest contaminated timestamps and cancels queued handoffs **in the same transaction** that quarantines their source steps (I4). The coordinator repeats the search on fresh, strongly consistent snapshots until a sweep finds nothing new (I5). Only then is the incident `CONTAINED`.

### What if the refund agent is still thinking?

The engine's commit check and quarantine are serializable. For a recorded dependency, there are two possible orders:

| Which commits first? | What happens next? |
| --- | --- |
| The agent | Its lineage is already visible with its writes. The next sweep can find and quarantine the new step. |
| Quarantine | The commit gate rejects the dependent commit with `QuarantinedError` (returned by `retcon-mcp` as a structured `QUARANTINED` error with `stop: true`), even if the initial read succeeded. |

The check covers quarantined source steps, the previous turn, the handoff sender, and cancelled handoffs. It also compares each row's **read timestamp** with its quarantine interval, `[PoisonTs, RestoredTs)`. Before restoration the interval has no upper bound. Closing it lets new readers use the repaired row without letting a slow agent commit a decision based on the old VIP value.

## 5. How resolution preserves independent edits

After containment, the operator can request resolution. Preview and resolution use the same pure planner (`PlanRow`). For each affected row, the planner uses Spanner's version history (MVCC) to find the **base**: the row as it was one microsecond before the earliest contaminated write.

The planner compares versions immediately before and after each contaminated write to identify the columns it changed. To find independent edits, it compares the result of each bad write with the version just before the next one. For the last bad write, it compares the result with the live row. The coordinator reads the live row inside the transaction that applies the repair, executes batches in referential-integrity order (3-phase `REINSERT` top-down → `RESTORE`/`MERGE` → `DELETE` bottom-up across `INTERLEAVE` and `FOREIGN KEY` edges), and demotes any parent delete with a live referencing child row to `REFERENTIAL_CONFLICT` review (D19).

### Per-table recovery policies

Every tracked table defaults to `MVCC_RESTORE`, or can opt into a domain-specific policy in `retcon.TablePolicies`:

| Policy | Behavior |
| --- | --- |
| `MVCC_RESTORE` | Deletes unedited poisoned inserts, reinserts deleted bases (leaving later independent deletions intact), merges non-overlapping healthy edits, and routes overlapping edits, edited inserts, same-value clean writes after poison, `REFERENTIAL_CONFLICT`, or `RETENTION_EXPIRED` rows to review (I6, I7). |
| `APPEND_REVERSAL` | For unedited poisoned inserts, posts a compensating reversal row (configured declaratively via `ReversalConfig`, `mode: "ROW"`) atomically with `RestoredTs` so resume cannot double-post (I8). Never mutates business columns of the poisoned row, but re-stamps its tracking metadata to the clean `RETCON` step—touching only `retcon.RowHeads` for `SIDECAR` tables (D22). Updates/deletes (and any stored legacy `mode: "ACTION"` policy) route to `POLICY_REVIEW`. |
| `DELTA_RECONCILE` | For designated additive columns (`DeltaColumns`), subtracts the poisoned delta `Σ(after_i − before_i)` from the live value even when concurrent healthy writes touched the same column (D21). Non-delta columns follow MVCC overlap rules. A `CHECK` constraint violation (such as a balance going negative) routes to `CONSTRAINT_VIOLATION` review with the row still quarantined. |
| `REVIEW_ALWAYS` | Routes any row with changes to undo to `POLICY_REVIEW` (no-op rows close without a review item). |
| `READ_ONLY_TRACKED` | Never written automatically by the resolver; any recorded write routes to `POLICY_REVIEW`. |

Even an unchanged value can matter under `MVCC_RESTORE`. Suppose the representative independently verified the customer's eligibility and wrote `VIP` again. `retcon.RowWrites` shows a later clean write, but no column difference explains it. The planner requests review rather than silently restoring the old tier.

A reviewer can choose `keep_current`, `restore_base` (returning `409` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables, or while blocking child rows remain), or `apply_policy` (which re-runs the table's reversal or reconcile plan inside the write transaction). Each repair records a `RETCON` step and closes the row's quarantine interval atomically with the write. The incident reaches `RESOLVED` only after all open reviews are closed.

## 6. Healing replay

Retcon recovers tracked agent state in Cloud Spanner only; it never sends or reverses external requests during replay or undo ([D34](decisions.md)).

### Which work is replayed?

For a resolved incident, healing replay selects handoffs **sent from outside the cone and consumed inside it**. It skips the flagged step's own incoming handoff by default, so the original prompt-injected ticket is not automatically reintroduced. It does not reproduce the model's previous output.

The coordinator creates new handoffs under a `RETCON` step. Each points to its original through a unique `ReplayOf` reference, so retrying replay does not enqueue the same work twice. Agents process the new handoffs against current data and record fresh lineage.

### Application responsibility for external effects

Replaying an incoming handoff causes an agent to run again against current database state and write new tracked rows. If an application triggers external side effects (such as payments, emails, or webhooks) in response to agent-written rows, the application owns deduplication, idempotency, and compensation. Retcon never sends, suppresses, or reverses external requests during replay or undo.

## 7. Clean views, guardrails, and limits

- **Clean views & direct writes.** Read-only consumers can query `<Table>_Clean` views (`retcon views`) that hide rows with an open quarantine interval. Direct writes outside Retcon are **not** monitored asynchronously because their read dependencies cannot be reconstructed (D36); however, direct edits to quarantined rows remain protected during resolution by MVCC diffing (disjoint edits merge, overlapping edits route to human review, I7).
- **Anomaly & guardrail triggers.** External detectors (such as Model Armor or fraud pipelines) and the scheduled `guard` SQL rule evaluator (`retcon.GuardRules`) invoke `POST /v1/triggers` (or `/v1/db/{id}/triggers`) in `contain` or `preview` mode, deduplicated via `retcon.GuardTriggers` and alerting via Slack/PagerDuty/webhook channels ([guardrails.md](guardrails.md)). The dashboard proxy refuses `/api/triggers` and `/api/db/{db}/triggers` with `403` so triggers remain machine-to-machine only.
- **Missing rows.** `retcon-mcp` records query scopes in `retcon.StepScopes`, but containment and the commit check do not yet use them to infer dependencies on absent results (deferred in M2.4). Messages exchanged outside tracked channels are also invisible.
- **History and retention.** The schema configures seven days of MVCC row versions (`version_retention_period = '7d'`). Expired versions route to `RETENTION_EXPIRED` human review; forensic replay (M5.3) remains deferred.

Milestones **M0–M12** are complete (deferred post-MVP tasks are M0.3, M2.4, and M5.3; M4.2 was withdrawn and M4.3 dropped by D28; external actions and the dispatcher were removed in M11 per D34/D35; the drift detector and change-stream requirement were removed in M12 per D36/D37). Milestone **M13** is approved per [D38](decisions.md) and in progress ([m13-fold-sdk-into-mcp.md](../tasks/m13-fold-sdk-into-mcp.md)); M13.1–M13.5 migrated all remaining tracked callers onto `retcon-mcp` and folded the Python engine into private `retcon_mcp._internal` internals without schema changes (M13.6 refreshes diagrams and completes live deployment verification). See the [roadmap](../tasks/README.md), [decisions](decisions.md), [invariants](invariants.md), [guardrails](guardrails.md), and [contracts](contracts.md).

## 8. Support swarm acceptance checks

The [support swarm demo](../demo/README.md) exercises the VIP incident on real Cloud Spanner with Gemini on the affected path. Fourteen downstream agents produce 60 derived rows (including three tracked `Refunds` rows) through a workflow that uses SQL, vector memory, graph queries, and handoffs. Twenty simulated agents generate unrelated traffic.

`make check-demo` runs the [five end-to-end checks](../e2e/tests/test_m5_2_demo_acceptance.py):

1. Containment finishes in under one second, healthy throughput stays at or above 80% of baseline, and no healthy step is quarantined.
2. An agent paused after reading the bad data cannot commit once quarantine takes effect.
3. The pending contaminated handoff is cancelled, the two inserted poisoned `Refunds` rows are deleted, and the seeded `Refunds` row is merged back to its pre-poison amount and status while preserving an independent human `ReviewNote` edit.
4. Recovery restores uncontested data and sends an overlapping human edit to review.
5. Under `MVCC_RESTORE`, a direct Spanner edit during quarantine on an independent field survives the merge while an overlapping edit routes to human review, with zero alerts emitted.

The performance thresholds apply to this workload, not to every deployment. The [demo results](../demo/README.md) report measured latency and throughput; the [commit race tests](../e2e/tests/test_m2_2_commit_gate_race.py) exercise both transaction orders from §4; `e2e/tests/test_m6_6_brownfield_attach_e2e.py`, `e2e/tests/test_m8_1_mcp_e2e.py`, and `e2e/tests/test_deployed_m7_m8.py` cover multi-domain brownfield attach, MCP recovery, policies, clean views, guardrails, and multi-database isolation.

## 9. Cloud Support Portal (M10)

To exercise Retcon interactively in a live, all-Gemini deployment without touching the M5 benchmark or existing databases, M10 adds the **Cloud Support Portal** (D33; see [m10-cloud-support-portal.md](../tasks/m10-cloud-support-portal.md)). It runs in its own isolated Spanner database (`demo/schema/support_portal.sql`, layered after `demo/schema/support_swarm.sql` with an untracked `portal` schema for operational tables) and isolated Terraform root (`infra/terraform/live/support-portal`), reusing `infra/terraform/modules/retcon` with distinct `portal-*` names.

- **Enforced MCP path:** Agent workers (`demo/src/retcon_demo/portal/`) hold zero Spanner IAM and execute every read, write, vector search, named query (`run_customer_links`), and handoff strictly through `retcon-mcp` (D29–D32, I13). Under [D38](decisions.md) (M13.3), the controller executes all nine tracked `IMPORT`/`HUMAN` write paths through `retcon-mcp` using the idempotent two-phase protocol in [contracts.md](contracts.md) §16 (reserving pending operations in `portal.Meta`, committing one fully staged MCP turn per batch, finalizing `portal.*` conditionally, and recovering via `/internal/reconcile`), keeping direct Spanner mutations confined to untracked `portal.*` while workers remain strictly `AGENT`-only. Every Gemini call is metered against daily, run, and per-case attempt ceilings by the controller, which owns `roles/spanner.databaseUser` only on the portal database and dispatches work through Cloud Tasks.
- **Tracked work records:** Refund rows and `WorkReceipts` are written directly as tracked Spanner tables through `retcon-mcp` (D34); Retcon contains and repairs them in Spanner directly, while applications own any external payment effects.
- **Support UI & operator handoff:** A separate Google Liquid Glass SPA (`dashboard/web/src/support/`) sits behind `dashboard/support.go` (`RETCON_APP_MODE=support`, Cloud Run IAP, zero Spanner or coordinator IAM). Quarantined records render as restricted placeholders and link directly to the companion Retcon operator dashboard (`?db=`) for containment, MVCC repair, and conflict review.
