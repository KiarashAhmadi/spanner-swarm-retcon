# Retcon: live recovery for AI agents on Cloud Spanner

A support agent mistakes a customer's claim of VIP status for a verified fact. Other agents read the new tier, store it in memory, and request refunds. Meanwhile, a support representative corrects the customer's email address.

Restoring the database to a point before the mistake would also discard the email correction. Restoring just the customer row would still leave the derived memories and refund requests in place. **Retcon follows the dependencies of a bad decision rather than rolling back a time range.** It stops affected work, repairs what it can, and leaves unrelated traffic running.

> **Planned scope change (M11, [D34, D35](decisions.md)):** External actions, escrow, hold rules, approval gating, compensation delivery, `APPEND_REVERSAL` `mode: "ACTION"`, and the Dispatcher are being removed in M11 so Retcon recovers agent state in Cloud Spanner only. Sections below still describe current runtime behavior until each component is updated in M11.2–M11.6. See [infra/README.md — Removing external actions](../infra/README.md#removing-external-actions-m11-cutover-runbook) for the cutover runbook.

## 1. What Retcon recovers

The unit of recovery is a **step**: one committed agent turn. An operator or guardrail identifies the bad step. Retcon does not decide whether a model's answer was wrong.

The flagged step and its direct and indirect dependents form the **causal cone**. Its **blast radius** includes the rows those steps wrote, the handoffs they sent, and the external actions they requested. Retcon is conservative: a read means the model *could* have used a value, not that it did.

Recovery proceeds in three stages:

- **Containment** blocks new commits that depend on quarantined inputs and cancels pending work. The bad values may still be in the database.
- **Resolution** repairs affected rows according to per-table recovery policies (MVCC restore/merge, append-only reversal, additive delta reconciliation, or mandatory human review) and routes ambiguous edits to a person. Already-dispatched external actions are marked `COMPENSATION_REQUIRED` and delivered to configured compensation sinks.
- **Healing replay** optionally returns legitimate incoming work to the queue so agents can process it against current data.

## 2. Architecture

The [Python SDK](../sdk/README.md), [Retcon Spanner MCP server](../mcp/README.md), and [Go control plane](../controlplane/README.md) communicate through a shared [Spanner schema](../schema/README.md) (D4) isolated in the `retcon` named schema (D18). In the enforced deployment model, agents reach Spanner only through `retcon-mcp` (D25, D29): agent identities hold `roles/run.invoker` on the MCP service and zero Spanner IAM, so the commit gate (I2), atomic lineage (I1), read-only table policies, and escrow hold rules (I9) cannot be bypassed. `retcon-mcp` authenticates each caller from its Cloud Run-verified ID token (preferring `X-Serverless-Authorization` over `Authorization`) and enforces per-principal agent ID and step-kind bindings as well as turn ownership (D30, I13). Direct `retcon-sdk` remains embedded inside `retcon-mcp` and is used by trusted in-process code such as the demo and test harnesses. Recovery can follow those commits immediately, without waiting for a separate tracing system.

![The SDK commits data, lineage, and queued work to Spanner. The coordinator manages recovery, the dispatcher calls external services, and the detector flags untracked writes.](images/architecture.png)

The **coordinator** serves the recovery, governance, and trigger HTTP API and stores progress in Spanner so it can resume after a crash (I8). A single coordinator can manage multiple registered Spanner databases (`/v1/databases` and `/v1/db/{id}/...`, D24), isolating Spanner clients and service-account impersonation per database. Three independent per-database workers handle external action & compensation delivery (the **dispatcher**), untracked write classification & quarantine notifications (the **drift detector**), and scheduled SQL invariant rules (the **guard**). The `retcon` CLI handles brownfield onboarding (`inspect`, `attach`, `detach`), additive in-place schema upgrades (`upgrade`), quarantine-filtering views (`views`), and declarative `retcon.yaml` reconciliation (`apply`, `registry`).

Operators use the [dashboard](../dashboard/README.md) to switch databases, inspect lineage and policies/alerts, compare row versions, approve gated actions, and run recovery. In the [Cloud Run deployment](../infra/README.md) (managed by reusable Terraform modules in `infra/terraform/`, D27), the dashboard proxy verifies the operator's Identity-Aware Proxy (IAP) identity, stamps `flagged_by`, `resolved_by`, and `decided_by` server-side on both unprefixed (`/api/...`) and database-prefixed (`/api/db/{db}/...`) routes, and refuses `/api/triggers` and `/api/db/{db}/triggers` with HTTP `403` because anomaly triggers are strictly machine-to-machine. The dashboard calls the coordinator and has no direct Spanner access.

## 3. How a turn records its dependencies

Business tables are discovered dynamically from `INFORMATION_SCHEMA` and `retcon.TrackedTables` across both the default schema and customer named schemas (`schema.table`), supporting all seven Cloud Spanner scalar primary-key types (`STRING`, `INT64`, `BOOL`, `UUID`, `DATE`, `TIMESTAMP`, `BYTES`). Tables can be tracked in two modes:

- **`INLINE` mode** adds two tracking columns (`RetconStepId` and `RetconCommitTs`, optionally `HIDDEN`) to the business table.
- **`SIDECAR` mode** leaves the customer table completely untouched and stores per-row head lineage in `retcon.RowHeads`, updated atomically with each business write and batch-read at the turn's exact snapshot timestamp.

Tables marked `READ_ONLY_TRACKED` in `retcon.TablePolicies` are readable with full lineage capture, while writes are rejected by the SDK (cached and re-checked inside the commit transaction) and write tools are omitted by `retcon-mcp`.

1. **Read.** The first strong read establishes a snapshot timestamp. Subsequent reads use that timestamp, including SQL, graph queries, and vector searches. The SDK records row identities and query scopes, and checks for quarantine so it can fail early. Custom SQL and graph queries must identify their source rows. Aggregates require a filter and run locally over a bounded set of rows (I11).
2. **Think.** The model runs with no Spanner transaction open (I3). Other agents can commit, and an operator can start recovery, while the model is working. With `retcon-mcp`, the model thinks between tool calls (`begin_turn` → read/write tools → `commit_turn`), and in-flight turn state lives in `retcon.PendingTurns` (D31; cleared to `'{}'` on commit with a 1-day row deletion policy) rather than server memory so any stateless instance can serve the next call while preserving I3.
3. **Commit.** A short serializable transaction checks the inputs again (I2). If they pass, it writes the business changes, lineage, outgoing handoffs, and queued actions together (I1). It also acknowledges any handoff the turn consumed. A transaction retry repeats the checks, not the model call.

`retcon.AgentSteps` records the turn. `retcon.StepInputs` links it to the writers of rows it read, its previous turn in the conversation, and the sender of any handoff it consumed. `retcon.RowWrites` records its inserts, updates, and deletes. The lineage records hold identifiers, scopes, and timestamps rather than copies of business payloads (I10). Spanner exposes these same tables as `retcon.RetconGraph`.

## 4. How containment catches work in flight

An optional read-only **preview** shows the blast radius and proposed repairs without writing anything (I12). The results can change as agents commit new work.

Flagging (via an operator or a guardrail trigger) opens an incident and quarantines the root step in one transaction. The coordinator then searches forward, one hop at a time, using two rules:

- **Follow step dependencies.** Include readers, subsequent conversation turns, and handoff consumers of every affected step.
- **Follow the row across writers.** Include readers of an affected row from the contaminated write until restoration, even if a later writer replaced its `RetconStepId` (or `retcon.RowHeads.LastStepId`).

The second rule matters for the VIP example. Suppose the representative updates only `Email` without reading the bad tier. That edit is independent. A refund agent reading the row afterward still sees `Tier = VIP`, even though the representative is now the last writer. Retcon includes the refund agent, not the representative, in the cone.

The coordinator quarantines newly discovered steps in small batches. Each batch records the affected rows' earliest contaminated timestamps and cancels queued handoffs and pending actions **in the same transaction** that quarantines their source steps (I4). The coordinator repeats the search on fresh, strongly consistent snapshots until a sweep finds nothing new (I5). Only then is the incident `CONTAINED`.

### What if the refund agent is still thinking?

The SDK's commit check and quarantine are serializable. For a recorded dependency, there are two possible orders:

| Which commits first? | What happens next? |
| --- | --- |
| The agent | Its lineage is already visible with its writes. The next sweep can find and quarantine the new step. |
| Quarantine | The SDK rejects the dependent commit with `QuarantinedError` (returned by `retcon-mcp` as a structured `QUARANTINED` error with `stop: true`), even if the initial read succeeded. |

The check covers quarantined source steps, the previous turn, the handoff sender, and cancelled handoffs. It also compares each row's **read timestamp** with its quarantine interval, `[PoisonTs, RestoredTs)`. Before restoration the interval has no upper bound. Closing it lets new readers use the repaired row without letting a slow agent commit a decision based on the old VIP value.

## 5. How resolution preserves independent edits

After containment, the operator can request resolution. Preview and resolution use the same pure planner (`PlanRow`). For each affected row, the planner uses Spanner's version history (MVCC) to find the **base**: the row as it was one microsecond before the earliest contaminated write.

The planner compares versions immediately before and after each contaminated write to identify the columns it changed. To find independent edits, it compares the result of each bad write with the version just before the next one. For the last bad write, it compares the result with the live row. The coordinator reads the live row inside the transaction that applies the repair, executes batches in referential-integrity order (3-phase `REINSERT` top-down → `RESTORE`/`MERGE` → `DELETE` bottom-up across `INTERLEAVE` and `FOREIGN KEY` edges), and demotes any parent delete with a live referencing child row to `REFERENTIAL_CONFLICT` review (D19).

### Per-table recovery policies

Every tracked table defaults to `MVCC_RESTORE`, or can opt into a domain-specific policy in `retcon.TablePolicies`:

| Policy | Behavior |
| --- | --- |
| `MVCC_RESTORE` | Deletes unedited poisoned inserts, reinserts deleted bases (leaving later independent deletions intact), merges non-overlapping healthy edits, and routes overlapping edits, edited inserts, same-value clean writes after poison, `REFERENTIAL_CONFLICT`, or `RETENTION_EXPIRED` rows to review (I6, I7). |
| `APPEND_REVERSAL` | For unedited poisoned inserts, posts a compensating reversal row (configured declaratively via `ReversalConfig`, `mode: "ROW"`) or enqueues an escrowed reversal action (`mode: "ACTION"`, honoring `HoldRules` and approval gating) atomically with `RestoredTs` so resume cannot double-post (I8). Never mutates business columns of the poisoned row, but re-stamps its tracking metadata to the clean `RETCON` step—touching only `retcon.RowHeads` for `SIDECAR` tables (D22). Updates/deletes route to `POLICY_REVIEW`. |
| `DELTA_RECONCILE` | For designated additive columns (`DeltaColumns`), subtracts the poisoned delta `Σ(after_i − before_i)` from the live value even when concurrent healthy writes touched the same column (D21). Non-delta columns follow MVCC overlap rules. A `CHECK` constraint violation (such as a balance going negative) routes to `CONSTRAINT_VIOLATION` review with the row still quarantined. |
| `REVIEW_ALWAYS` | Routes any row with changes to undo to `POLICY_REVIEW` (no-op rows close without a review item). |
| `READ_ONLY_TRACKED` | Never written automatically by the resolver; any recorded write routes to `POLICY_REVIEW`. |

Even an unchanged value can matter under `MVCC_RESTORE`. Suppose the representative independently verified the customer's eligibility and wrote `VIP` again. `retcon.RowWrites` shows a later clean write, but no column difference explains it. The planner requests review rather than silently restoring the old tier.

A reviewer can choose `keep_current`, `restore_base` (returning `409` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables, or while blocking child rows remain), or `apply_policy` (which re-runs the table's reversal or reconcile plan inside the write transaction). Each repair records a `RETCON` step and closes the row's quarantine interval atomically with the write. The incident reaches `RESOLVED` only after all open reviews are closed.

## 6. External actions, compensation, and healing replay

### Escrow, dynamic holds, approval gating, and multi-sink routing

The SDK holds each action in escrow for a configurable base window (`retcon.EscrowPolicies.HoldSeconds`) plus any matching dynamic `HoldRules` (shared vectors in `schema/hold_rule_vectors.json`). Rules can extend the hold and/or require operator approval (`ApprovalStatus = 'REQUIRED'`), in which case the action is not sent to `retcon_ActionQueue` until an operator approves it via `POST /v1/actions/{id}/approval` (or rejects/cancels it).

After the hold expires, the dispatcher claims the action in one transaction: it verifies the action is `PENDING`, its source step is `CLEAN`, and re-evaluates live `HoldRules` against `CreatedAt` so an out-of-date SDK cannot shorten a hold or bypass approval (I9). If an action with `ApprovalStatus IS NULL` matches a live approval-required rule at claim time, the claim transaction sets `ApprovalStatus = 'REQUIRED'` and acks the queue message without sending. Otherwise, the dispatcher marks the action `SENDING`, removes the queue message, and calls the configured sink **outside** that transaction—routing per `ActionType` to **Pub/Sub**, **HTTP** (with `none`, OIDC ID token, or Secret Manager bearer auth), **Cloud Workflows** (at-least-once with `action_id` in the execution argument), or the default `-sink`/`-sink-url` fallback.

- **Before the claim**, containment cancels the pending action and removes its queue message.
- **After the claim**, the request may already have reached the external service. Containment marks both `SENDING` and `SENT` actions `COMPENSATION_REQUIRED`.
- **Crash recovery**: if the dispatcher crashes mid-send, it retries stuck `SENDING` actions with the same `ActionId` as the idempotency key (D10). Receivers must deduplicate by `ActionId`.

### Compensation delivery

For actions in `COMPENSATION_REQUIRED` with `SentAt` set whose `ActionType` has a configured compensation sink (`CompensationSinkType` / `CompensationSinkConfig`), a dispatcher sweeper sends compensation events asynchronously without slowing containment (D23). Delivery uses the same exclusive-claim, at-least-once model as D10:

1. Claiming checks (against Spanner `CURRENT_TIMESTAMP()` in the claim transaction) that `Status = 'COMPENSATION_REQUIRED'`, `SentAt IS NOT NULL`, `CompensationSentAt IS NULL`, and either `CompensationStatus IS NULL` or `CompensationStatus = 'SENDING'` with `CompensationSendingAt` null or older than the stuck threshold.
2. The claim transaction sets `CompensationStatus = 'SENDING'` and `CompensationSendingAt = PENDING_COMMIT_TIMESTAMP()`.
3. Outside the transaction, the dispatcher invokes the compensation sink with `Idempotency-Key: <ActionId>:compensation` (receivers must deduplicate on that key), then records `CompensationStatus = 'SENT'` and `CompensationSentAt`. If the dispatcher crashes after sending and before recording `SENT`, a retry occurs only after the stuck threshold with the same idempotency key.

### Which work is replayed?

For a resolved incident, healing replay selects handoffs **sent from outside the cone and consumed inside it**. It skips the flagged step's own incoming handoff by default, so the original prompt-injected ticket is not automatically reintroduced. It does not resend refunds or reproduce the model's previous output.

The coordinator creates new handoffs under a `RETCON` step. Each points to its original through a unique `ReplayOf` reference, so retrying replay does not enqueue the same work twice. Agents process the new handoffs against current data and record fresh lineage.

## 7. Legacy coexistence, guardrails, and limits

- **Legacy traffic coexistence & drift classification.** Non-agent services sharing the database can tag transactions via Spanner `transaction_tag` and register rules in `retcon.DriftRules` (`TRUSTED` vs `DRIFT`). Untagged writes (empty `transaction_tag`) never match any `TRUSTED` rule, including a bare `*`, and always record `retcon.DriftEvents`. Crucially, a write to a currently quarantined row **always** produces an idempotent `QUARANTINED_ROW_MUTATED_EXTERNALLY` alert in `retcon.Alerts` even when tagged `TRUSTED` (and still reaches I7 review at resolution). The detector also publishes quarantine state changes to Pub/Sub (`-notify-topic`) and posts alerts to `-alert-webhook`. Read-only consumers can query `<Table>_Clean` views (`retcon views`) that hide rows with an open quarantine interval. Detection remains asynchronous: it cannot block a direct write or reconstruct what an untrusted writer read.
- **Anomaly & guardrail triggers.** External detectors (such as Model Armor or fraud pipelines) and the scheduled `guard` SQL rule evaluator (`retcon.GuardRules`) invoke `POST /v1/triggers` (or `/v1/db/{id}/triggers`) in `contain` or `preview` mode, deduplicated via `retcon.GuardTriggers` and alerting via Slack/PagerDuty/webhook channels ([guardrails.md](guardrails.md)). The dashboard proxy refuses `/api/triggers` and `/api/db/{db}/triggers` with `403` so triggers remain machine-to-machine only.
- **Missing rows.** The SDK records query scopes in `retcon.StepScopes`, but containment and the commit check do not yet use them to infer dependencies on absent results (deferred in M2.4). Messages exchanged outside tracked channels are also invisible.
- **History and retention.** The schema configures seven days of MVCC row versions (`version_retention_period = '7d'`). Expired versions route to `RETENTION_EXPIRED` human review; forensic replay (M5.3) remains deferred.

Milestones **M0–M10** are complete (deferred post-MVP tasks are M0.3, M2.4, and M5.3; M4.2 was withdrawn and M4.3 dropped by D28). See the [roadmap](../tasks/README.md), [decisions](decisions.md), [invariants](invariants.md), [guardrails](guardrails.md), and [contracts](contracts.md).

## 8. Support swarm acceptance checks

The [support swarm demo](../demo/README.md) exercises the VIP incident on real Cloud Spanner with Gemini on the affected path. Fourteen downstream agents produce 60 derived rows and request three refunds through a workflow that uses SQL, vector memory, graph queries, and handoffs. Twenty simulated agents generate unrelated traffic.

`make check-demo` runs the [five end-to-end checks](../e2e/tests/test_m5_2_demo_acceptance.py):

1. Containment finishes in under one second, healthy throughput stays at or above 80% of baseline, and no healthy step is quarantined.
2. An agent paused after reading the bad data cannot commit once quarantine takes effect.
3. Two pending refunds are cancelled and one dispatched refund is marked for compensation.
4. Recovery restores uncontested data and sends an overlapping human edit to review.
5. The drift detector flags a direct write that bypassed the SDK.

The performance thresholds apply to this workload, not to every deployment. The [demo results](../demo/README.md) report measured latency and throughput; the [commit race tests](../e2e/tests/test_m2_2_commit_gate_race.py) exercise both transaction orders from §4; `e2e/tests/test_m6_6_brownfield_attach_e2e.py`, `e2e/tests/test_m8_1_mcp_e2e.py`, and `e2e/tests/test_deployed_m7_m8.py` cover multi-domain brownfield attach, MCP recovery, policies, coexistence, multi-sink escrow, guardrails, and multi-database isolation.

## 9. Cloud Support Portal (M10)

To exercise Retcon interactively in a live, all-Gemini deployment without touching the M5 benchmark or existing databases, M10 adds the **Cloud Support Portal** (D33; see [m10-cloud-support-portal.md](../tasks/m10-cloud-support-portal.md)). It runs in its own isolated Spanner database (`demo/schema/support_portal.sql`, layered after `demo/schema/support_swarm.sql` with an untracked `portal` schema for operational tables) and isolated Terraform root (`infra/terraform/live/support-portal`), reusing `infra/terraform/modules/retcon` with distinct `portal-*` names and Pub/Sub topics.

- **Enforced MCP path:** Agent workers (`demo/src/retcon_demo/portal/`) hold zero Spanner IAM and execute every read, write, vector search, named query (`run_customer_links`), handoff, and escrowed refund strictly through `retcon-mcp` (D29–D32, I13). Every Gemini call is metered against daily, run, and per-case attempt ceilings by the controller, which owns `roles/spanner.databaseUser` only on the portal database and dispatches work through Cloud Tasks.
- **Sandbox escrow sink:** `refund_instant` (1 s hold) and `refund_standard` (600 s hold) route via HTTP OIDC (declared in `infra/support-portal.example.yaml`) to a Spanner-less sandbox sink that records delivery and compensation receipts through the controller using `Idempotency-Key`.
- **Support UI & operator handoff:** A separate Google Liquid Glass SPA (`dashboard/web/src/support/`) sits behind `dashboard/support.go` (`RETCON_APP_MODE=support`, Cloud Run IAP, zero Spanner or coordinator IAM). Quarantined records render as restricted placeholders and link directly to the companion Retcon operator dashboard (`?db=`) for containment, MVCC repair, and conflict review.
