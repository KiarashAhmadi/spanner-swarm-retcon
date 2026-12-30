# Retcon: live recovery for AI agents on Cloud Spanner

A support agent mistakes a customer's claim of VIP status for a verified fact. Other agents read the new tier, store it in memory, and request refunds. Meanwhile, a support representative corrects the customer's email address.

Restoring the database to a point before the mistake would also discard the email correction. Restoring just the customer row would still leave the derived memories and refund requests in place. **Retcon follows the dependencies of a bad decision rather than rolling back a time range.** It stops affected work, repairs what it can, and leaves unrelated traffic running.

## 1. What Retcon recovers

The unit of recovery is a **step**. Each committed turn records one step, whether the caller is an agent (`AGENT`) or a trusted writer (`HUMAN` or `IMPORT`). The coordinator records its own repairs and replays as `RETCON` steps. An operator or guardrail identifies the bad step. Retcon does not decide whether a model's answer was wrong.

The flagged step and its direct and indirect dependents form the **causal cone**. Its **blast radius** includes the rows those steps wrote and the handoffs they sent. Retcon is conservative: a read means the model *could* have used a value, not that it did.

Recovery proceeds in three stages:

- **Containment** blocks new commits that depend on quarantined inputs and cancels queued handoffs from quarantined steps. The bad values may still be in the database.
- **Resolution** repairs affected rows according to per-table recovery policies (MVCC restore/merge, append-only reversal, additive delta reconciliation, or mandatory human review) and routes ambiguous edits to a person.
- **Healing replay** optionally returns legitimate incoming work to the queue so agents can process it against current data; applications own deduplication and idempotency for any external side effects triggered when replayed work executes.

## 2. Architecture

The [Retcon Spanner MCP server](../mcp/README.md) is the **sole gateway for tracked turns**. Agents, workers, and trusted `IMPORT` and `HUMAN` writers all use MCP tools. The Python engine is private to the server, not a separate client library ([D38](decisions.md)). The [Go control plane](../controlplane/README.md) reads committed lineage directly from the same database. It need not wait for a separate tracing system or Change Stream.

The shared [Spanner schema](../schema/README.md) is the contract between the two services. Retcon stores its tables and property graph in the `retcon` named schema. The handoff queue, `retcon_HandoffQueue`, is a top-level object. Each MCP service targets one database; the diagram shows the recovery boundary for that database.

![retcon-mcp commits data, lineage, and queued handoffs to Spanner. The coordinator manages recovery.](images/architecture.png)

In the **Cloud Run deployment**, agents and workers have `roles/run.invoker` on the MCP service and no Spanner IAM roles. In `cloud-run` mode, `retcon-mcp` uses the Cloud Run-verified ID token to enforce the caller's permitted agent IDs and step kinds. Callers can receive handoffs only for their bound agents and use only turns they started (D30, I13). Local stdio defaults to a single `local` principal, not Cloud Run identity verification. See the [MCP contract](contracts.md#14-retcon-spanner-mcp-server-retcon-mcp-d25-d29-d30-d31-d32-d38) for transport and authentication settings.

The **coordinator** serves the recovery, governance, and trigger HTTP API and stores progress in Spanner so it can resume after a crash (I8). A single coordinator can manage multiple registered Spanner databases (`/v1/databases` and `/v1/db/{id}/...`, D24), isolating Spanner clients and service-account impersonation per database. A scheduled per-database **guard** job evaluates SQL invariant rules (`retcon.GuardRules`). The `retcon` CLI handles brownfield onboarding (`inspect`, `attach`, `detach`), additive schema upgrades (`upgrade`), explicit removal of legacy action objects (`retire-actions`), quarantine-filtering views (`views`), and declarative `retcon.yaml` reconciliation (`apply`, `registry`).

Operators use the [dashboard](../dashboard/README.md) to switch databases, inspect lineage and policies/alerts, compare row versions, and run recovery. In the [Cloud Run deployment](../infra/README.md) (managed by reusable Terraform modules in `infra/terraform/`, D27), the dashboard proxy verifies the operator's Identity-Aware Proxy (IAP) identity, stamps `flagged_by` and `resolved_by` server-side on both unprefixed (`/api/...`) and database-prefixed (`/api/db/{db}/...`) routes, and refuses `/api/triggers` and `/api/db/{db}/triggers` with HTTP `403` because anomaly triggers are strictly machine-to-machine. The dashboard calls the coordinator and has no direct Spanner access.

## 3. How a turn records its dependencies

Business tables are discovered dynamically from `INFORMATION_SCHEMA` and `retcon.TrackedTables` across both the default schema and customer named schemas (`schema.table`), supporting seven primary-key types (`STRING`, `INT64`, `BOOL`, `UUID`, `DATE`, `TIMESTAMP`, `BYTES`). Tables can be tracked in two modes:

- **`INLINE` mode** adds two tracking columns (`RetconStepId` and `RetconCommitTs`, optionally `HIDDEN`) to the business table.
- **`SIDECAR` mode** leaves the customer table completely untouched and stores per-row head lineage in `retcon.RowHeads`, updated atomically with each business write and batch-read at the turn's exact snapshot timestamp.

Tables marked `READ_ONLY_TRACKED` in `retcon.TablePolicies` are readable with full lineage capture, while writes are rejected by the internal engine (cached and re-checked inside the commit transaction) and write tools are omitted by `retcon-mcp`.

1. **Begin.** `begin_turn` creates an `OPEN` row in `retcon.PendingTurns` for the caller. Open turns expire after 30 minutes by default. This deadline is separate from Spanner's one-day row deletion policy for storage cleanup.
2. **Read.** The first strong business read establishes the snapshot timestamp for subsequent reads, including vector searches. The engine records source rows and query scopes and checks for quarantine early. Callers cannot submit raw SQL or GQL: operators register bounded named queries with declared sources, exposed as `run_<name>` tools. Aggregate tools require a filter and compute results over a bounded set of rows (I11).
3. **Think and stage.** The model runs between tool calls with no Spanner transaction open (I3). Any server instance can resume the turn from its durable state, including staged writes and handoffs. `abort_turn` discards an open turn without writing business data.
4. **Commit.** `commit_turn` verifies ownership, version, and expiry and checks the inputs again inside a short serializable transaction (I2). It writes business changes and lineage, sends outgoing handoffs, acknowledges any consumed handoff, and marks the turn `COMMITTED` with its staged state cleared, all atomically (I1). Transaction retries repeat the checks, not the model call. Retrying `commit_turn` with the same ID returns the original result while the committed turn record exists.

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

The planner compares versions immediately before and after each contaminated write to identify the columns it changed. To find independent edits, it compares the result of each bad write with the version just before the next one. For the last bad write, it compares the result with the live row. The coordinator reads the live row inside the transaction that applies the repair, executes batches in referential-integrity order (3-phase `REINSERT` top-down → `RESTORE`/`MERGE` → `DELETE` bottom-up across `INTERLEAVE` and `FOREIGN KEY` edges), and routes a parent delete to `REFERENTIAL_CONFLICT` review if a live child would remain outside that transaction's delete set (D19).

### Per-table recovery policies

Every tracked table defaults to `MVCC_RESTORE`, or can opt into a domain-specific policy in `retcon.TablePolicies`:

| Policy | Behavior |
| --- | --- |
| `MVCC_RESTORE` | Deletes unedited poisoned inserts, reinserts deleted bases (leaving later independent deletions intact), merges non-overlapping healthy edits, and routes overlapping edits, edited inserts, same-value clean writes after poison, `REFERENTIAL_CONFLICT`, or `RETENTION_EXPIRED` rows to review (I6, I7). |
| `APPEND_REVERSAL` | For unedited poisoned inserts, posts a compensating reversal row (configured declaratively via `ReversalConfig`, `mode: "ROW"`) atomically with `RestoredTs` so resume cannot double-post (I8). Never mutates business columns of the poisoned row, but re-stamps its tracking metadata to the clean `RETCON` step—touching only `retcon.RowHeads` for `SIDECAR` tables (D22). Updates/deletes (and any stored legacy `mode: "ACTION"` policy) route to `POLICY_REVIEW`. |
| `DELTA_RECONCILE` | For configured additive `INT64` or `NUMERIC` columns, subtracts `Σ(after_i − before_i)` for poisoned writes from the live value, preserving independent increments (D21). Missing base or live rows fall back to MVCC rules; an uncomputable delta goes to review. Non-delta columns follow MVCC overlap rules. A `CHECK` constraint violation (such as a balance going negative) routes to `CONSTRAINT_VIOLATION` review with the row still quarantined. |
| `REVIEW_ALWAYS` | Routes any row with changes to undo to `POLICY_REVIEW` (no-op rows close without a review item). |
| `READ_ONLY_TRACKED` | Never written automatically by the resolver; any recorded write routes to `POLICY_REVIEW`. |

Even an unchanged value can matter under `MVCC_RESTORE`. Suppose the representative independently verified the customer's eligibility and wrote `VIP` again. `retcon.RowWrites` shows a later clean write, but no column difference explains it. The planner requests review rather than silently restoring the old tier.

A reviewer can choose `keep_current`, `restore_base` (when history and policy permit), or `apply_policy` (only for reversal or reconciliation). `restore_base` returns `409` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables or when a delete would affect a remaining child. Approving a delta reconciliation does not override conflicts: the coordinator rechecks the live row and returns `409` if it cannot safely reconcile. See the [review rules](contracts.md#8-surgical-undo--review-d7-d9-i6-i7-i12).

Each repair records a `RETCON` step and closes the row's quarantine interval atomically with the write. The incident reaches `RESOLVED` only after all open reviews are closed.

## 6. Healing replay

Retcon recovers tracked agent state in Cloud Spanner only; it never sends or reverses external requests during replay or undo ([D34](decisions.md)).

### Which work is replayed?

For a resolved incident, healing replay selects handoffs **sent from outside the cone and consumed inside it**. It skips the flagged step's own incoming handoff unless the operator sets `include_root: true`, so the original prompt-injected ticket is not automatically reintroduced. Replay does not rerun the poisoned chain or reproduce the model's previous output.

The coordinator creates new handoffs under a `RETCON` step. Each points to its original through a unique `ReplayOf` reference, so retrying replay does not enqueue the same work twice. Agents process the new handoffs against current data and record fresh lineage.

### Application responsibility for external effects

Replaying an incoming handoff causes an agent to run again against current database state and write new tracked rows. If an application triggers external side effects (such as payments, emails, or webhooks) in response to agent-written rows, the application owns deduplication, idempotency, and compensation. Retcon never sends, suppresses, or reverses external requests during replay or undo.

## 7. Clean views, guardrails, and limits

- **Clean views & direct writes.** Read-only consumers can query `<Table>_Clean` views (`retcon views`) that hide rows with an open quarantine interval. These reads do not record turn inputs. Direct writes outside MCP have no tracked step or read dependencies and are **not** monitored asynchronously (D36). The resolver can still detect changes to affected rows by comparing versions. Under `MVCC_RESTORE`, disjoint edits merge and overlapping edits go to review (I7).
- **Anomaly & guardrail triggers.** External detectors (such as Model Armor or fraud pipelines) and the scheduled `guard` SQL rule evaluator (`retcon.GuardRules`) invoke `POST /v1/triggers` (or `/v1/db/{id}/triggers`) in `contain` or `preview` mode, deduplicated via `retcon.GuardTriggers` and alerting via Slack/PagerDuty/webhook channels ([guardrails.md](guardrails.md)). The dashboard proxy refuses `/api/triggers` and `/api/db/{db}/triggers` with `403` so triggers remain machine-to-machine only.
- **Missing rows.** `retcon-mcp` records query scopes in `retcon.StepScopes`, but containment and the commit check do not yet use them to infer dependencies on absent results (deferred in M2.4). Messages exchanged outside tracked channels are also invisible.
- **History and retention.** The schema configures seven days of MVCC row versions (`version_retention_period = '7d'`). Expired versions route to `RETENTION_EXPIRED` human review; forensic replay (M5.3) remains deferred.

See the [milestone index](../tasks/README.md) for current scope and deferred work. The [invariants](invariants.md) link each guarantee to its tests; the [contracts](contracts.md) specify the schema and APIs.

## 8. Support swarm acceptance checks

The [support swarm demo](../demo/README.md) exercises the VIP incident through a loopback `retcon-mcp` server on real Cloud Spanner with Gemini on the affected path. Fourteen downstream agents produce 60 derived rows (including three tracked `Refunds` rows) using the named query tools `run_demo_customer_tier` (SQL) and `run_demo_support_links` (GQL), vector memory, and handoffs. Twenty simulated agents generate unrelated traffic.

`make check-demo` runs the [five end-to-end checks](../demo/tests/test_m5_2_demo_acceptance.py):

1. Containment finishes in under one second, healthy throughput stays at or above 80% of baseline, no healthy work is blocked by quarantine, and other healthy-worker errors stay at or below 1%.
2. An agent paused after reading the bad data cannot commit once quarantine takes effect.
3. The pending contaminated handoff is cancelled, the two inserted poisoned `Refunds` rows are deleted, and the seeded `Refunds` row is merged back to its pre-poison amount and status while preserving an independent human `ReviewNote` edit.
4. Recovery restores uncontested data and sends an overlapping human edit to review.
5. Under `MVCC_RESTORE`, a direct Spanner edit during quarantine on an independent field survives the merge while an overlapping edit routes to human review, with zero alerts emitted.

The performance thresholds apply to this workload, not to every deployment. The [demo results](../demo/README.md) report measured latency and throughput; the [commit race tests](../e2e/tests/test_m2_2_commit_gate_race.py) exercise both transaction orders from §4; `e2e/tests/test_m6_6_brownfield_attach_e2e.py`, `e2e/tests/test_m8_1_mcp_e2e.py`, and `e2e/tests/test_deployed_m7_m8.py` cover multi-domain brownfield attach, MCP recovery, policies, clean views, guardrails, and multi-database isolation.

## 9. Cloud Support Portal (M10)

To exercise Retcon interactively in a live, all-Gemini deployment without touching the M5 benchmark or existing databases, M10 adds the **Cloud Support Portal** (D33; see [m10-cloud-support-portal.md](../tasks/m10-cloud-support-portal.md)). It runs in its own isolated Spanner database (`demo/schema/support_portal.sql`, layered after `demo/schema/support_swarm.sql` with an untracked `portal` schema for operational tables) and isolated Terraform root (`demo/infra/terraform/live/support-portal`, D41; see [demo/infra/README.md](../demo/infra/README.md)), reusing `infra/terraform/modules/retcon` with distinct `portal-*` names without deploying `infra/terraform/live/runtime` first.

- **Enforced MCP path:** Agent workers (`demo/src/retcon_demo/portal/`) hold zero Spanner IAM and execute every read, write, vector search, named query (`run_customer_links`), and handoff strictly through `retcon-mcp` (D29–D32, I13). Under [D38](decisions.md) (M13.3), the controller executes all nine tracked `IMPORT`/`HUMAN` write paths through `retcon-mcp` using the idempotent two-phase protocol in [contracts.md](contracts.md) §16 (reserving pending operations in `portal.Meta`, committing one fully staged MCP turn per batch, finalizing `portal.*` conditionally, and recovering via `/internal/reconcile`), keeping direct Spanner mutations confined to untracked `portal.*` while workers remain strictly `AGENT`-only. The controller can read operational projections for display, quarantine masking, handoff and replay discovery, and commit verification. These reads never replace tracked turn inputs. Every Gemini call is metered against daily, run, and per-case attempt ceilings by the controller, which owns `roles/spanner.databaseUser` only on the portal database and dispatches work through Cloud Tasks.
- **Tracked work records:** Refund rows and `WorkReceipts` are written directly as tracked Spanner tables through `retcon-mcp` (D34); Retcon contains and repairs them in Spanner directly, while applications own any external payment effects.
- **Support UI & operator handoff:** The [portal](../demo/README.md#cloud-support-portal-m10) has its own Go proxy and React/Vite app in `demo/portal/`, separate from the operator dashboard ([D42](decisions.md)). The proxy verifies Cloud Run IAP identity and forwards only permitted desk requests to the controller. It has no Spanner or coordinator IAM. The UI shows restricted placeholders for quarantined data. Links to the companion operator dashboard include the portal database ID (`?db=`), so operators can investigate, contain and repair incidents in the right database.
