# Retcon: live recovery for AI agents on Cloud Spanner

A support agent mistakes a customer's claim of VIP status for a verified fact. Other agents read the new tier, store it in memory, and request refunds. Meanwhile, a support representative corrects the customer's email address.

Restoring the database to a point before the mistake would also discard the email correction. Restoring just the customer row would still leave the derived memories and refund requests in place. **Retcon follows the dependencies of a bad decision rather than rolling back a time range.** It stops affected work, repairs what it can, and leaves unrelated traffic running.

## 1. What Retcon recovers

The unit of recovery is a **step**. Each committed turn records one step, whether the caller is an agent (`AGENT`) or a trusted writer (`HUMAN` or `IMPORT`). The coordinator records its own repairs and replays as `RETCON` steps. An operator or guardrail identifies the bad step. Retcon does not decide whether a model's answer was wrong.

The flagged step and its direct and indirect dependents form the **causal cone**. Its **blast radius** includes the rows those steps wrote and the handoffs they sent. Retcon is conservative: a read means the model *could* have used a value, not that it did.

Recovery proceeds in three stages:

- **Containment** blocks new commits that depend on quarantined inputs and cancels queued handoffs from quarantined steps. The bad values may still be in the database.
- **Resolution** repairs affected rows according to per-table recovery policies and routes ambiguous edits to a person.
- **Healing replay** optionally returns legitimate incoming work to the queue so agents can process it against current data.

## 2. Architecture

The [Retcon Spanner MCP server](../mcp/README.md) (`retcon-mcp`) is the **only gateway for tracked turns**. Agents, workers, and trusted `IMPORT` and `HUMAN` writers all use its tools. The Python engine is private to the server, not a separate client library.

The [Go control plane](../controlplane/README.md) reads committed lineage directly from the same database. It does not wait for a separate tracing system or change stream.

The shared [Spanner schema](../schema/README.md) is the only contract between the two. Retcon stores its tables and property graph in the `retcon` named schema. The handoff queue, `retcon_HandoffQueue`, is a top-level object because Spanner does not support queues in named schemas. Each MCP service targets one database; the diagram shows the recovery boundary for that database.

![retcon-mcp commits data, lineage, and queued handoffs to Spanner. The coordinator manages recovery.](images/architecture.png)

### Caller identity

In the Cloud Run deployment, agents and workers have `roles/run.invoker` on the MCP service and no Spanner IAM roles. In `cloud-run` mode, `retcon-mcp` uses the Cloud Run-verified ID token to enforce the caller's permitted agent IDs and step kinds. Callers receive handoffs only for their bound agents and use only turns they started (I13).

Local stdio defaults to a single `local` principal without Cloud Run identity verification. See [contracts.md, "MCP server"](contracts.md#mcp-server) for transport and authentication settings.

### Control plane

The **coordinator** serves the recovery, governance, and trigger HTTP API. It stores its progress in Spanner so it can resume after a crash (I8). One coordinator can manage several registered databases (`/v1/databases` and `/v1/db/{id}/...`), with a separate Spanner client and service-account impersonation for each.

A scheduled **guard** job per database evaluates SQL rules from `retcon.GuardRules`.

The `retcon` CLI onboards existing databases (`inspect`, `attach`, `detach`), creates quarantine-filtering views (`views`), and reconciles a declarative `retcon.yaml` (`apply`, `registry`). The `migrate` CLI creates or drops a database with the Retcon DDL.

### Dashboard

Operators use the [dashboard](../dashboard/README.md) to switch databases, inspect lineage, policies and alerts, compare row versions, and run recovery. It calls the coordinator and has no Spanner access.

In the [Cloud Run deployment](../infra/README.md), built from the Terraform modules in `infra/terraform/`, the dashboard proxy:

- verifies the operator's Identity-Aware Proxy (IAP) identity;
- stamps `flagged_by` and `resolved_by` server-side on both `/api/...` and `/api/db/{db}/...` routes;
- refuses `/api/triggers` and `/api/db/{db}/triggers` with HTTP `403`, because triggers are machine-to-machine only.

## 3. How a turn records its dependencies

Retcon discovers business tables from `INFORMATION_SCHEMA` and `retcon.TrackedTables`, in the default schema and in customer named schemas (`schema.table`). Primary keys may use seven types: `STRING`, `INT64`, `BOOL`, `UUID`, `DATE`, `TIMESTAMP` and `BYTES`.

A table is tracked in one of two modes:

| Mode | Where row lineage lives |
| --- | --- |
| `INLINE` | Two tracking columns on the business table: `RetconStepId` and `RetconCommitTs`, optionally `HIDDEN`. |
| `SIDECAR` | `retcon.RowHeads`. The customer table is untouched. The head row is written atomically with each business write and batch-read at the turn's snapshot timestamp. |

Tables marked `READ_ONLY_TRACKED` in `retcon.TablePolicies` can be read with full lineage capture. The engine rejects writes to them, checking again inside the commit transaction, and `retcon-mcp` omits their write tools.

A turn has four phases:

1. **Begin.** `begin_turn` creates an `OPEN` row in `retcon.PendingTurns` for the caller. Open turns expire after 30 minutes by default. Separately, a one-day row deletion policy cleans up old rows.
2. **Read.** The first strong business read sets the snapshot timestamp for later reads, including vector searches. The engine records source rows and query scopes and checks for quarantine early. Callers cannot submit raw SQL or GQL. Operators register bounded named queries with declared sources, exposed as `run_<name>` tools. Aggregate tools require a filter and compute over a bounded set of rows (I11).
3. **Think and stage.** The model runs between tool calls with no Spanner transaction open (I3). Any server instance can resume the turn from its durable state, including staged writes and handoffs. `abort_turn` discards an open turn without writing business data.
4. **Commit.** `commit_turn` verifies ownership, version and expiry, then checks the inputs again inside a short serializable transaction (I2). In that one transaction it writes business changes and lineage, sends outgoing handoffs, acknowledges any consumed handoff, and marks the turn `COMMITTED` with its staged state cleared (I1). Transaction retries repeat the checks, not the model call. Retrying `commit_turn` with the same ID returns the original result while the committed turn record exists.

`retcon.AgentSteps` records the turn. `retcon.StepInputs` links it to the writers of rows it read, its previous turn in the conversation, and the sender of any handoff it consumed. `retcon.RowWrites` records its inserts, updates and deletes. Lineage holds identifiers, scopes and timestamps, not copies of business payloads (I10). Spanner exposes these tables as the property graph `retcon.RetconGraph`.

## 4. How containment catches work in flight

An optional read-only **preview** shows the blast radius and proposed repairs without writing anything (I12). The result can change as agents commit new work.

Flagging, by an operator or a guardrail trigger, opens an incident and quarantines the root step in one transaction. The coordinator then searches forward one hop at a time, using two rules:

- **Follow step dependencies.** Include readers, later conversation turns, and handoff consumers of every affected step.
- **Follow the row across writers.** Include readers of an affected row from the contaminated write until restoration, even if a later writer replaced its `RetconStepId` (or `retcon.RowHeads.LastStepId`).

The second rule matters for the VIP example. Suppose the representative updates only `Email` without reading the bad tier. That edit is independent. A refund agent reading the row afterward still sees `Tier = VIP`, even though the representative is now the last writer. Retcon includes the refund agent, not the representative, in the cone.

The coordinator quarantines newly discovered steps in small batches. Each batch records the affected rows' earliest contaminated timestamps and cancels queued handoffs **in the same transaction** that quarantines their source steps (I4). The coordinator repeats the search on fresh, strongly consistent snapshots until a sweep finds nothing new (I5). Only then is the incident `CONTAINED`.

### What if the refund agent is still thinking?

The engine's commit check and quarantine are serializable. For a recorded dependency, there are two possible orders:

| Which commits first? | What happens next? |
| --- | --- |
| The agent | Its lineage is already visible with its writes. The next sweep finds and quarantines the new step. |
| Quarantine | The commit gate rejects the dependent commit. `retcon-mcp` returns a structured `QUARANTINED` error with `stop: true`, even if the initial read succeeded. |

The check covers quarantined source steps, the previous turn, the handoff sender, and cancelled handoffs. It also compares each row's **read timestamp** with its quarantine interval, `[PoisonTs, RestoredTs)`. Before restoration the interval has no upper bound. Closing it lets new readers use the repaired row without letting a slow agent commit a decision based on the old VIP value.

## 5. How resolution preserves independent edits

After containment, the operator can request resolution. Preview and resolution use the same pure planner (`PlanRow`). For each affected row, the planner uses Spanner's version history (MVCC) to find the **base**: the row as it was one microsecond before the earliest contaminated write.

The planner compares the versions immediately before and after each contaminated write to find the columns it changed. To find independent edits, it compares the result of each bad write with the version just before the next one. For the last bad write, it compares the result with the live row.

The coordinator reads the live row inside the transaction that applies the repair. It runs batches in referential-integrity order across `INTERLEAVE` and `FOREIGN KEY` edges:

1. `REINSERT`, parents first;
2. `RESTORE` and `MERGE`;
3. `DELETE`, children first.

A parent delete goes to `REFERENTIAL_CONFLICT` review if a live child would remain outside that transaction's delete set.

### Per-table recovery policies

Every tracked table defaults to `MVCC_RESTORE` and can opt into another policy in `retcon.TablePolicies`:

| Policy | Behavior |
| --- | --- |
| `MVCC_RESTORE` | Deletes unedited poisoned inserts, reinserts deleted bases (leaving later independent deletions intact), and merges non-overlapping healthy edits. Overlapping edits, edited inserts, same-value clean writes after poison, `REFERENTIAL_CONFLICT` and `RETENTION_EXPIRED` rows go to review (I6, I7). |
| `APPEND_REVERSAL` | For an unedited poisoned insert, posts a compensating reversal row (configured with `ReversalConfig`, `mode: "ROW"`) atomically with `RestoredTs`, so a resume cannot post twice (I8). Never changes the poisoned row's business columns, but re-stamps its tracking metadata to the clean `RETCON` step; for `SIDECAR` tables that touches only `retcon.RowHeads`. Updates and deletes go to `POLICY_REVIEW`. |
| `DELTA_RECONCILE` | For configured additive `INT64` or `NUMERIC` columns, subtracts `Σ(after_i − before_i)` of the poisoned writes from the live value, preserving independent increments. Missing base or live rows fall back to MVCC rules; an uncomputable delta goes to review. Other columns follow MVCC overlap rules. A `CHECK` constraint violation, such as a balance going negative, goes to `CONSTRAINT_VIOLATION` review with the row still quarantined. |
| `REVIEW_ALWAYS` | Sends any row with changes to undo to `POLICY_REVIEW`. Rows with nothing to undo close without a review item. |
| `READ_ONLY_TRACKED` | Never written by the resolver. Any recorded write goes to `POLICY_REVIEW`. |

Even an unchanged value can matter under `MVCC_RESTORE`. Suppose the representative independently verified the customer's eligibility and wrote `VIP` again. `retcon.RowWrites` shows a later clean write, but no column difference explains it. The planner requests review rather than silently restoring the old tier.

A reviewer can choose:

- `keep_current`;
- `restore_base`, when history and policy permit. It returns `409` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables, or when a delete would affect a remaining child;
- `apply_policy`, only for reversal or reconciliation. The coordinator rechecks the live row and returns `409` if it cannot reconcile safely.

See [contracts.md, "Resolution and review"](contracts.md#resolution-and-review) for the full rules.

Each repair records a `RETCON` step and closes the row's quarantine interval atomically with the write. The incident reaches `RESOLVED` only after all open reviews are closed.

## 6. Healing replay

For a resolved incident, healing replay selects handoffs **sent from outside the cone and consumed inside it**. It skips the flagged step's own incoming handoff unless the operator sets `include_root: true`, so the original prompt-injected ticket is not reintroduced automatically. Replay does not rerun the poisoned chain or reproduce the model's earlier output.

The coordinator creates new handoffs under a `RETCON` step. Each points to its original through a unique `ReplayOf` reference, so retrying replay does not enqueue the same work twice. Agents process the new handoffs against current data and record fresh lineage.

Retcon recovers tracked agent state in Spanner only. It never sends, suppresses or reverses external requests during replay or undo. If an application triggers payments, emails or webhooks from agent-written rows, the application owns deduplication, idempotency and compensation.

## 7. Clean views and guardrails

**Clean views.** Read-only consumers can query `<Table>_Clean` views, created by `retcon views`, which hide rows with an open quarantine interval. These reads do not record turn inputs.

**Direct writes.** Writes made outside `retcon-mcp` have no tracked step or read dependencies, and Retcon does not monitor them. The resolver still sees changes to affected rows by comparing versions: under `MVCC_RESTORE`, disjoint edits merge and overlapping edits go to review (I7).

**Triggers.** External detectors, such as Model Armor or fraud pipelines, and the scheduled `guard` job call `POST /v1/triggers` (or `/v1/db/{id}/triggers`) in `contain` or `preview` mode. Triggers are deduplicated in `retcon.GuardTriggers` and can alert Slack, PagerDuty or a webhook. See [guardrails.md](guardrails.md).

## 8. Limits

- **Absent rows are not dependencies.** `retcon-mcp` records query scopes in `retcon.StepScopes`, but containment and the commit gate do not use them. A decision based on a row *not* being found is not linked to the step that later inserts it.
- **Untracked channels are invisible.** Direct Spanner writes and messages exchanged outside tracked handoffs carry no lineage and are not monitored.
- **Version history lasts seven days.** The schema sets `version_retention_period = '7d'`. Rows whose base version has expired go to `RETENTION_EXPIRED` review.
- **No forensic replay.** Each step records its snapshot timestamp, but Retcon cannot re-run a past turn against its original inputs.
- **External effects belong to the application.** Retcon repairs Spanner state; it does not undo payments, emails or calls to other systems.

The [invariants](invariants.md) list the guarantees and how each is enforced. The [contracts](contracts.md) specify the schema and APIs.

## 9. See it run

The [support swarm demo](../demo/README.md) runs the VIP incident on real Cloud Spanner with Gemini agents, and the Cloud Support Portal lets you drive it interactively. [docs/demo-details.md](demo-details.md) has the scenario and measured results; [docs/demo-portal.md](demo-portal.md) describes the portal's internals.
