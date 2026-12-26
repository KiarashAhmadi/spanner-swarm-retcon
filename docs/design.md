# Retcon: live recovery for AI agents on Cloud Spanner

A support agent mistakes a customer's claim of VIP status for a verified fact. Other agents read the new tier, store it in memory, and request refunds. Meanwhile, a support representative corrects the customer's email address.

Restoring the database to a point before the mistake would also discard the email correction. Restoring just the customer row would still leave the derived memories and refund requests in place. **Retcon follows the dependencies of a bad decision rather than rolling back a time range.** It stops affected work, repairs what it can, and leaves unrelated traffic running.

## 1. What Retcon recovers

The unit of recovery is a **step**: one committed agent turn. An operator or guardrail identifies the bad step. Retcon does not decide whether a model's answer was wrong.

The flagged step and its direct and indirect dependents form the **causal cone**. Its **blast radius** includes the rows those steps wrote, the handoffs they sent, and the external actions they requested. Retcon is conservative: a read means the model *could* have used a value, not that it did.

Recovery proceeds in three stages:

- **Containment** blocks new commits that depend on quarantined inputs and cancels pending work. The bad values may still be in the database.
- **Resolution** repairs affected rows and sends ambiguous edits to a person. It does not reverse an external payment.
- **Healing replay** optionally returns legitimate incoming work to the queue so agents can process it against current data.

## 2. Architecture

The [Python SDK](../sdk/README.md) and [Go control plane](../controlplane/README.md) communicate through a shared [Spanner schema](../schema/README.md). Agents commit without calling the coordinator. Recovery can follow those commits immediately, without waiting for a separate tracing system.

![The SDK commits data, lineage, and queued work to Spanner. The coordinator manages recovery, the dispatcher calls external services, and the detector archives changes to BigQuery.](images/architecture.png)

The **coordinator** serves the recovery API and stores progress in Spanner so it can resume after a crash. Two independent workers handle external actions (the **dispatcher**) and untracked writes (the **drift detector**).

Operators use the [dashboard](../dashboard/README.md) to inspect lineage, compare row versions, and run recovery. In the [Cloud Run deployment](../infra/README.md), its proxy verifies the operator's Identity-Aware Proxy (IAP) identity and records it on flags and review decisions. The dashboard calls the coordinator and has no direct Spanner or BigQuery access.

## 3. How a turn records its dependencies

Business tables carry two tracking columns: `RetconStepId` identifies the last writer and `RetconCommitTs` records when it committed. Both the SDK and the control plane discover these tables and their keys from Spanner's catalog. The current schema supports `STRING` and `INT64` key parts.

1. **Read.** The first strong read establishes a snapshot timestamp. Subsequent reads use that timestamp, including SQL, graph queries, and vector searches. The SDK records row identities and query scopes, and checks for quarantine so it can fail early. Custom SQL and graph queries must identify their source rows. Aggregates require a filter and run locally over a bounded set of rows.
2. **Think.** The model runs with no Spanner transaction open. Other agents can commit, and an operator can start recovery, while the model is working.
3. **Commit.** A short serializable transaction checks the inputs again. If they pass, it writes the business changes, lineage, outgoing handoffs, and queued actions together. It also acknowledges any handoff the turn consumed. A transaction retry repeats the checks, not the model call.

`AgentSteps` records the turn. `StepInputs` links it to the writers of rows it read, its previous turn in the conversation, and the sender of any handoff it consumed. `RowWrites` records its inserts, updates, and deletes. The lineage records hold identifiers, scopes, and timestamps rather than copies of business payloads. Spanner exposes these same tables as `RetconGraph`.

## 4. How containment catches work in flight

An optional read-only **preview** shows the blast radius and proposed repairs. The results can change as agents commit new work.

Flagging opens an incident and quarantines the root step in one transaction. The coordinator then searches forward, one hop at a time, using two rules:

- **Follow step dependencies.** Include readers, subsequent conversation turns, and handoff consumers of every affected step.
- **Follow the row across writers.** Include readers of an affected row from the contaminated write until restoration, even if a later writer replaced its `RetconStepId`.

The second rule matters for the VIP example. Suppose the representative updates only `Email` without reading the bad tier. That edit is independent. A refund agent reading the row afterward still sees `Tier = VIP`, even though the representative is now the last writer. Retcon includes the refund agent, not the representative, in the cone.

The coordinator quarantines newly discovered steps in small batches. Each batch records the affected rows' earliest contaminated timestamps and cancels queued handoffs and pending actions **in the same transaction** that quarantines their source steps. The coordinator repeats the search on fresh, strongly consistent snapshots until a sweep finds nothing new. Only then is the incident `CONTAINED`.

### What if the refund agent is still thinking?

The SDK's commit check and quarantine are serializable. For a recorded dependency, there are two possible orders:

| Which commits first? | What happens next? |
| --- | --- |
| The agent | Its lineage is already visible with its writes. The next sweep can find and quarantine the new step. |
| Quarantine | The SDK rejects the dependent commit with `QuarantinedError`, even if the initial read succeeded. |

The check covers quarantined source steps, the previous turn, the handoff sender, and cancelled handoffs. It also compares each row's **read timestamp** with its quarantine interval, `[PoisonTs, RestoredTs)`. Before restoration the interval has no upper bound. Closing it lets new readers use the repaired row without letting a slow agent commit a decision based on the old VIP value.

## 5. How resolution preserves independent edits

After containment, the operator can request resolution. Preview and resolution use the same planner. For each affected row, the planner uses Spanner's version history (MVCC) to find the **base**: the row as it was one microsecond before the earliest contaminated write.

The planner compares versions immediately before and after each contaminated write to identify the columns it changed. To find independent edits, it compares the result of each bad write with the version just before the next one. For the last bad write, it compares the result with the live row. The coordinator reads the live row inside the transaction that applies the repair.

| Row history | Decision |
| --- | --- |
| A contaminated step inserted a row and nobody else edited it. | Delete the row. |
| A contaminated step deleted a row with no conflicting edits. | Reinsert the base. Leave a later independent deletion intact. |
| The agent changed `Tier` and the representative changed only `Email`. | Restore the original tier and keep the corrected email. |
| Both changed `Tier`, or someone edited a row created by the bad step. | Leave the row quarantined for review. |
| The required version has expired. | Open a `RETENTION_EXPIRED` review. Do not guess the old value. |

Even an unchanged value can matter. Suppose the representative independently verified the customer's eligibility and wrote `VIP` again. `RowWrites` shows a later clean write, but no column difference explains it. The planner requests review rather than silently restoring the old tier.

A reviewer can keep the current row or restore the base if it is still available. Each repair records a `RETCON` step and closes the row's quarantine interval atomically with the write. The incident reaches `RESOLVED` only after all open reviews are closed.

## 6. External actions and healing replay

### When can a refund still be cancelled?

The SDK holds each action in escrow for a configurable period. After the hold expires, the dispatcher checks that the action is `PENDING` and its source step is clean. It marks the action `SENDING` and removes the queue message in one transaction, then calls the external service **outside** that transaction.

- **Before the claim**, containment cancels the pending action and removes its message.
- **After the claim**, the request may already have reached the service. Containment marks both `SENDING` and `SENT` actions `COMPENSATION_REQUIRED`. Retcon does not issue a reversal automatically.

If the dispatcher crashes mid-send, it retries stuck sends with the same `ActionId` as the HTTP idempotency key. The receiving service must honor that key to prevent duplicate effects.

### Which work is replayed?

For a resolved incident, healing replay selects handoffs **sent from outside the cone and consumed inside it**. It skips the flagged step's own incoming handoff by default, so the original prompt-injected ticket is not automatically reintroduced. It does not resend refunds or reproduce the model's previous output.

The coordinator creates new handoffs under a `RETCON` step. Each points to its original through a unique `ReplayOf` reference, so retrying replay does not enqueue the same work twice. Agents process the new handoffs against current data and record fresh lineage.

## 7. Coverage and limits

- **Untracked writes.** The drift detector compares business changes in the Spanner change stream with `RowWrites` by table, key, and commit timestamp. A missing match produces a drift event. Detection is asynchronous: it cannot block a direct write or reconstruct what its author read.
- **Missing rows.** The SDK records query scopes, but containment and the commit check do not yet use them to infer dependencies on absent results. For example, a bad deletion can change a count without leaving a returned row to trace. Messages exchanged outside tracked channels are also invisible.
- **History and audit.** The schema configures seven days of row versions. The detector archives change records and recovery events in BigQuery for audit. Archive recovery and forensic replay (rerunning a model against a corrected historical snapshot) are both deferred.

The MVP (M0–M5) is complete. The [roadmap](../tasks/README.md) separates deferred work from planned platform extensions (M6–M8). See the [decisions](decisions.md) for rationale, [invariants](invariants.md) for safety guarantees and tests, and [contracts](contracts.md) for exact schema and API rules.

## 8. Support swarm acceptance checks

The [support swarm demo](../demo/README.md) exercises the VIP incident on real Cloud Spanner with Gemini on the affected path. Fourteen downstream agents produce 60 derived rows and request three refunds through a workflow that uses SQL, vector memory, graph queries, and handoffs. Twenty simulated agents generate unrelated traffic.

`make check-demo` runs the [five end-to-end checks](../e2e/tests/test_m5_2_demo_acceptance.py):

1. Containment finishes in under one second, healthy throughput stays at or above 80% of baseline, and no healthy step is quarantined.
2. An agent paused after reading the bad data cannot commit once quarantine takes effect.
3. Two pending refunds are cancelled and one dispatched refund is marked for compensation.
4. Recovery restores uncontested data and sends an overlapping human edit to review.
5. The drift detector flags a direct write that bypassed the SDK.

The performance thresholds apply to this workload, not to every deployment. The [demo results](../demo/README.md) report measured latency and throughput; the [commit race tests](../e2e/tests/test_m2_2_commit_gate_race.py) exercise both transaction orders from §4.
