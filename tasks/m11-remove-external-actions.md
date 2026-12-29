# M11 — Remove external actions and the Dispatcher

Retcon recovers **agent state in Spanner**. Applications own external business effects, including delivery, deduplication, and compensation. Retcon will neither send a refund nor guarantee that repairing a refund row reverses a payment. Do not move dispatch into the Coordinator, SDK, MCP server, or demo agents.

**Keep:** tracked business rows (including `Refunds`), internal handoffs and their queue, causal lineage, quarantine and commit checks, preview, policy-driven repair, human review, crash recovery, and healing replay. Keep inbound guard triggers, operational alerts, drift notifications, and portal worker scheduling. These are not agent-requested business actions.

**Rollout rule:** Ship the removal as a coordinated breaking change. The task order below is for development, not a rolling deployment recipe. Keep each change testable; update affected tests and fixtures with their callers. Do not deploy an intermediate version against a database still processing actions.

- [x] **M11.1 Define the compatibility and cutover plan**
  - **Needs:** M10.7; owner approval for retiring I9 and for the disposition of existing action data before cutover.
  - **Files:** `docs/decisions.md`, `docs/design.md`, `docs/contracts.md`, `docs/invariants.md`, `schema/README.md`, `infra/README.md`
  - **Scope:** Record the new boundary and identify superseded escrow decisions. Specify how to stop producers, inventory outstanding approvals, `PENDING`, `SENDING`, and uncompensated actions, reconcile uncertain deliveries with the application owner, and stop dispatchers before switching versions. Cover durable turns containing actions, active incidents, `ACTION` reversal policies, audit retention, rollback, and incompatible clients. Keep I9 in force until its feature is removed.
  - **Done when:** The runbook distinguishes fresh installs from upgrades, lists verifiable stop/go checks and a rollback point, and blocks cutover on unresolved work. No implicit send, retry, cancellation, or destruction of historical records is authorized.

- [x] **M11.2 Move demos and operator views to database state**
  - **Needs:** M11.1
  - **Files:** `demo/`, `dashboard/`, `e2e/`, `docs/invariants.md`, `infra/support-portal.example.yaml`, `Makefile`
  - **Scope:** Model refund decisions as tracked rows only. Remove action requests, payment mocks, portal sink and delivery receipts, approval controls, action lists, and compensation metrics from both apps and their tests. Preserve portal `WorkReceipts`, worker deduplication, handoffs, incident links, and conflict review. Replace delivery-based acceptance checks with assertions about the affected rows and independent edits.
  - **Done when:** Both frontends build without action fields. The support swarm and portal demonstrate a contaminated refund record being repaired while a healthy edit survives, without a payment endpoint or Dispatcher. No UI claims a payment was sent or reversed.

- [x] **M11.3 Remove action producers from the SDK and MCP**
  - **Needs:** M11.2
  - **Files:** `sdk/`, `mcp/`, `e2e/`, `docs/contracts.md`, `docs/invariants.md`
  - **Scope:** Remove action APIs, `request_action`, policy discovery, hold evaluation, staged action state, action IDs in results, and action writes and queue sends. Reject legacy turns containing staged actions explicitly rather than silently committing only the remaining writes. Keep handoff send, receive, and acknowledgement in the same commit protocol as business data and lineage.
  - **Done when:** Tool discovery and SDK exports expose no external action capability. Tests cover legacy-turn rejection without partial writes, cross-instance turn resumption, atomic handoffs, quarantine races, and caller isolation (I1–I3, I10, I13).

- [ ] **M11.4 Remove dispatch, escrow, and action recovery**
  - **Needs:** M11.3; approved I9 retirement from M11.1
  - **Files:** `controlplane/`, `dashboard/`, `e2e/`, `infra/`, `docs/`, `AGENTS.md`, `Makefile`
  - **Scope:** Remove the Dispatcher binary, escrow package, sink adapters, build targets, dependencies, action APIs and approvals, and action reads/writes in lineage, preview, containment, resolution, resume, and dashboard queries. Remove escrow configuration and reject obsolete manifests and `APPEND_REVERSAL` mode `ACTION` with migration guidance. Keep `ROW` reversals atomic and idempotent. Retire I9 explicitly without renumbering other invariants; narrow I4 to pending handoffs. Remove dispatcher and portal sink resources, dedicated IAM, config, and smoke fixtures from modules, live roots, examples, and scripts. Preserve shared infrastructure and non-action notification paths.
  - **Done when:** No runtime component needs a Dispatcher or action sink. Removed routes are unavailable. Tests prove handoff cancellation, sweep convergence, read-only preview, safe repair, and restart without duplicate reversal rows (I4–I8, I12). Terraform validation passes; review planned removals separately from any live apply.

- [ ] **M11.5 Remove action storage and verify upgrades**
  - **Needs:** M11.4; approved migration and retention plan from M11.1
  - **Files:** `schema/`, `controlplane/internal/`, `controlplane/cmd/retcon/`, `sdk/`, `mcp/`, `demo/schema/`, `e2e/`, `docs/contracts.md`, `docs/spanner-notes.md`
  - **Scope:** Remove `retcon.Actions`, its indexes, `retcon.EscrowPolicies`, `retcon_ActionQueue`, the `Action` node and `QueuedAction` edge, action change-stream references, and hold-rule vectors from fresh installs. Synchronize embedded DDL, attach/inspect, schema checks, layered DDL, fixtures, documentation, and Go/Python contract tests in one commit (D4). Provide an explicit legacy transition; do not turn the additive `retcon upgrade` into a destructive operation. Preserve `retcon.Handoffs`, `retcon_HandoffQueue`, and all non-action graph and stream coverage.
  - **Done when:** On temporary real Spanner databases, test fresh installation, blocked cutover with unresolved work, and the approved transition from a populated legacy fixture. Verify business rows, historical lineage, handoffs, and incident recovery survive. No normal startup or upgrade drops audit data or requires action objects.

- [ ] **M11.6 Verify end-to-end recovery and update guidance**
  - **Needs:** M11.5
  - **Files:** `e2e/`, `README.md`, `AGENTS.md`, component READMEs, `docs/`, `tasks/`
  - **Scope:** Exercise a bad step → dependent handoff → tracked refund write → preview → containment → repair/review → replay, alongside healthy traffic. Verify replay requeues only eligible internal work and never sends a business request. Document application responsibility for external effects during replay. Refresh architecture diagrams, getting-started instructions, deployment inventory, and invariant-to-test links. Preserve prior milestones as history.
  - **Done when:** `make check`, `make check-integration`, and `make check-terraform` pass. Updated demo and deployed smoke checks pass in approved environments before release. No active guide, manifest, API, or deployment requires escrow or a Dispatcher. Mark M11 complete only after the recovery and upgrade evidence is recorded.
