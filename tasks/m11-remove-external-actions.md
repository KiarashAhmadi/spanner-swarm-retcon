# M11 — Remove external actions and the Dispatcher

Retcon recovers **agent state in Spanner**. Applications own external business effects, including delivery, deduplication, and compensation. Repairing a refund row does not reverse a payment.

For existing installations, follow the [action cutover runbook](../infra/README.md#removing-external-actions-m11-cutover-runbook). The drift notifications kept during this cutover were retired separately in [M12](m12-remove-drift-detector.md).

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

- [x] **M11.4 Remove dispatch, escrow, and action recovery**
  - **Needs:** M11.3; approved I9 retirement from M11.1
  - **Files:** `controlplane/`, `dashboard/`, `e2e/`, `infra/`, `docs/`, `AGENTS.md`, `Makefile`
  - **Scope:** Remove the Dispatcher binary, escrow package, sink adapters, build targets, dependencies, action APIs and approvals, and action reads/writes in lineage, preview, containment, resolution, resume, and dashboard queries. Remove escrow configuration and reject obsolete manifests and `APPEND_REVERSAL` mode `ACTION` with migration guidance. Keep `ROW` reversals atomic and idempotent. Retire I9 explicitly without renumbering other invariants; narrow I4 to pending handoffs. Remove dispatcher and portal sink resources, dedicated IAM, config, and smoke fixtures from modules, live roots, examples, and scripts. Preserve shared infrastructure and non-action notification paths.
  - **Done when:** No runtime component needs a Dispatcher or action sink. Removed routes are unavailable. Tests prove handoff cancellation, sweep convergence, read-only preview, safe repair, and restart without duplicate reversal rows (I4–I8, I12). Terraform validation passes; review planned removals separately from any live apply.

- [x] **M11.5 Remove action storage and verify upgrades**
  - **Needs:** M11.4; approved migration and retention plan from M11.1
  - **Files:** `schema/`, `controlplane/internal/`, `controlplane/cmd/retcon/`, `sdk/`, `mcp/`, `demo/schema/`, `e2e/`, `docs/contracts.md`, `docs/spanner-notes.md`
  - **Scope:** Remove `retcon.Actions`, its indexes, `retcon.EscrowPolicies`, `retcon_ActionQueue`, the `Action` node and `QueuedAction` edge, action change-stream references, and hold-rule vectors from fresh installs. Synchronize embedded DDL, attach/inspect, schema checks, layered DDL, fixtures, documentation, and Go/Python contract tests in one commit (D4). Provide an explicit legacy transition; do not turn the additive `retcon upgrade` into a destructive operation. Preserve `retcon.Handoffs`, `retcon_HandoffQueue`, and all non-action graph and stream coverage.
  - **Done when:** On temporary real Spanner databases, test fresh installation, blocked cutover with unresolved work, and the approved transition from a populated legacy fixture. Verify business rows, historical lineage, handoffs, and incident recovery survive. No normal startup or upgrade drops audit data or requires action objects.

- [x] **M11.6 Verify end-to-end recovery and update guidance**
  - **Needs:** M11.5
  - **Files:** `e2e/`, `README.md`, `AGENTS.md`, component READMEs, `docs/`, `tasks/`
  - **Scope:** Exercise a bad step → dependent handoff → tracked refund write → preview → containment → repair/review → replay, alongside healthy traffic. Verify replay requeues only eligible internal work and never sends a business request. Document application responsibility for external effects during replay. Refresh architecture diagrams, getting-started instructions, deployment inventory, and invariant-to-test links. Preserve prior milestones as history.
  - **Done when:** `make check`, `make check-integration`, and `make check-terraform` pass. Updated demo and deployed smoke checks pass in approved environments before release. No active guide, manifest, API, or deployment requires escrow or a Dispatcher. Mark M11 complete only after the recovery and upgrade evidence is recorded.

## Verification evidence (2026-12-29)

Completed on `main` per [D34 and D35](../docs/decisions.md):

| Step | Commit | Key verification |
| :--- | :--- | :--- |
| Backlog scope correction | `c0f6c81` | `e2e/tests/test_docs.py` passed |
| M11.1 (decisions & cutover runbook) | `9243d96` | `make check` passed (1m05s); recorded D34/D35 and cutover SQL checks |
| M11.2 (demos, portal, dashboards) | `45b0dfc` | `make check` (54s), `make check-integration` + `make check-demo` (14m30s; 578.7 ms containment, 108.7% healthy rate, Check 3: 2 deleted / 1 merged with `ReviewNote` preserved) |
| M11.3 (SDK & MCP removal) | `b1f3301` | `make check` passed; real-Spanner integration passed (`sdk` 14/14, `mcp` 10/10 incl. `test_m11_3_i1_legacy_action_turn_rejected_without_partial_writes`, `e2e` 4/4, `demo` 1+1+3, `controlplane/internal/attach` re-run after transient `auth: internal_failure`) |
| M11.4 (control plane, infra, retire I9) | `f911878` | `make check`, `make check-terraform` (7/7 roots), and `make check-integration` passed (14m42s); `go mod tidy` removed `cloud.google.com/go/pubsub/v2` and `github.com/google/go-cmp` |
| M11.5 (schema removal & `retire-actions`) | `1774009` | Single-batch retirement DDL verified on real Spanner Enterprise (`docs/spanner-notes.md`); `make check` and `make check-integration` passed (16m55s), incl. `TestM11_5_I1_I4_I6_I8_I12_RetireActionsLifecycleAndRecovery` (79.98s), `TestM7_I6_I8_UpgradeFromM6Schema_MatchesFreshDatabase` (142.41s), and `TestM6_4_AttachInspectDetachLifecycle` (187.19s) |
| Live-deploy infra fixes | `73a7a2d` | Fixed heredoc stdin shadowing in `--allow-deletions` plan gate and added optional `work_queue_name` override for Cloud Tasks' 7-day queue-name tombstone window; `bash -n infra/*.sh` and `make check-terraform` passed |
| M11.6 (E2E test, docs, diagrams) | `37755ca` | `make check && make check-terraform && make check-integration && make check-demo` passed (16m46s; `e2e` integration 5/5 incl. `test_m11_6_recovery_without_actions.py`; `make check-demo`: 662.0 ms containment, 100.0% healthy rate, 0/2962 errors, 2 deleted / 1 merged `Refunds` rows, 62 restored / 1 review, 1 drift / 0 false positives); 202/202 `docs/invariants.md` test references verified; 3× PNGs and `dashboard-lineage.png` regenerated |

### Fresh cloud installation & deployed smoke evidence (2026-12-29)

- **Pre-M11 teardown:** destroyed `live/support-portal` (65 resources), `live/runtime` (0), and `live/build` (8), and dropped the prior `support-portal` database; verified all three Terraform states at `0` while keeping the Spanner instance, Terraform state bucket, and non-Retcon service accounts.
- **Fresh `live/build` + `live/support-portal` install:** rebuilt all 5 container images from M11 code, bootstrapped a fresh `support-portal` database (`retcon inspect`: `tables=19 indexes=10 queues=1 graph=true stream=RetconChanges(true) watched=13`, zero legacy action objects, no `portal.SandboxReceipts`), deployed 56 managed resources (6 Cloud Run services, 1 detector pool, 1 quarantine topic, no `portal-sink`, no dispatcher, no `actions`/`compensations` topics; used `work_queue_name=portal-work-2` for the Cloud Tasks tombstone). `make smoke-support-portal` passed (`test_m10_deployed_health_and_unauthenticated_rejection` PASSED; paid Gemini vertical slice `test_m10_deployed_i1_i2_i3_i13_vertical_slice_real_gemini` skipped because the operator account lacks `roles/iam.serviceAccountTokenCreator` on `portal-web`). Live API checks confirmed `GET /v1/actions` → `404`, `POST /v1/actions/x/approval` → `404`, `GET /api/desk/receipts` → `404`, and `/v1/overview` exposes no action or compensation fields.
- **Temporary `live/runtime` (`--smoke-fixtures`) install & `make smoke-deployed`:** created fresh `support-swarm` and `banking-ledger` databases, ran `retcon apply`, deployed `live/runtime --skip-build --smoke-fixtures` (49 resources; confirmed no dispatcher, smoke-sink, secret, workflow, or action/compensation topics/subscriptions; confirmed `/v1/actions` and `/v1/db/banking-ledger/actions*` → `404`). `make smoke-deployed` passed **7/7** in 156.85s (`test_deployed_cloud_run_spanner_smoke`: 264.5 ms containment, 1255 healthy commits / 0 errors, `ref-c42-1` merged with `ReviewNote` preserved, `ref-c42-2`/`ref-c42-3` deleted, 62 rows restored / 1 review, 1 rogue write / 0 false positives; plus all 6 tests in `test_deployed_m7_m8.py`).
- **Post-smoke cleanup:** destroyed `live/runtime` (49 destroyed, state `0`) and dropped `support-swarm` and `banking-ledger`, leaving `live/build` (8) and `live/support-portal` (56 managed / 58 state entries) plus `support-portal` cleanly deployed.
