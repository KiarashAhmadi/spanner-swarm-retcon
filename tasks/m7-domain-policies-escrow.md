# M7 — Domain Recovery Policies, Legacy Coexistence, and Multi-Sink Escrow (Phase 2)

Per-table policies, clean views and [guardrails](../docs/guardrails.md) remain in use. `APPEND_REVERSAL` writes a reversal row only: [M11](m11-remove-external-actions.md) removed action delivery and M7.3 escrow. [M12](m12-remove-drift-detector.md) removed M7.2 drift classification and quarantine notifications.

- [x] **M7.1 Per-table recovery policies (`retcon.TablePolicies`)**
  - **Needs:** M6.4
  - **Files:** `schema/`, `controlplane/internal/store/`, `controlplane/internal/resolve/`, `controlplane/internal/api/`, `controlplane/internal/attach/`, `controlplane/cmd/retcon/`, `sdk/src/retcon/`, `docs/contracts.md`
  - **Scope:** Introduce a `retcon.TablePolicies` metadata table governing dry-run preview and resolve behavior per business table:
    - `MVCC_RESTORE` (default): physical MVCC insert removal and update/delete pre-image restore/merge.
    - `APPEND_REVERSAL`: for immutable ledgers/audit logs—never deletes or mutates poisoned rows; emits a compensating reversal action/entry referencing the poisoned row and `IncidentId`, then closes quarantine.
    - `DELTA_RECONCILE`: for designated additive `INT64`/`NUMERIC` columns (e.g., `AccountBalances.Balance`, `Inventory.AvailableQty`)—computes the poisoned delta (`after - before`) and atomically applies `-delta` onto `current` (subject to `CHECK` constraints) instead of routing every busy row to `OVERLAP` human review.
    - `REVIEW_ALWAYS`: containment fences immediately, but resolution always creates a `ReviewItem` rather than auto-undoing.
    - `READ_ONLY_TRACKED`: included in read lineage and blast radius, while SDK writes to the table are rejected.
  - **Done when:** Unit and real-Spanner integration tests naming I6, I7, and I12 verify every policy mode, including immutable ledger reversal without row deletion and concurrent-deposit balance reconciliation via `DELTA_RECONCILE`.

- [x] **M7.2 Legacy non-agent traffic coexistence and drift classification**
  - **Needs:** M6.1, M4.1
  - **Files:** `schema/`, `controlplane/internal/drift/`, `controlplane/cmd/detector/`, `controlplane/internal/dashboard/`, `controlplane/internal/attach/`, `controlplane/internal/api/`, `docs/contracts.md`
  - **Scope:** Prevent existing non-agent services (checkout APIs, ERP syncs, POS, human back-office apps) from flooding `DriftEvents`:
    - Inspect Spanner Change Stream `transaction_tag` against configurable trusted non-agent tags and per-table drift rules.
    - Treat trusted non-agent writes on healthy rows as expected external traffic (still protected by I7 if poison overlaps), escalate external writes touching a *currently quarantined* row to a high-priority alert (`QUARANTINED_ROW_MUTATED_EXTERNALLY`), and reserve `DriftEvents` for untrusted/rogue bypasses.
    - Optionally generate `<Table>_Clean` views (filtering out active `retcon.QuarantinedRows`) and emit quarantine notifications so critical legacy services can guard reads against quarantined rows.
  - **Done when:** Integration tests confirm trusted legacy writes generate zero false-positive drift events, untagged rogue writes still record `DriftEvents`, and external mutations against a quarantined row trigger the elevated alert.

- [x] **M7.3 Multi-sink escrow routing, dynamic risk holds, and compensation hooks**
  - **Needs:** M6.1, M3.4
  - **Files:** `schema/`, `schema/hold_rule_vectors.json`, `controlplane/internal/escrow/`, `controlplane/cmd/dispatcher/`, `controlplane/internal/api/`, `dashboard/server.go`, `sdk/src/retcon/committer.py`, `docs/contracts.md`
  - **Scope:** Replace the dispatcher's single global sink (`-sink` / `-sink-url`) with per-`ActionType` routing configured in `retcon.EscrowPolicies`:
    - Pluggable sink adapters: Cloud Pub/Sub topics, HTTP/REST webhooks (with OIDC / Secret Manager auth), and Cloud Workflows.
    - Optional compensation sink routing invoked automatically when an already-sent action transitions to `COMPENSATION_REQUIRED`.
    - Payload-aware dynamic hold rules (e.g., longer hold windows or approval gating above configured monetary thresholds) while preserving I9 and `ActionId` idempotency keys.
  - **Done when:** Unit and integration tests naming I9 verify distinct action types routing to separate sinks (including Pub/Sub and HTTP), dynamic hold calculation, and automatic compensation event delivery when quarantine lands after dispatch.

- [x] **M7.4 Pluggable anomaly and guardrail triggers**
  - **Needs:** M6.1, M2.3
  - **Files:** `schema/`, `controlplane/internal/api/`, `controlplane/internal/guard/`, `controlplane/cmd/guard/`, `docs/`
  - **Scope:** Provide a lightweight trigger adapter so external guardrails (Model Armor, fraud/anomaly detectors, or scheduled Spanner SQL invariant rules such as refund-velocity or ledger-balance checks) can automatically trigger `POST /v1/incidents` (auto-contain) or `POST /v1/preview` plus alert webhooks (Slack/PagerDuty).
  - **Done when:** Tests verify that a configured SQL invariant breach or guardrail event triggers preview or live containment idempotently.
