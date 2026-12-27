# Decisions

Recorded project decisions. When an item in [open-questions.md](open-questions.md) is answered by the owner, move it here.

| ID | Decision | Decided by | Date |
| :--- | :--- | :--- | :--- |
| D1 | Go for the control plane (coordinator, dispatcher, detector), Python for the agent SDK. | Owner | 2026-12-25 |
| D2 | Business tables may carry two small tracking columns. | Owner | 2026-12-24 |
| D3 | Real Gemini calls for the poisoned path, simulated agents for background load. | Owner | 2026-12-24 |
| D4 | The Go and Python sides share only the database schema in `schema/`; neither calls the other. | Scaffold default (owner can change) | 2026-12-25 |
| D5 | No Spanner emulator. Tests and verification run on a real Cloud Spanner instance. | Owner | 2026-12-25 |
| D6 | Healing replay is in v1, as the last task. Forensic replay is deferred past the MVP (see D13). From v1 on, each step records the timestamp of the snapshot it read, so forensic replay can find the original inputs later. | Owner | 2026-12-25 |
| D7 | Coordinator recovery writes (undo restores and replay handoffs) are recorded as steps authored by a reserved `retcon` agent (`Kind = 'RETCON'`), so the drift detector distinguishes them from rogue writes (Q2). | Owner | 2026-12-25 |
| D8 | Reading a quarantined row in the SDK fails early with `QuarantinedError`, while keeping the in-transaction commit check as the strict serializable guarantee (Q3). | Owner | 2026-12-25 |
| D9 | When several contaminated steps updated the same row, undo restores from the MVCC pre-image just before the earliest contaminated write, treating any interleaved or subsequent healthy writes as overlapping edits subject to I7 (Q4). | Owner | 2026-12-25 |
| D10 | Before calling an external API, the escrow dispatcher checks quarantine, marks the action `SENDING`, and acks the queue message in one transaction; anything quarantined after that goes to `COMPENSATION_REQUIRED`, and retries use the action ID as the idempotency key (Q5). | Owner | 2026-12-25 |
| D11 | Tests and demo run on a regional Cloud Spanner Enterprise edition instance at 200 processing units in `europe-west1`; project and instance names live only in local git-ignored `.env` (Q6). | Owner | 2026-12-25 |
| D12 | Deploy a BigQuery audit dataset plus the three Go control-plane binaries on Cloud Run (coordinator as a Cloud Run service; dispatcher and detector as Cloud Run worker pools). *(BigQuery part superseded by D28.)* | Owner | 2026-12-25 |
| D13 | MVP scope covers M0–M5 including the five PoC demo checks and healing replay; M0.3 (CI), M2.4 (missing-row scope readers), M4.3 (post-retention archive recovery), and M5.3 (forensic replay) are deferred past the MVP. | Owner | 2026-12-25 |
| D14 | Deploy the operator dashboard as a standalone Cloud Run service (`retcon-dashboard`, React + Vite + TypeScript SPA served behind a Go reverse proxy in `dashboard/`) protected by native Cloud Run IAP; the proxy verifies `X-Goog-IAP-JWT-Assertion` in-process and calls `retcon-coordinator` via OIDC with zero Spanner or BigQuery IAM. | Owner | 2026-12-26 |
| D15 | Expose read-only dashboard inspection endpoints under `/v1/*` on the coordinator, backed exclusively by lock-free strong read-only Spanner transactions (`schema/` untouched, no BigQuery queries, and zero new mutation endpoints). | Owner | 2026-12-26 |
| D16 | Scope the dashboard to five operator views (Overview, Incidents & recovery, Lineage graph, Steps & runs, Dynamic table browser) reusing existing coordinator mutation endpoints, with the dashboard proxy stamping `flagged_by` and `resolved_by` server-side from the verified operator email. | Owner | 2026-12-26 |
| D17 | Style the dashboard UI with Google Liquid Glass over a tonal Material 3 Expressive hierarchy (dark mode default, light toggle), targeting live SVG optical refraction on Chromium with an honest solid tonal fallback (never blur-only) for unsupported browsers and `prefers-reduced-transparency: reduce`. | Owner | 2026-12-26 |
| D18 | Perform a clean cutover of core Retcon tables, indexes, and the property graph into the `retcon` Cloud Spanner named schema, keeping queues (`retcon_HandoffQueue`, `retcon_ActionQueue`, non-interleaved) and the change stream (`RetconChanges`) at top level because Cloud Spanner does not currently support queues or change streams in named schemas (nor cross-schema interleaving; see `docs/spanner-notes.md`). Strictly separate the demo schema and workload inside `demo/` (`demo/schema/support_swarm.sql`) outside core `schema/` and non-demo tests. | Owner | 2026-12-26 |
| D19 | Guard surgical-undo deletes with a `REFERENTIAL_CONFLICT` human review item (reusing `retcon.ReviewItems.Reason STRING(24)`) whenever deleting a poisoned parent row would violate an FK/interleave constraint or trigger `ON DELETE CASCADE` on live or protected child rows (including untracked referencing tables), preserving I6 and I7. | Owner | 2026-12-26 |
| D20 | Keep `0001_retcon_core.sql` as the single declarative schema and add `retcon upgrade`, which diffs it against `INFORMATION_SCHEMA` and emits additive DDL only. | Owner | 2026-12-27 |
| D21 | `DELTA_RECONCILE` subtracts the poisoned delta from the live value even when healthy writes touched the same column. I7 gains one clause for columns explicitly designated additive. | Owner | 2026-12-27 |
| D22 | `APPEND_REVERSAL` never changes business columns of a poisoned row, but re-stamps its tracking metadata to a clean `RETCON` step. For `SIDECAR` tables that touches only `retcon.RowHeads`. | Owner | 2026-12-27 |
| D23 | Compensation events are sent by a dispatcher sweeper, only for actions with `SentAt` set. Approval-gated actions are not queued until approved. | Owner | 2026-12-27 |
| D24 | Multi-database routes are `/v1/db/{id}/...`; unprefixed `/v1/...` means the default database. The registry comes from configuration. Dispatcher, detector, and guard stay one deployment per database. | Owner | 2026-12-27 |
| D25 | The MCP server is Python on top of the SDK, with explicit `begin_turn` / `commit_turn` tools and turn state held in process. | Owner | 2026-12-27 |
| D26 | `make check-integration` tests the Pub/Sub sink against the in-memory `pstest` fake with real Spanner. Real Pub/Sub, Secret Manager, and Workflows are exercised in the deployed smoke test. | Owner | 2026-12-27 |
| D27 | The Terraform module is the deployment path. The script-created stack is torn down and recreated from it; `infra/deploy.sh` becomes a wrapper around Terraform. | Owner | 2026-12-27 |
| D28 | Remove the BigQuery audit archive entirely: code, tests, infra, docs, and the deployed dataset. This supersedes the BigQuery part of D12, withdraws M4.2, and drops M4.3, which depended on the archive. | Owner | 2026-12-27 |
