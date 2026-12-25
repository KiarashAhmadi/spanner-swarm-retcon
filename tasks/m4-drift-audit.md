# M4 — Drift Detection and Audit

- [ ] **M4.1 Change Stream drift detector**
  - **Needs:** M1.2
  - **Files:** `controlplane/cmd/detector/`, `controlplane/internal/drift/`
  - **Scope:** Consume the Spanner Change Stream, reconcile every business-table mutation against recorded lineage, and flag untracked direct writes.
  - **Done when:** A test shows a rogue direct write is flagged while SDK writes and coordinator recovery writes are not.

- [ ] **M4.2 BigQuery long-term audit archive**
  - **Needs:** M4.1
  - **Files:** `controlplane/internal/drift/`, `infra/`
  - **Scope:** Stream change-stream records and recovery audit events to BigQuery for retention beyond Spanner's 7-day MVCC window.
  - **Done when:** Archive pipeline and BigQuery table definitions exist and tests verify change records are formatted and written cleanly.

## Deferred past MVP: don't start

- [ ] **M4.3 Post-retention archive recovery**
  - **Needs:** M3.2, M4.2
  - **Files:** `controlplane/internal/resolve/`
  - **Scope:** Restore pre-images for rows older than Spanner's 7-day version retention period from the BigQuery archive, gated by explicit operator approval.
  - **Done when:** A test verifies pre-images older than the retention window are fetched from the archive and applied only when operator approval is present.
