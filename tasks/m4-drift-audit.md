# M4 — Drift Detection and Audit

**Historical only.** [M12](m12-remove-drift-detector.md) removed the M4.1 detector and Change Stream requirement. Direct writes outside Retcon are not monitored. Neither unchecked archive task below is open for implementation.

- [x] **M4.1 Change Stream drift detector**
  - **Needs:** M1.2
  - **Files:** `controlplane/cmd/detector/`, `controlplane/internal/drift/`
  - **Scope:** Consume the Spanner Change Stream, reconcile every business-table mutation against recorded lineage, and flag untracked direct writes.
  - **Done when:** A test shows a rogue direct write is flagged while SDK writes and coordinator recovery writes are not.

## Withdrawn / dropped (D28)

- [ ] ~~**M4.2 BigQuery long-term audit archive**~~ *(withdrawn by D28)*
  - **Needs:** M4.1
  - **Files:** `controlplane/internal/drift/`, `infra/`
  - **Scope:** Stream change-stream records and recovery audit events to BigQuery for retention beyond Spanner's 7-day MVCC window. Withdrawn by D28 (BigQuery audit archive removed from code, tests, infra, and docs).
  - **Done when:** Withdrawn by D28.

- [ ] ~~**M4.3 Post-retention archive recovery**~~ *(dropped by D28)*
  - **Needs:** M3.2, M4.2
  - **Files:** `controlplane/internal/resolve/`
  - **Scope:** Restore pre-images for rows older than Spanner's 7-day version retention period from the BigQuery archive, gated by explicit operator approval. Dropped by D28 because the BigQuery archive was removed.
  - **Done when:** Dropped by D28.
