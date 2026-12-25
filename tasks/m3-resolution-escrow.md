# M3 — Resolution and Escrow

- [ ] **M3.1 Dry-run blast-radius preview**
  - **Needs:** M2.1
  - **Files:** `controlplane/internal/resolve/`, `controlplane/internal/api/resolve.go`
  - **Scope:** Compute and display the full planned undo (inserts to remove, updates/deletes to restore, overlapping edits, actions to cancel or compensate) without mutating any business rows.
  - **Done when:** Tests naming I12 pass and verify the preview matches the blast radius while leaving database state unchanged.

- [ ] **M3.2 Surgical undo and MVCC pre-image restore**
  - **Needs:** M3.1, Q4 ([open-questions.md](../docs/open-questions.md))
  - **Files:** `controlplane/internal/resolve/`, `controlplane/internal/api/resolve.go`
  - **Scope:** Remove poisoned inserts and restore poisoned updates and deletes to their exact MVCC pre-images read from Spanner version history.
  - **Done when:** Tests naming I6 pass and verify exact restoration of poisoned rows with zero changes outside the contaminated set.

- [ ] **M3.3 Overlapping healthy edits: merge or human review**
  - **Needs:** M3.2
  - **Files:** `controlplane/internal/resolve/`, `controlplane/internal/api/resolve.go`
  - **Scope:** Detect healthy edits committed on top of poisoned rows; merge automatically when modified columns do not overlap, otherwise route to human review with a 3-way diff.
  - **Done when:** Tests naming I7 pass for both non-overlapping merges and overlapping 3-way review routing.

- [x] **M3.4 Escrow dispatcher and compensation**
  - **Needs:** M2.1, Q5 ([open-questions.md](../docs/open-questions.md))
  - **Files:** `controlplane/cmd/dispatcher/`, `controlplane/internal/escrow/`
  - **Scope:** Hold external actions for a risk-based window, re-check source-step cleanliness before dispatch, cancel actions quarantined inside the window, and flag already-sent actions for compensation.
  - **Done when:** Tests naming I9 pass and cover hold-window cancellation, clean-source dispatch gating, and compensation flagging.
