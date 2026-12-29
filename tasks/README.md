# Task Backlog

How to work this backlog:

1. Pick the first unchecked task whose **Needs** are all done and whose referenced open questions (in [docs/open-questions.md](../docs/open-questions.md)) are answered and recorded in [docs/decisions.md](../docs/decisions.md). Skip anything marked as deferred.
2. Stay inside the task's **Files** scope (unless a shared schema change requires updating both sides per `AGENTS.md`).
3. Tasks with no shared **Files** and no dependency between them may run in parallel.
4. Tick the task's checkbox (`- [x]`) in the same commit as the implementation and tests.
5. If a task turns out wrong, blocked, or too big, edit the backlog in its own commit before writing code.

## Milestones

### MVP (M0–M5 — complete; see individual files for deferred post-MVP tasks)

- [m0-foundations.md](m0-foundations.md) — Cloud Spanner test instance, schema, integration test setup, and CI (added by scaffold; both Go and Python depend on it)
- [m1-sdk-lineage.md](m1-sdk-lineage.md) — Python SDK read/commit/turn-linking and Go blast-radius graph query
- [m2-containment.md](m2-containment.md) — Live quarantine sweep, commit-gate race test, and crash-safe coordinator
- [m3-resolution-escrow.md](m3-resolution-escrow.md) — Dry-run preview, MVCC undo, 3-way merge/review, and escrow dispatcher
- [m4-drift-audit.md](m4-drift-audit.md) — Change Stream drift detector (M4.2 BigQuery archive withdrawn and M4.3 archive recovery dropped by D28)
- [m5-replay-demo.md](m5-replay-demo.md) — Support swarm demo, five real-Spanner acceptance checks, and healing replay (forensic replay is deferred past MVP)

### Pluggable Platform Roadmap (M6–M10 complete)

- [m6-universal-attach.md](m6-universal-attach.md) — Phase 1: Universal attach foundation (`retcon` namespace, multi-schema catalog, universal PKs, FK/interleave undo ordering, `retcon inspect`/`attach` CLI, optional zero-touch sidecar, core-banking multi-domain proof)
- [m7-domain-policies-escrow.md](m7-domain-policies-escrow.md) — Phase 2: Per-table recovery policies (`APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`), legacy traffic coexistence, multi-sink escrow routing, and anomaly triggers
- [m8-agent-ecosystem-enterprise.md](m8-agent-ecosystem-enterprise.md) — Phase 3: Retcon Spanner MCP server, `retcon.yaml` + Terraform module, and multi-DB control plane/dashboard
- [m9-mcp-enforced-path.md](m9-mcp-enforced-path.md) — Phase 4: MCP as the enforced agent path (Spanner-backed durable turns, caller identity binding, named queries, IAM rollout)
- [m10-cloud-support-portal.md](m10-cloud-support-portal.md) — Phase 5: Cloud Support Portal (isolated database and Terraform root, all-Gemini MCP workers, Go IAP proxy, Google Liquid Glass UI)

### Completed scope changes

- [m11-remove-external-actions.md](m11-remove-external-actions.md) (complete — D34/D35) — Remove external actions, escrow, and the Dispatcher while preserving database recovery, internal handoffs, and healing replay.
- [m12-remove-drift-detector.md](m12-remove-drift-detector.md) (complete — D36/D37) — Remove the drift detector and its Change Stream dependency; verify graph-based containment, MVCC repair, and healing replay without them.

### Maintenance

- [maintenance-iteration.md](maintenance-iteration.md) — Cleanup and faster iteration: reconcile active docs with D29–D37, remove proven unused symbols, add focused test targets, deterministic incremental image builds, and separate preview/incremental/full deployment flows (separate from M13).

### Active scope changes

- [m13-fold-sdk-into-mcp.md](m13-fold-sdk-into-mcp.md) (approved — D38, in progress) — Fold `sdk/` into `mcp/` as private internals, migrate all remaining tracked callers onto `retcon-mcp`, and make `mcp/` a self-contained Cloud Build container build.
