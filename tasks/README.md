# Task Backlog

How to work this backlog:

1. Pick the first unchecked task whose **Needs** are all done and whose referenced open questions (`Q1`–`Q6` in [docs/open-questions.md](../docs/open-questions.md)) are answered and recorded in [docs/decisions.md](../docs/decisions.md). Skip anything marked as deferred to v2.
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
- [m4-drift-audit.md](m4-drift-audit.md) — Change Stream drift detector, BigQuery archive, and archive recovery
- [m5-replay-demo.md](m5-replay-demo.md) — Support swarm demo, five real-Spanner acceptance checks, and healing replay (forensic replay is deferred to v2)

### Pluggable Platform Roadmap (M6–M8 — pending)

- [m6-universal-attach.md](m6-universal-attach.md) — Phase 1: Universal attach foundation (`retcon` namespace, multi-schema catalog, universal PKs, FK/interleave undo ordering, `retcon inspect`/`attach` CLI, optional zero-touch sidecar, core-banking multi-domain proof)
- [m7-domain-policies-escrow.md](m7-domain-policies-escrow.md) — Phase 2: Per-table recovery policies (`APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`), legacy traffic coexistence, multi-sink escrow routing, and anomaly triggers
- [m8-agent-ecosystem-enterprise.md](m8-agent-ecosystem-enterprise.md) — Phase 3: Retcon Spanner MCP server, `retcon.yaml` + Terraform module, multi-DB control plane/dashboard, PII masking & four-eyes approval, and multi-language / PostgreSQL dialect track
