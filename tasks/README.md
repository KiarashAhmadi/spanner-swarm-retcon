# Task Backlog

**Next: [M15.2 · Establish the persistent dev stack and fast update path](m15-faster-verification.md#delivery).**

M0–M14 are complete through [M14.6](m14-decouple-demo.md#verification-evidence). The [maintenance track](maintenance-iteration.md) is also complete.

Milestone files preserve the original acceptance criteria, paths and verification results. A checked box means the task was delivered at that point, not that every feature still ships. For current behavior, start with the [design](../docs/design.md), [contracts](../docs/contracts.md) and [invariants](../docs/invariants.md).

## Current scope

| Milestone | What changed | Runbooks & guides |
| :--- | :--- | :--- |
| [M14 · One-way demo dependency](m14-decouple-demo.md) | Retcon builds, tests and deploys without the demo. The demo owns its portal, rollout rules and swarm smoke identity (D42). | [Verification commands](../e2e/README.md#running) · [Isolated stack ownership](../infra/README.md#private-ownership-and-cleanup) |
| [MI.8 · Deployment split](maintenance-iteration.md#deployment-separation-after-m13) | Standalone platform infra and a generic onboarding sample stay under `infra/`; the Cloud Support Portal Terraform root, wrappers, and demo manifests live under `demo/infra/` (D41). | [Portal deployment guide](../demo/infra/README.md) |
| [M13 · Tracked access](m13-fold-sdk-into-mcp.md) | `retcon-mcp` is the only tracked gateway for `AGENT`, `IMPORT` and `HUMAN` callers. The Python engine is private to the server; there is no standalone SDK (D38). | [Migrate callers and portal writers](../infra/README.md#folding-the-sdk-into-mcp-m13-cutover-runbook) |
| [M12 · Drift removal](m12-remove-drift-detector.md) | Recovery uses committed lineage and Spanner version history, not a Change Stream. Retcon does not monitor untracked direct writes (D36–D37). | [Retire the detector](../infra/README.md#removing-the-drift-detector-m12-cutover-runbook) |
| [M11 · External action removal](m11-remove-external-actions.md) | Retcon repairs tracked rows and manages internal handoffs. Applications own external delivery and compensation. Escrow, the Dispatcher and I9 were retired (D34–D35). | [Reconcile legacy actions](../infra/README.md#removing-external-actions-m11-cutover-runbook) |

## In progress

[M15 · Keep Retcon and the demo live on main](m15-faster-verification.md) — the [live-first rules](../AGENTS.md#definition-of-done) apply now. Next, streamline updates to one persistent portal stack, keep a small set of everyday scenarios and remove unused tests and suites.

## Deferred and closed work

These three tasks remain **deferred** under [D13](../docs/decisions.md). Do not start them without a scope change.

- [M0.3 · CI workflow](m0-foundations.md) — requires owner approval for CI access to the cloud project.
- [M2.4 · Missing-row readers](m2-containment.md) — query scopes are recorded, but containment does not infer a dependency from a row missing from the results.
- [M5.3 · Forensic replay](m5-replay-demo.md) — historical counterfactual execution is deferred; healing replay against current data shipped in M5.4.

[M4.2 and M4.3](m4-drift-audit.md) are closed, not deferred: D28 withdrew the BigQuery archive and dropped post-retention archive recovery.

## Earlier milestones

| Recovery foundations | Platform and applications |
| :--- | :--- |
| [M0 · Schema and real-Spanner test harness](m0-foundations.md) | [M6 · Brownfield attach, keys and sidecar tracking](m6-universal-attach.md) |
| [M1 · Snapshot reads, commit gate and lineage graph](m1-sdk-lineage.md) | [M7 · Recovery policies, clean views and guardrails](m7-domain-policies-escrow.md) |
| [M2 · Live containment and crash recovery](m2-containment.md) | [M8 · MCP server, Terraform and multi-database operations](m8-agent-ecosystem-enterprise.md) |
| [M3 · Preview, MVCC undo, merge and review](m3-resolution-escrow.md) | [M9 · Durable turns, caller bindings and named queries](m9-mcp-enforced-path.md) |
| [M4 · Historical drift detector and audit work](m4-drift-audit.md) | [M10 · Cloud Support Portal](m10-cloud-support-portal.md) |
| [M5 · Support swarm demo and healing replay](m5-replay-demo.md) | [Maintenance · Focused checks, incremental builds, deployment separation and documentation](maintenance-iteration.md) |

## Working on a new task

1. Follow [AGENTS.md](../AGENTS.md). Pick the first unchecked, non-deferred task whose **Needs** are met and whose [open questions](../docs/open-questions.md) the owner has resolved in [decisions](../docs/decisions.md).
2. Stay inside **Files** unless a shared schema change requires updating both sides. Only independent tasks with disjoint files may run in parallel.
3. If a task is wrong, blocked or too large, revise the backlog in its own commit before writing code.
4. Meet **Done when** and the repository verification requirements. Tick the checkbox in the same commit as the work.
