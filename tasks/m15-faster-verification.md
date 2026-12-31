# M15 — Make verification proportional to the change

**Proposal, not yet active.** Replace the blanket gates in [AGENTS.md](../AGENTS.md) and the [testing contract](../docs/contracts.md#13-testing-conventions) only after owner approval and validation. Until then the current rules apply, including to M15 itself.

**Goal:** Get feedback on the code being edited in seconds. A routine commit needs one focused offline check. Finish the task by running only the additional checks justified by the combined change. Keep the full suites intact.

**Where the time goes:** M14 spent about 143 minutes on real Spanner across six full runs, two platform runs and an extra core end-to-end pass. On [two recorded candidates](m14-decouple-demo.md#revisions-and-gates), the platform phase alone took 946 of 1,063 seconds and 936 of 1,065 seconds. The second change fixed an IAP path in a teardown plan. It needed wrapper regressions and a verified teardown, not another 17-minute recovery run.

## Proposed developer workflow

| When | What to do | What not to repeat |
| :--- | :--- | :--- |
| While editing | Run the failing test, package or app directly. | No mandatory sequence after each edit. |
| Before committing | `make check-changed` runs the affected offline checks and prints any work deferred to completion. | No cloud calls, provider downloads, unrelated installs or full-suite prerequisite. |
| At task completion | `make check-plan BASE=<task-start-sha>` reports the cumulative requirements. Run the listed checks not already satisfied on this candidate. | No automatic `make check` after focused checks. No integration run per intermediate commit. |

Both targets are proposed. `check-plan` is read-only: it explains selections and omissions, never provisions resources and never counts as a test pass. Capture the last verified revision **before** starting work; `HEAD~1` or a moving `origin/main` can miss earlier commits on `main`.

## Minimum required coverage

Combine matching rows. A broader suite satisfies its subsets; run each check once. **None** means the commit checks are sufficient, not that the task needs a second offline pass.

| Change | Before commit (offline) | Additional work at completion |
| :--- | :--- | :--- |
| Documentation only | Check the changed text for whitespace errors. | None. No installs, link crawler or builds. |
| Presentation, styles or assets in one app | That app's `npm run build` (includes typecheck) and `npm test`. | None. No other app or disposable isolation build. |
| Isolated unit test or package-local logic with no external behavior change | Format/lint the affected code and run the relevant test file or package, building as needed. | None. No module-wide analysis for a test-only edit. |
| Dependency, packaging or build boundary | Build and test affected consumers; run affected module checks, including Go analysis where applicable. | Run the two-app isolation proof if app independence could change. Test changed image staging or rollout as below. |
| Proxy auth, headers or routing | Build and regression-test **both** Go proxies (D42). | Verify affected live routes if deployed behavior changes. |
| Deployment scripts or image staging | Syntax-check affected scripts and run the relevant wrapper lint and tests. Shared helpers require both consumers. | Exercise changed build, rollout or teardown behavior on isolated infrastructure. No recovery suite for wrapper-only changes. |
| Terraform | Format-check changed Terraform and run affected offline contract tests. | Backend-disabled validation of changed roots and all consumers of changed modules. Verify changed deployed behavior on the affected stack only. |
| Database query, MCP operation, workload or integration fixture | Affected package and [invariant regressions](../docs/invariants.md). | Run the affected real-Spanner suites, including consumers of changed fixtures or behavior. |
| Shared schema, commit gate, containment, recovery semantics or cross-component contract | Affected offline and contract tests. | Full `make check` and `make check-integration` once on the combined candidate. Terraform and deployment checks only if independently triggered. |

**Examples:** A portal CSS edit must work without the dashboard installed. A change to the swarm fixture needs both swarm and portal integration because the portal layers its schema on that fixture. A one-root portal Terraform edit does not validate all eight configurations. A docs-only last commit does not erase a commit-gate change earlier in the task.

## Selection and safety rules

- **Use one small, reviewable mapping.** Prefer existing Make targets and whole affected suites. Split a target only when it pulls in unrelated work. For example, separate the portal's own build/tests from the disposable two-app proof. Do not run `check-deploy` after Python and shell checks that already covered it.
- **Inspect the whole change.** Before commit include staged, unstaged and non-ignored untracked files; at completion also include committed changes since `BASE`. Include deletions and both sides of renames. Never credit a working-tree pass to a different staged snapshot. Treat shared helpers, lockfiles, test setup and fixture changes as inputs to their consumers, not isolated test edits.
- **Widen on uncertainty.** A path alone cannot prove a behavior change is low risk. Allow adding coverage, not suppressing required checks. For unknown scope, show the conservative checks and why. An invalid base, missing suite, empty required test selection or failed command must not produce a pass. Block completion if required evidence is unavailable.
- **Reuse evidence within a task, not across tasks.** Record the successful command and candidate. Rerun only checks whose source, dependencies, tests, fixtures, command or environment changed. A prose follow-up does not invalidate runtime results. If unsure, rerun. No persistent results cache, new CI, scheduled jobs or separate repository-wide check suite.
- **Keep existing safeguards.** Preserve named invariants and both commit/quarantine orderings. Keep real-Spanner phases serial with run-owned `withdb` databases and cleanup on failure. Follow the [cloud rules](../AGENTS.md) for project verification, isolated ownership, reviewed plans, immutable Cloud Run revisions and cleanup. No local Docker. Paid Gemini stays opt-in. Full offline, Terraform and integration gates remain available on demand and required for release verification.

## Acceptance and rollout

Measure end-to-end wall time, including selection, on the same machine with warm dependencies. Report the median of three runs per example, the commands run and any deferred checks. Do not count a dry run as measured execution.

| Example | Target |
| :--- | :--- |
| Docs only | ≤10 seconds, no toolchain setup |
| Operator UI, portal UI, isolated unit test (each measured separately) | ≤60 seconds each, no cloud resources |
| Five commits touching one integration-dependent subsystem | Zero required Spanner runs before completion; one affected pass on the final candidate |
| M14 historical replay | ≥80% less required Spanner time than the six full runs |

For the replay, plan each diff against its parent: M14.1–M14.5 (`5b9771f`, `20d4071`, `f7c64c2`, `d9f3529`, `d7ceee5`) and the empty-state fix (`90a6e20`). Publish per-diff selections and timing sources. Compare selected seconds with **six full runs**, not the 143-minute total including extra passes. Use recorded phase timings; label estimates and gaps explicitly. Do not drop required coverage to meet the budget.

- [ ] **M15.1 Make the common offline paths cheap**
  - **Needs:** M14.6 and owner agreement on the proposed policy.
  - **Files:** [Makefile](../Makefile), [platform tests](../e2e/tests/), [demo tests](../demo/tests/), this milestone.
  - **Done when:** Each app can build and test with only its own dependencies. The full gates still run the isolation proof and existing suites. Focused package and wrapper checks work independently. Record baseline and focused timings.

- [ ] **M15.2 Select and explain the minimum checks**
  - **Needs:** M15.1.
  - **Files:** [Makefile](../Makefile), a small selection helper if needed, [platform tests](../e2e/tests/), [demo tests](../demo/tests/), this milestone.
  - **Done when:** `check-changed` and `check-plan` share one mapping. Table-driven tests record commands run **and omitted** for every row, mixed diffs, renames, partial staging, unknown inputs and failures. Platform checks still work without `demo/`. Meet the offline budgets above.

- [ ] **M15.3 Verify once on the combined candidate**
  - **Needs:** M15.2.
  - **Files:** [Makefile](../Makefile), selection helper and tests, [integration harness](../controlplane/internal/testdb/) only if needed, [test guide](../e2e/README.md), this milestone.
  - **Done when:** Demonstrate the five-commit example, relevant versus unrelated follow-ups, the layered fixture and the shared-schema full fallback. Publish the M14 replay and check the proposed selections against full-gate results before switching defaults.

- [ ] **M15.4 Adopt the verified policy**
  - **Needs:** M15.3 and owner review of coverage and timings.
  - **Files:** [AGENTS.md](../AGENTS.md), [Makefile](../Makefile), [README](../README.md), [test guide](../e2e/README.md), [contracts](../docs/contracts.md), [decisions](../docs/decisions.md), affected component guides, [backlog](README.md), this milestone.
  - **Done when:** Update the Definition of Done, `make help` and active instructions together. Publish before/after commands, times and cloud-run counts. No routine change still requires the blanket sequence. Preserve historical records and leave any blocked required gate open.
