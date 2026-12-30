# M15 — Make verification proportional to the change

**Planned after [M14](m14-decouple-demo.md).** Replace blanket per-commit verification with a fast offline check for the affected code. Run expensive checks once, when the change warrants them. This is a proposed change to the [contributor rules](../AGENTS.md) and [testing contract](../docs/contracts.md#13-testing-conventions), not a waiver for the current milestone.

**Why:** During M14, six full real-Spanner runs, two platform-only runs and an extra core end-to-end pass took about **143 minutes**. One full run took 16–20 minutes. We also repeated deployment tests already included in `make check` and rebuilt a disposable platform checkout for unrelated edits. A fix to a shell wrapper should not trigger another run of the entire recovery engine.

**Acceptance:** With dependencies cached, a docs edit takes at most **10 seconds** to verify, and a single-app UI edit or isolated unit-test edit takes at most **60 seconds** (median of three runs on the same machine). None provisions cloud resources. Replaying the M14.1–M14.5 change sets and the empty-state fix through the proposed selection rules cuts required Spanner time by **at least 80%** versus the six full runs, using recorded phase timings. Report estimates separately from measured times.

## Proposed default

Use one command, `make check-changed`, for routine commits. Print what will run, what was omitted and why. Evaluate the cumulative change since the last verified base at task completion, not just the final commit. Combine matching rows and run each selected check once.

| Change | Required before commit | Additional checks at completion |
| :--- | :--- | :--- |
| Documentation only | Markdown links and repository paths | None; no installs, builds or cloud calls |
| UI, styles or assets in one app | That app's typecheck, build and relevant tests | No unrelated app, Terraform or Spanner run |
| Isolated unit tests or local logic | Affected package lint, build and unit tests | No cloud run unless the behavior under test requires it |
| Proxy auth, headers or routing | Both proxies' relevant regression tests and builds | Verify affected live routes if deployed behavior changes |
| Deployment scripts, image staging or Terraform | Affected wrapper tests and shell checks; validate changed Terraform roots and their consumers | Verify affected rollout or teardown paths on isolated stacks when behavior changes; no unrelated Spanner suite |
| Spanner queries, MCP, recovery or workload behavior | Affected offline tests, including invariant regressions | Run the affected real-Spanner tests once on the candidate; include dependent consumers |
| Shared schema, commit gate, containment, recovery semantics or cross-component contracts | Affected offline suites and contract checks | Full offline and real-Spanner coverage once on the combined candidate; validate infrastructure only if affected |

Keep the complete suites available for explicit full verification and releases. A missing base, unknown non-doc change or ambiguous dependency must produce a visible conservative plan, never a green result from an empty selection. Don't make broad filenames alone a reason to skip high-risk behavior. Preserve [all active invariants](../docs/invariants.md), independent app checks, real-Spanner isolation, reviewed deployment plans and cleanup. Paid Gemini remains opt-in. No new CI or scheduled jobs are required.

## Implementation order

- [ ] **M15.1 Select checks from the actual change**
  - **Needs:** M14.6 and owner agreement on the proposed policy.
  - **Files:** [Makefile](../Makefile), [repository checks](../repo_checks/), this milestone.
  - **Scope:** Add a dry-run selection report and a single deduplicated execution plan. Handle staged and unstaged edits, untracked files, deletions, both sides of renames, mixed changes, shared dependencies and an explicit comparison base. Keep the selector at repository scope; platform targets must still work without the demo.
  - **Done when:** Table-driven offline tests cover every row above, including ambiguous inputs, missing suites, zero collected tests, failed commands and multi-commit changes. A docs-only dry run selects no Go, Node, Terraform, Spanner or deployment work.

- [ ] **M15.2 Remove repeated work from everyday checks**
  - **Needs:** M15.1.
  - **Files:** [Makefile](../Makefile), [repository checks](../repo_checks/), [platform tests](../e2e/tests/), [demo tests](../demo/tests/), this milestone.
  - **Scope:** Implement the fast paths. Separate cheap static boundary checks from the disposable checkout proof. Require that proof for packaging, dependency-boundary and build-system changes or release verification, not every edit. Don't run `make check-deploy` after a suite that already ran the same cases. Avoid duplicate builds, lint and test collection. Keep the full targets intact.
  - **Done when:** Command-recording tests prove the matrix, including that a portal CSS edit runs no control-plane tests, a wrapper-only fix runs no recovery integration, and shared helpers exercise both consumers. Every selected failure propagates. Meet the docs and one-app timing targets above.

- [ ] **M15.3 Run expensive checks once per affected candidate**
  - **Needs:** M15.2.
  - **Files:** [Makefile](../Makefile), [repository checks](../repo_checks/), [integration harness](../controlplane/internal/testdb/), [test guide](../e2e/README.md), this milestone.
  - **Scope:** Select Go packages and Python integration suites by affected behavior, preserving both commit/quarantine orders and named invariant coverage. Batch related edits before real-Spanner verification. Reuse a successful result only for identical relevant source, dependencies, fixtures, test commands and environment within the same task. A docs follow-up must not invalidate runtime evidence. Never reuse failed, skipped, partial or stale results; never substitute local checks for required live evidence.
  - **Done when:** A five-commit change to one subsystem triggers at most one required integration pass on the final candidate, not five. An affected fix after a pass invalidates the relevant results; unrelated edits do not. Demonstrate the 80% target with the M14 replay and verify that a shared-schema change still selects the full integration suite. Keep temporary databases run-owned and cleaned up on failure.

- [ ] **M15.4 Switch the default and publish the savings**
  - **Needs:** M15.3 and review of the measured results.
  - **Files:** [AGENTS.md](../AGENTS.md), [Makefile](../Makefile), [README](../README.md), [test guide](../e2e/README.md), [contracts](../docs/contracts.md), [decisions](../docs/decisions.md), affected component guides, [backlog](README.md), this milestone.
  - **Scope:** Replace the blanket pre-commit and completion requirements in one coordinated change. Update the Definition of Done, command help and agent instructions. State exactly when full offline, integration, Terraform, disposable-checkout and live smoke checks remain mandatory. Preserve historical verification records.
  - **Done when:** No active instruction still requires the old full sequence for routine changes. Publish before/after commands, elapsed times, selected suites and cloud-run counts for the examples above. Validate the new selection against the full suite before switching policy. Mark blocked required checks as blocked, not passed.
