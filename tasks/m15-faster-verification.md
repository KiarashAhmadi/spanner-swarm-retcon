# M15 — Keep Retcon and the demo live on main

**Policy active; tooling and cleanup pending.** [D43](../docs/decisions.md) and [AGENTS.md](../AGENTS.md) apply now, including to M15. The first deployable task establishes the environment. Until the workflow is automated, use the [portal runbook](../demo/infra/README.md#persistent-development-stack). This policy change alone does not provision anything.

**Goal:** Change one thing, deploy only what changed, and show it working once. Leave a usable Retcon dashboard and Cloud Support Portal running on the latest deployable contents of pushed `main`. M14 spent about 143 minutes on repeated real-Spanner runs, including a roughly 17-minute recovery pass for a teardown change. Stop paying that cost for unrelated work.

## Working agreement

| Change across the whole task | Enough to finish |
| :--- | :--- |
| Documentation only | Review the changed text offline. No cloud status check, deployment or test suite. |
| Portal or dashboard UI | Update the affected service and demonstrate the changed interaction through its live URL. No unrelated build or model call. |
| Core behavior, including schema, commit gate or recovery | Exercise the changed path on the dev stack. For example, quarantine a read before commit and observe the rejection and absence of writes. A focused live result is sufficient. |
| Non-deployed tools or behavior the portal cannot show | Use a focused local check (for example, a CLI invocation or a rejected unsafe plan). For standalone deployment, multi-database or swarm behavior that needs its own topology, use a disposable fixture and clean it up. |
| Mixed changes | Cover each changed behavior, sharing a scenario where possible. A final docs commit does not erase pending deployment work. |

No per-commit checks, automatic deployment on push, mandatory new regression tests, full-suite fallback or release gate. Developers choose additional checks. Keep [the invariants](../docs/invariants.md) intact. A successful build, plan, health check unrelated to the change, skipped scenario or old revision does not prove the change.

## One persistent environment

- Use **one** privately designated, isolated [portal stack](../demo/infra/README.md#isolated-portal-ownership). It includes the Retcon coordinator, guard, MCP, dashboard, portal backend and web app. Do not run a second permanent runtime or swarm fixture. Keep platform tooling independent of the demo (D42).
- Verify the approved project and instance from ignored configuration and the backend. Match the private ownership record, state, identifiers and actual resources before mutation. Never infer ownership from a name or the default project. Keep real identifiers, URLs, credentials and state out of Git.
- Reuse this stack across tasks. Its data is disposable. Reset, reseed, drop its database or replace the whole stack when necessary without another approval. Downtime and new URLs are acceptable. Use reviewed, scoped plans and existing ownership and deletion safeguards. Never adopt or destroy an unrelated stack, shared build resources, bucket or Spanner instance.
- Leave the demo seeded and usable, with intake, queue and schedules working. Report changed URLs privately. Use real Gemini without another prompt only for a small scenario that needs it, within configured attempt budgets. No routine paid acceptance run.

## Development loop

1. **Inspect.** Compare deployable inputs with the verified baseline and live state, including all five image digests, configuration, schema, catalog and seed inputs. Show what differs and why. Distinguish unverified state from a match. Serialize updates to the shared dev target.
2. **Update.** Iterate live from a working copy if useful. Prefer the existing incremental path for image changes. Reuse verified artifacts; when nothing changed, submit no build and apply nothing. For bootstrap, drift or non-image changes, explain why a reviewed full rollout or reset is needed. Never silently escalate an incremental refusal.
3. **Demonstrate.** Use a manual action or runnable scenario. Record the candidate, action, expected and observed result, and relevant invariant IDs in the task report. Keep deployment details private. Reuse evidence if the inputs and serving revisions still match; repeat only affected work.
4. **Finish on main.** Confirm the serving revisions, guard job and applied configuration correspond to the latest deployable inputs on pushed `main`, not a dirty tree or an intermediate commit. If `main` moved, reconcile relevant changes first. If rollout or demonstration fails, restore a usable deployment when safe, report the mismatch and leave the task open. A rollback is not completion.

## Delivery

- [x] **M15.1 Adopt the live-first policy**
  - **Files:** [AGENTS.md](../AGENTS.md), [contracts](../docs/contracts.md#13-testing-conventions), [decisions](../docs/decisions.md), [invariants](../docs/invariants.md), contributor guides, command help and backlog.
  - **Done when:** Active instructions agree on the task-level evidence, first deployment, ownership exception and cleanup boundary. No tooling or infrastructure change required.

- [ ] **M15.2 Establish the persistent dev stack and fast update path**
  - **Needs:** M15.1. Reuse the designated stack if an earlier task already established it.
  - **Files:** [Makefile](../Makefile), [portal deployment tools](../demo/infra/), [generic deployment helpers](../infra/) only for generic changes, [developer guide](../README.md), this milestone.
  - **Done when:** A short documented workflow shows status without mutation, updates the intended target and reports live results. Demonstrate a first or existing verified deployment, one image-only edit and an unchanged rerun. Record elapsed time and build/apply counts: one changed image builds once; an unchanged rerun builds and applies nothing. Show that mismatched ownership blocks mutation. Leave the stack current and running.

- [ ] **M15.3 Keep a small set of everyday scenarios**
  - **Needs:** M15.2.
  - **Files:** [platform](../e2e/), [demo](../demo/), affected component checks, [invariants](../docs/invariants.md), [test guide](../e2e/README.md), this milestone.
  - **Done when:** Document a short menu by behavior, not a suite to run together. Reuse runnable examples for common live work such as a tracked turn, containment and recovery, and a portal case. Include focused checks for gaps such as CLI behavior, safe targeting and standalone deployment. Identify which everyday change each retained check serves, how to run it and what success looks like. Demonstrate the live path without provisioning a duplicate stack.

- [ ] **M15.4 Delete tests outside the everyday workflow**
  - **Needs:** M15.3.
  - **Files:** Test trees and build metadata across [controlplane](../controlplane/), [dashboard](../dashboard/), [MCP](../mcp/), [e2e](../e2e/), [demo](../demo/), [infra](../infra/) and [schema](../schema/); [Makefile](../Makefile), active docs, backlog and this milestone.
  - **Done when:** Remove tests outside the M15.3 menu, **even those with unique coverage**, and retire unused full-suite and release targets. Delete orphan fixtures, harnesses, dependencies, flags and instructions. Keep runtime safeguards, shared contracts, platform independence and the invariants themselves. Update the coverage map honestly, noting lost coverage without inventing replacement tests. Check the retained entry points and references; preserve historical milestone records. No replacement gate, test selector, CI pipeline or benchmark project.
