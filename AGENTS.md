# AGENTS.md

Retcon implements live, zero-stop-the-world causal recovery for AI agent swarms on Cloud Spanner: every agent turn records lineage transactionally so a poisoned causal cone can be contained, undone, replayed, and audited without stopping healthy traffic.
Status: M0–M14 complete (deferred post-MVP tasks are M0.3, M2.4, and M5.3; M4.2 withdrawn and M4.3 dropped by D28; external actions and the dispatcher removed in M11 per D34/D35; drift detector and Change Stream requirement removed in M12 per D36/D37; standalone Python SDK folded into private `mcp/src/retcon_mcp/_internal/` in M13 per D38, superseding the standalone-SDK clauses of D1, D4, D25, and D29, with `retcon-mcp` as the sole tracked-access gateway and the standalone package removed). [M14](tasks/m14-decouple-demo.md) verified that Retcon builds, tests and deploys without the demo (D42).

## Read First

1. [docs/design.md](docs/design.md) — high-level design (source of truth).
2. [docs/invariants.md](docs/invariants.md) — system invariants (I1–I13; I9 retired in M11.4 without renumbering) that every change must preserve.
3. [docs/contracts.md](docs/contracts.md) — binding schema, row-key, Go package, HTTP API, MCP server, and operational contracts.
4. [tasks/README.md](tasks/README.md) and your assigned milestone file in `tasks/`.
5. Before any Spanner schema, query, or queue work: [docs/spanner-notes.md](docs/spanner-notes.md).

## Repository Layout

- `controlplane/` — Go control plane: multi-database `coordinator`, SQL rule `guard`, onboarding/declarative `retcon` CLI (`inspect`, `attach`, `detach`, `upgrade`, `retire-actions`, `views`, `apply`, `registry`), `migrate` CLI, and internal packages.
- `dashboard/` — Standalone operator dashboard: Go IAP-verifying reverse proxy (with multi-DB routing, server-side identity stamping, and 403 trigger restriction) and React/Vite/TypeScript SPA (`dashboard/web/`).
- `mcp/` — Python MCP server (`retcon-mcp`, D25, D29–D32, D38) — the sole tracked-access gateway — embedding the private Python snapshot, lineage, read-only policy, and commit-gate engine under `mcp/src/retcon_mcp/_internal/` (never re-exported) and exposing Retcon-tracked Spanner tables, durable pending turns, caller identity bindings, and operator-registered named queries over stdio and streamable HTTP (`/mcp` and `GET /health`).
- `schema/` — Cloud Spanner DDL migrations (`0001_retcon_core.sql`) and shared golden vectors (`rowkey_vectors.json`); the sole contract shared between Go and Python.
- `demo/` — E-commerce support swarm proof-of-concept workload, Cloud Support Portal (M10, with an independent Go proxy and React/Vite app in `demo/portal/` since M14.3), and demo deployment infrastructure (`demo/infra/`: portal and standalone swarm smoke Terraform roots, `swarm-smoke.example.yaml`, `build-images.sh`, `portal_inputs.py`, `portal_plan.py`, `portal-deploy.sh` / `portal-teardown.sh`, `support-portal.example.yaml`, and `support-swarm.example.yaml`, D41–D42).
- `e2e/` — Test-only MCP HTTP client, cross-component integration, brownfield attach, MCP recovery, offline deploy-wrapper and deployed multi-database tests. Workload-specific suites use the independent demo client and live in `demo/tests/` (D42).
- `infra/` — Reusable Terraform modules (`infra/terraform/modules/`), basic/private examples, shared `live/build` and standalone `live/runtime` roots, generic `retcon.example.yaml` onboarding sample, three-image build command and generic build and deploy helpers, Spanner setup scripts, runtime deploy/teardown wrappers, and the documented pre-Terraform `infra/teardown-legacy.sh` tool.
- `docs/` — High-level design, invariants, binding contracts, guardrails guide, Spanner notes, decisions, and open questions.
- `tasks/` — Milestone task backlog (M0–M14 complete; deferred items noted per file; cleanup and faster-iteration work tracked in `tasks/maintenance-iteration.md`) with dependencies, owned files, and done criteria.

## Everyday verification (D43, active now)

- **No per-commit gate.** Demonstrate the combined change once per task. No mandatory automated regression, full suite, Terraform validation sweep or release gate. Additional checks in the [test guide](e2e/README.md#running) are optional pending [M15 cleanup](tasks/m15-faster-verification.md). Preserve the invariants regardless of test selection.
- **Deployable changes:** Use the [persistent development stack](demo/infra/README.md#persistent-development-stack), including for core recovery or schema work. The first deployable task establishes it using the existing portal tools. Iterate there as needed; build only changed images when possible. Demonstrate the changed behavior live, manually or with a focused scenario. A build or unrelated health check is not evidence.
- **Other changes:** For work the stack cannot demonstrate, use a focused local check or, only when needed, a disposable standalone, multi-database or swarm deployment. Cover all changed behavior, not just the last commit. Documentation-only tasks stay offline (D40): review the text, no cloud calls or suites.
- **Finish on main:** Leave one usable portal stack (Retcon plus demo) matching the latest deployable inputs on pushed `main`. Check live revisions, job images and applied configuration against those inputs for deployable tasks. Reuse a matching live iteration; do not redeploy unchanged inputs. If `main` moves, reconcile any relevant difference. Do not mark a blocked, failed or rolled-back change complete.

## Rules

- **No backward compatibility (D39).** Retcon is a prototype. When changing a contract, update all affected components, tests, and docs together. Do not keep old interfaces, add compatibility shims, or maintain upgrade paths solely for earlier revisions.
- **Independent proxies (D42).** For auth or proxy security fixes, review both `dashboard/` and `demo/portal/`, apply fixes independently and demonstrate the relevant behavior in each affected app. Do not introduce cross-app imports, shared UI packages, symlinks or a combined typecheck.
- Preserve all invariants in [docs/invariants.md](docs/invariants.md); never weaken a check to make a test pass.
- `schema/` is the only contract shared between Go and Python (D4). Any schema change must update [schema/README.md](schema/README.md) and both sides in the same commit.
- Never answer items in [docs/open-questions.md](docs/open-questions.md) yourself; ask the owner, then move answered items to [docs/decisions.md](docs/decisions.md).
- When you learn something new about Cloud Spanner, record it in [docs/spanner-notes.md](docs/spanner-notes.md) and say how it was checked (real instance or public docs).
- Tests run on a real Cloud Spanner instance; there is no emulator (D5). Use the dedicated dev database for live development. For separate integration fixtures use run-owned temporary databases (`withdb`) and drop them even on failure.
- Never commit project IDs, instance names, credentials, or internal URLs (private doc links, internal package proxies). The repo is public.
- **No local Docker (standing cloud policy, D38).** Build container images in Google Cloud Build via `infra/build-images.sh` (three core images only) or `demo/infra/build-images.sh` (all five by default, `--portal-only` for the two portal images), publish them to Artifact Registry, and verify deployments only against live Cloud Run revisions pinned to immutable `@sha256:...` digests. Local Docker is neither a prerequisite nor a fallback; a successful build alone does not prove a deployment works.
- **Current Retcon project only (D38).** Creating and deploying billable Google Cloud infrastructure (including temporary databases, Cloud Build, Cloud Run, real-Gemini acceptance, and deployed smoke runs) is authorized in the single GCP project already configured for Retcon, without repeated cost prompts. Always verify the target from the repository's private ignored configuration (`.env` and Terraform backend config) before provisioning, and pass `--project="$RETCON_SPANNER_PROJECT"` (and export `CLOUDSDK_CORE_PROJECT`); never treat an arbitrary ambient/default `gcloud` project as approved, and stop immediately if the target is ambiguous or differs. Other GCP projects remain out of scope — ask the owner before touching or creating resources in any other project. If Google Cloud authentication fails, ask the owner to refresh it.
- **Isolated stack ownership (D42).** Follow the [runtime ownership procedure](infra/README.md#private-ownership-and-cleanup) and [demo guide](demo/infra/README.md) for deployment and cleanup. `--reserve-ownership` begins a new isolated runtime or portal deployment; `--plan-only` never reserves. Preserve the private record and original inputs through saved-plan teardown. Use `ownership release` only after verifying cleanup. The separate swarm fixture uses its own reviewed Terraform plans and private run inventory.
- **One persistent exception (D43).** Reserve a dedicated non-default portal stack and database; keep the private ownership record and original inputs across tasks. Verify the designation, ownership, backend and live targets before reuse. This stack alone may be reset, have its data or database removed, or be entirely replaced as needed without another approval. Downtime and URL changes are acceptable. Follow the [portal runbook](demo/infra/README.md#persistent-development-stack), restore a seeded working demo and report any new URLs privately.
- **Stay within scope.** Review saved plans and respect deletion safeguards. Use unique prefixes (≤15 characters), isolated Terraform state and root-specific `TF_DATA_DIR`. Never modify unrelated stacks, shared build infrastructure, the bucket or the Spanner instance as part of dev verification. Clean up all disposable resources and report leftovers. Stop if ownership is unclear.
- **Paid models.** A small real-Gemini demonstration within the configured budgets is authorized without another prompt when the behavior needs it. Use explicit paid flags where required. Avoid unrelated model calls; larger paid runs need separate approval.

## Definition of Done

1. Meet the task's **Done when** condition and the everyday verification policy above.
2. Report the candidate, action, expected and observed behavior, and relevant invariant IDs. Keep private deployment details out of Git. Update [docs/invariants.md](docs/invariants.md) when guarantees or listed coverage change.
3. Tick the task in `tasks/` in the same commit as the work, commit on `main` and push. For deployable work confirm the final live match before declaring completion.
