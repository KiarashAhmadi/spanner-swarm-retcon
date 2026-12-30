# AGENTS.md

Retcon implements live, zero-stop-the-world causal recovery for AI agent swarms on Cloud Spanner: every agent turn records lineage transactionally so a poisoned causal cone can be contained, undone, replayed, and audited without stopping healthy traffic.
Status: M0–M13 complete (deferred post-MVP tasks are M0.3, M2.4, and M5.3; M4.2 withdrawn and M4.3 dropped by D28; external actions and the dispatcher removed in M11 per D34/D35; drift detector and Change Stream requirement removed in M12 per D36/D37; standalone Python SDK folded into private `mcp/src/retcon_mcp/_internal/` in M13 per D38, superseding the standalone-SDK clauses of D1, D4, D25, and D29, with `retcon-mcp` as the sole tracked-access gateway and the standalone package removed).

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
- `demo/` — E-commerce support swarm proof-of-concept workload, Cloud Support Portal (M10), and demo deployment infrastructure (`demo/infra/`: portal Terraform root, `build-images.sh`, `portal_inputs.py`, `portal_plan.py`, `portal-deploy.sh` / `portal-teardown.sh`, `support-portal.example.yaml`, and `support-swarm.example.yaml`, D41–D42).
- `e2e/` — Test-only MCP HTTP client, cross-component integration, brownfield attach, MCP recovery, offline deploy-wrapper and deployed multi-database tests. Workload-specific suites use the independent demo client and live in `demo/tests/` (D42).
- `repo_checks/` — Repository-wide Markdown validation and Python import-boundary checks, outside platform test collection.
- `infra/` — Reusable Terraform modules (`infra/terraform/modules/`), basic/private examples, shared `live/build` and standalone `live/runtime` roots, generic `retcon.example.yaml` onboarding sample, three-image build command and generic build and deploy helpers, Spanner setup scripts, runtime deploy/teardown wrappers, and the documented pre-Terraform `infra/teardown-legacy.sh` tool.
- `docs/` — High-level design, invariants, binding contracts, guardrails guide, Spanner notes, decisions, and open questions.
- `tasks/` — Milestone task backlog (M0–M13 complete; deferred items noted per file; cleanup and faster-iteration work tracked in `tasks/maintenance-iteration.md`) with dependencies, owned files, and done criteria.

## Commands

- `make check` — run formatting, linting, build, and offline unit tests for Go (`controlplane/` and `dashboard/`, including `go mod tidy -diff`, `go vet -tags integration ./...`, and pinned `staticcheck` and `deadcode`, which fail on unused or unreachable code), Python across `demo/`, `mcp/`, `e2e/` and `repo_checks/` (including `repo_checks/test_docs.py` and `ruff` check/format on `infra/deploy_*.py` and `demo/infra/portal_*.py`), the dashboard frontend in `dashboard/web/` via a single typecheck (`npm run build:all && npm test`; requires `node_modules`), and individual `bash -n` syntax checks on `infra/*.sh` and `demo/infra/*.sh` (failing if either group is empty). Its independent offline groups have no shared writes, so `make -j2 check` works alongside serial `make check`. Run before every commit.
- Focused offline targets (iteration only; never a substitute for `make check` before every commit): `make check-go`, `make check-python`, `make check-dashboard`, `make check-web`, `make check-portal` (`ruff` in `demo/` and `demo/tests/test_portal_offline.py`), and `make check-deploy` (individual `bash -n` on `infra/*.sh` and `demo/infra/*.sh`, `ruff` check/format on both sets of deployment helpers and tests, plus offline `tests/test_deploy*.py` in both `e2e/` and `demo/`, excluding `test_deployed*.py`). Avoid running overlapping focused targets (such as `check-portal` or `check-deploy`) concurrently with `check-python` under `-j`.
- `make check-terraform` — run `terraform fmt -check -recursive` across `infra/terraform` and `demo/infra/terraform`, `terraform init -backend=false`, and `terraform validate` across both modules, both examples, and all three live roots (`infra/terraform/live/build`, `infra/terraform/live/runtime`, and `demo/infra/terraform/live/support-portal`; requires provider download access).
- `make check-integration` — creates temporary Cloud Spanner databases via `controlplane/internal/testdb/withdb` against the real instance configured by `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE`, runs three sequential phases (even under `make -j`), prints elapsed time and outcome per phase, and drops all temporary databases on exit: `make check-integration-core` (Go `-p 1 -tags integration`, `mcp/`, and core `e2e/` on the `--secondary` generic fixture), `make check-integration-demo` (`demo/` swarm integration and `demo/tests/test_multi_run_isolation.py`), and `make check-integration-portal` (`demo/` `portal_integration` on the layered portal fixture). Skip all phases for documentation-only changes. Otherwise, focused phases are for iteration only; run the full suite for completion.
- `make check-demo` — runs the M5.2 five PoC acceptance checks with real Vertex AI Gemini and real Cloud Spanner inside a temporary database via `withdb` (explicit/paid).
- `make smoke-deployed` — runs the deployed smoke tests (`e2e/tests/test_deployed_m7_m8.py` then `demo/tests/test_deployed_smoke.py`) against live Cloud Run services, guard job, MCP server, and Spanner databases without starting local binaries or creating/dropping databases (explicit/paid).
- `make smoke-support-portal` — runs the deployed Cloud Support Portal smoke test (`demo/tests/test_m10_portal.py`; explicit; paid Gemini slice requires opt-in).

## Rules

- **Documentation-only changes (D40).** If the entire change is documentation (including README files, contributor instructions, and diagrams), keep verification offline. Do not run integration tests, demos, or deployed smoke tests, or provision cloud resources. Changes that also modify code, tests, schemas, or runtime configuration still require the normal checks.
- **No backward compatibility (D39).** Retcon is a prototype. When changing a contract, update all affected components, tests, and docs together. Do not keep old interfaces, add compatibility shims, or maintain upgrade paths solely for earlier revisions.
- Preserve all invariants in [docs/invariants.md](docs/invariants.md); never weaken a check to make a test pass.
- `schema/` is the only contract shared between Go and Python (D4). Any schema change must update [schema/README.md](schema/README.md) and both sides in the same commit.
- Never answer items in [docs/open-questions.md](docs/open-questions.md) yourself; ask the owner, then move answered items to [docs/decisions.md](docs/decisions.md).
- When you learn something new about Cloud Spanner, record it in [docs/spanner-notes.md](docs/spanner-notes.md) and say how it was checked (real instance or public docs).
- Tests run on a real Cloud Spanner instance; there is no emulator (D5). Create a temporary database per run, drop it afterwards even if the run fails, and never touch a database your run didn't create.
- Never commit project IDs, instance names, credentials, or internal URLs (private doc links, internal package proxies). The repo is public.
- **No local Docker (standing cloud policy, D38).** Build container images in Google Cloud Build via `infra/build-images.sh` (three core images only) or `demo/infra/build-images.sh` (all five by default, `--portal-only` for the two portal images), publish them to Artifact Registry, and verify deployments only against live Cloud Run revisions pinned to immutable `@sha256:...` digests. Local Docker is neither a prerequisite nor a fallback; a successful build alone does not prove a deployment works.
- **Current Retcon project only (D38).** Creating and deploying billable Google Cloud infrastructure (including temporary databases, Cloud Build, Cloud Run, real-Gemini acceptance, and deployed smoke runs) is authorized in the single GCP project already configured for Retcon, without repeated cost prompts. Always verify the target from the repository's private ignored configuration (`.env` and Terraform backend config) before provisioning, and pass `--project="$RETCON_SPANNER_PROJECT"` (and export `CLOUDSDK_CORE_PROJECT`); never treat an arbitrary ambient/default `gcloud` project as approved, and stop immediately if the target is ambiguous or differs. Other GCP projects remain out of scope — ask the owner before touching or creating resources in any other project. If Google Cloud authentication fails, ask the owner to refresh it.
- **Preserve safeguards & mandatory non-container checks.** Use temporary run-owned databases (`withdb`) and isolated run-owned stacks/fixtures (unique short prefixes `<= 15` chars, explicit isolated Terraform state prefixes, root-scoped `TF_DATA_DIR`, and dedicated run-owned databases) for mutating and deployed verification. Review Terraform plans, keep deletion protections, never overwrite or destroy existing pre-existing stacks or shared `retcon/build` infrastructure, clean up ephemeral resources created for the run, and report anything intentionally left running. For changes beyond documentation, formatting, linting, unit tests (`make check`), Terraform validation (`make check-terraform`), and the real-Spanner integration harness (`make check-integration`) still run without local containers and do not substitute for deployed verification; if cloud verification is blocked, report the specific blocker and leave the gate open.

## Definition of Done

A task is done when:

1. Its `Done when` condition in `tasks/` holds.
2. For behavior changes, tests explicitly name the invariant IDs (I1–I13) they cover, with [docs/invariants.md](docs/invariants.md) updated.
3. `make check` passes. Run `make check-integration` only for changes beyond documentation; it must pass when required.
4. The task's checkbox in `tasks/` is ticked in the same commit.
5. Changes are committed on `main` and pushed.
