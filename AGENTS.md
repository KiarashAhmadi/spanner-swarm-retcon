# AGENTS.md

Retcon implements live, zero-stop-the-world causal recovery for AI agent swarms on Cloud Spanner: every agent turn records lineage transactionally so a poisoned causal cone can be contained, undone, replayed, and audited without stopping healthy traffic.
Status: M0–M11 complete (deferred post-MVP tasks are M0.3, M2.4, and M5.3; M4.2 withdrawn and M4.3 dropped by D28; external actions and the dispatcher removed in M11 per D34/D35; M12 planned).

## Read First

1. [docs/design.md](docs/design.md) — high-level design (source of truth).
2. [docs/invariants.md](docs/invariants.md) — system invariants (I1–I13; I9 retired in M11.4 without renumbering) that every change must preserve.
3. [docs/contracts.md](docs/contracts.md) — binding schema, row-key, Go package, HTTP API, Python SDK, MCP server, and operational contracts.
4. [tasks/README.md](tasks/README.md) and your assigned milestone file in `tasks/`.
5. Before any Spanner schema, query, queue, or change-stream work: [docs/spanner-notes.md](docs/spanner-notes.md).

## Repository Layout

- `controlplane/` — Go control plane: multi-database `coordinator`, coexistence-aware drift `detector`, SQL rule `guard`, onboarding/declarative `retcon` CLI (`inspect`, `attach`, `detach`, `upgrade`, `retire-actions`, `views`, `apply`, `registry`), `migrate` CLI, and internal packages.
- `dashboard/` — Standalone operator dashboard: Go IAP-verifying reverse proxy (with multi-DB routing, server-side identity stamping, and 403 trigger restriction) and React/Vite/TypeScript SPA (`dashboard/web/`).
- `sdk/` — Python agent SDK (`retcon-sdk`) for single-snapshot reads, lineage capture, read-only policy checks, and quarantine-gated commits.
- `mcp/` — Python MCP server (`retcon-mcp`, D25) exposing Retcon-tracked Spanner tables over stdio and streamable HTTP (`/mcp` and `GET /health`).
- `schema/` — Cloud Spanner DDL migrations (`0001_retcon_core.sql`) and shared golden vectors (`rowkey_vectors.json`); the sole contract shared between Go and Python.
- `demo/` — E-commerce support swarm proof-of-concept workload.
- `e2e/` — Cross-component integration, brownfield attach, MCP recovery, PoC demo, and deployed smoke tests.
- `infra/` — Reusable Terraform modules (`infra/terraform/`), `retcon.example.yaml`, Spanner setup scripts, and Terraform deploy/teardown wrappers.
- `docs/` — High-level design, invariants, binding contracts, guardrails guide, Spanner notes, decisions, and open questions.
- `tasks/` — Milestone task backlog (M0–M11 complete; deferred items noted per file; M12 planned) with dependencies, owned files, and done criteria.

## Commands

- `make check` — run formatting, linting, build, and offline unit tests for Go (`controlplane/` and `dashboard/`, including `go mod tidy -diff`, `go vet -tags integration ./...`, and pinned `staticcheck` and `deadcode`, which fail on unused or unreachable code), Python across `sdk/`, `demo/`, `mcp/`, and `e2e/` (including the Markdown link and path checks in `e2e/tests/test_docs.py`), and the dashboard frontend in `dashboard/web/` (requires `node_modules`). Run before every commit.
- `make check-terraform` — run `terraform fmt -check -recursive infra/terraform`, `terraform init -backend=false`, and `terraform validate` across both modules, both examples, and both live roots (requires provider download access).
- `make check-integration` — creates temporary Cloud Spanner databases via `controlplane/internal/testdb/withdb --secondary`, applies `schema/migrations/`, runs Go (`-p 1 -tags integration`), `sdk/`, `mcp/`, `demo/`, and `e2e/` integration tests against the real instance configured by `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE`, and drops all temporary databases on exit.
- `make check-demo` — runs the M5.2 five PoC acceptance checks with real Vertex AI Gemini and real Cloud Spanner inside a temporary database via `withdb`.
- `make smoke-deployed` — runs the deployed smoke tests (`test_deployed_smoke.py` and `test_deployed_m7_m8.py`) against live Cloud Run services, worker pools, guard job, MCP server, and Spanner databases without starting local binaries or creating/dropping databases.

## Rules

- Preserve all invariants in [docs/invariants.md](docs/invariants.md); never weaken a check to make a test pass.
- `schema/` is the only contract shared between Go and Python (D4). Any schema change must update [schema/README.md](schema/README.md) and both sides in the same commit.
- Never answer items in [docs/open-questions.md](docs/open-questions.md) yourself; ask the owner, then move answered items to [docs/decisions.md](docs/decisions.md).
- When you learn something new about Cloud Spanner, record it in [docs/spanner-notes.md](docs/spanner-notes.md) and say how it was checked (real instance or public docs).
- Tests run on a real Cloud Spanner instance; there is no emulator (D5). Create a temporary database per run, drop it afterwards even if the run fails, and never touch a database your run didn't create.
- Never commit project IDs, instance names, credentials, or internal URLs (private doc links, internal package proxies). The repo is public.
- Ask the owner before creating any billable Google Cloud resource. Temporary databases inside the approved test instance don't need asking.

## Definition of Done

A task is done when:

1. Its `Done when` condition in `tasks/` holds.
2. Tests exist and explicitly name the invariant IDs (I1–I13) they cover, with [docs/invariants.md](docs/invariants.md) updated.
3. `make check` and `make check-integration` pass cleanly.
4. The task's checkbox in `tasks/` is ticked in the same commit.
5. Changes are committed on `main` and pushed.
