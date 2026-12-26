# AGENTS.md

Retcon implements live, zero-stop-the-world causal recovery for AI agent swarms on Cloud Spanner: every agent turn records lineage transactionally so a poisoned causal cone can be contained, undone, replayed, and audited without stopping healthy traffic.
Status: MVP implemented (M0–M5 complete; deferred post-MVP tasks are M0.3, M2.4, M4.3, and M5.3); pluggable platform roadmap pending in M6–M8.

## Read First

1. [docs/design.md](docs/design.md) — high-level design snapshot (source of truth is the owner's Google Doc).
2. [docs/invariants.md](docs/invariants.md) — system invariants (I1–I12) that every change must preserve.
3. [docs/contracts.md](docs/contracts.md) — binding schema, row-key, Go package, HTTP API, Python SDK, and operational contracts.
4. [tasks/README.md](tasks/README.md) and your assigned milestone file in `tasks/`.
5. Before any Spanner schema, query, queue, or change-stream work: [docs/spanner-notes.md](docs/spanner-notes.md).

## Repository Layout

- `controlplane/` — Go control plane: coordinator, escrow dispatcher, drift detector, and internal packages.
- `dashboard/` — Standalone operator dashboard: Go IAP-verifying reverse proxy and React/Vite/TypeScript SPA (`dashboard/web/`).
- `sdk/` — Python agent SDK (`retcon-sdk`) for snapshot reads, lineage capture, and gated commits.
- `schema/` — Cloud Spanner DDL migrations; the sole contract shared between Go and Python.
- `demo/` — E-commerce support swarm proof-of-concept workload.
- `e2e/` — Cross-component integration and demo verification tests.
- `infra/` — Cloud infrastructure provisioning (Spanner, BigQuery archive, deployment configs).
- `docs/` — Design snapshot, invariants, Spanner notes, decisions, and open questions.
- `tasks/` — Milestone task backlog (M0–M5 MVP complete; M6–M8 pluggable platform roadmap) with dependencies, owned files, and done criteria.

## Commands

- `make check` — run formatting, linting, build, and offline unit tests for Go (`controlplane/`, including `go vet -tags integration ./...`, and `dashboard/`), Python across `sdk/`, `demo/`, and `e2e/`, and the dashboard frontend in `dashboard/web/` (requires `node_modules`). Run before every commit.
- `make check-integration` — creates one temporary Cloud Spanner database via `controlplane/internal/testdb/withdb`, applies `schema/migrations/`, runs Go (`-p 1 -tags integration`), `sdk/`, `demo/`, and `e2e/` integration tests against the real instance configured by `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE`, and drops the database on exit.
- `make check-demo` — runs the M5.2 five PoC acceptance checks with real Vertex AI Gemini and real Cloud Spanner inside a temporary database via `withdb`.
- `make smoke-deployed` — runs the end-to-end deployed smoke test against a live Cloud Run coordinator, worker pools, Spanner database (`RETCON_DATABASE`), and BigQuery dataset (`RETCON_BIGQUERY_DATASET`) without starting local binaries or creating/dropping databases.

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
2. Tests exist and explicitly name the invariant IDs (I1–I12) they cover, with [docs/invariants.md](docs/invariants.md) updated.
3. `make check` passes cleanly, and once M0.2 is done, `make check-integration` passes too.
4. The task's checkbox in `tasks/` is ticked in the same commit.
5. Changes are committed on `main` and pushed.
