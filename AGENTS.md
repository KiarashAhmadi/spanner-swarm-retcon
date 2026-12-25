# AGENTS.md

Retcon implements live, zero-stop-the-world causal recovery for AI agent swarms on Cloud Spanner: every agent turn records lineage transactionally so a poisoned causal cone can be contained, undone, and audited without stopping healthy traffic.
Status: scaffold only, nothing is implemented yet.

## Read First

1. [docs/design.md](docs/design.md) — high-level design snapshot (source of truth is the owner's Google Doc).
2. [docs/invariants.md](docs/invariants.md) — system invariants (I1–I12) that every change must preserve.
3. [tasks/README.md](tasks/README.md) and your assigned milestone file in `tasks/`.
4. Before any Spanner schema, query, queue, or change-stream work: [docs/spanner-notes.md](docs/spanner-notes.md).

## Repository Layout

- `controlplane/` — Go control plane: coordinator, escrow dispatcher, drift detector, and internal packages.
- `sdk/` — Python agent SDK (`retcon-sdk`) for snapshot reads, lineage capture, and gated commits.
- `schema/` — Cloud Spanner DDL migrations; the sole contract shared between Go and Python.
- `demo/` — E-commerce support swarm proof-of-concept workload.
- `e2e/` — Cross-component integration and demo verification tests.
- `infra/` — Cloud infrastructure provisioning (Spanner, BigQuery archive, deployment configs).
- `scripts/` — Local tooling scripts (including the Spanner emulator runner).
- `docs/` — Design snapshot, invariants, Spanner notes, decisions, and open questions.
- `tasks/` — Milestone task backlog (M0–M5) with dependencies, owned files, and done criteria.

## Commands

- `make check` — run formatting, linting, build, and tests for both Go and Python. Run before every commit.
- `make emulator` — download (if missing, SHA-256 verified) and run the Cloud Spanner emulator in the foreground.

## Rules

- Preserve all invariants in [docs/invariants.md](docs/invariants.md); never weaken a check to make a test pass.
- `schema/` is the only contract shared between Go and Python (D4). Any schema change must update [schema/README.md](schema/README.md) and both sides in the same commit.
- Never answer items in [docs/open-questions.md](docs/open-questions.md) yourself; ask the owner, then move answered items to [docs/decisions.md](docs/decisions.md).
- When you discover new Cloud Spanner or emulator behavior, record it in [docs/spanner-notes.md](docs/spanner-notes.md) and state how it was checked.
- Ask the owner before creating any billable Google Cloud resource.
- **Do not push**: the GitHub repo is public and the owner has put pushing on hold. When pushing is later allowed, use `gh` and HTTPS remotes only — never SSH.

## Definition of Done

A task is done when:

1. Its `Done when` condition in `tasks/` holds.
2. Tests exist and explicitly name the invariant IDs (I1–I12) they cover, with [docs/invariants.md](docs/invariants.md) updated.
3. `make check` passes cleanly.
4. The task's checkbox in `tasks/` is ticked in the same commit.
5. Changes are committed locally on `main` (do not push).
