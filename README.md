# Retcon: You can't PITR a hallucination

Retcon provides live, surgical causal recovery for AI agent swarms sharing a Cloud Spanner database. Every agent turn records what it read and wrote in the same serializable transaction as its business data, enabling millisecond live containment, atomic queue cancellation, MVCC pre-image undo, and drift auditing without halting healthy traffic.

**Status:** Scaffold only — no project implementation yet.

![Architecture](docs/images/architecture.png)

## Layout

- `controlplane/` — Go control plane (`coordinator`, `dispatcher`, `detector`)
- `sdk/` — Python agent SDK (`retcon-sdk`)
- `schema/` — Cloud Spanner DDL migrations (shared contract between Go and Python)
- `demo/` — E-commerce support swarm proof-of-concept
- `e2e/` — End-to-end race and PoC verification tests
- `infra/` — GCP infrastructure configs (Spanner, BigQuery archive)
- `scripts/` — Local developer scripts (`emulator.sh`)
- `docs/` — Design snapshot, invariants, Spanner notes, decisions, open questions
- `tasks/` — Milestone task backlog (M0–M5)

## Quick Start

Requirements: Go 1.27+, `uv`, and Linux x86-64 for `scripts/emulator.sh`.

```bash
make check      # Run Go and Python formatting, lint, build, and tests
make emulator   # Run the Cloud Spanner emulator locally in the foreground
```

## Documentation

- [AGENTS.md](AGENTS.md) — instructions and rules for AI agents implementing this repository
- [docs/design.md](docs/design.md) — high-level design snapshot
- [tasks/README.md](tasks/README.md) — milestone backlog and workflow
