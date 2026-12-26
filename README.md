# Retcon: You can't PITR a hallucination

**Why Retcon?** In storytelling, a *retcon* (short for *retroactive continuity*) revises an earlier part of the story. Retcon applies the same idea to agent swarms: it can undo an agent’s mistaken write and the changes that depended on it without rolling back unrelated work.

Retcon provides live, surgical causal recovery for AI agent swarms sharing a Cloud Spanner database. Every agent turn records what it read and wrote in the same serializable transaction as its business data, enabling sub-second live containment, atomic queue cancellation, MVCC pre-image undo, healing replay, and drift auditing without halting healthy traffic.

**Status:** MVP implemented (M0–M5 complete) with a standalone IAP-protected operator dashboard (`dashboard/`), verified on Cloud Spanner Enterprise and Vertex AI Gemini, with Cloud Run and BigQuery deployment automation ready in `infra/`. Pluggable platform roadmap pending in `M6`–`M8`.

![Architecture](docs/images/architecture.png)

## Layout

- `controlplane/` — Go control plane (`coordinator`, `dispatcher`, `detector`, `migrate`), `Dockerfile`, and `cloudbuild.yaml`
- `dashboard/` — Standalone operator dashboard: Go IAP-verifying reverse proxy, React/Vite/TypeScript SPA (`dashboard/web/`), `Dockerfile`, and `cloudbuild.yaml`
- `sdk/` — Python agent SDK (`retcon-sdk`) for single-snapshot reads, lineage capture, and quarantine-gated commits
- `schema/` — Cloud Spanner DDL migrations and shared golden row-key vectors (`rowkey_vectors.json`)
- `demo/` — E-commerce support swarm proof-of-concept scenario (real Gemini on poisoned path + healthy background load)
- `e2e/` — Mid-thought race tests (M2.2), five PoC acceptance checks (M5.2), and deployed smoke test
- `infra/` — GCP infrastructure scripts for Cloud Spanner, BigQuery audit archive, and Cloud Run deployment/pause/teardown
- `docs/` — High-level design, invariants (I1–I12), binding contracts, Spanner notes, decisions, and open questions
- `tasks/` — Milestone task backlog (M0–M5 MVP complete; M6–M8 pluggable platform roadmap)

## Quick Start

Requirements: Go 1.27+, `uv`, and Node.js 22+ (for dashboard frontend checks/development). Integration, demo, and deployment commands also require a Cloud Spanner Enterprise instance (see [infra/README.md](infra/README.md)), application default credentials, and `RETCON_SPANNER_PROJECT` / `RETCON_SPANNER_INSTANCE` exported in the environment.

```bash
make check              # Offline Go, Python, and dashboard formatting, lint, build, and unit tests
make check-integration  # Create a temp Spanner DB, run Go/Python/demo/e2e integration tests, and drop it
make check-demo         # Run the M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a temp DB
make smoke-deployed     # Smoke-test a live Cloud Run + Spanner + BigQuery deployment (see infra/README.md)
```

To deploy, pause, or tear down the Cloud Run control plane, dashboard, and BigQuery archive:

```bash
./infra/deploy.sh          # Build images via Cloud Build and deploy coordinator, IAP dashboard, worker pools, and scheduler
./infra/teardown.sh --pause # Scale worker pools to 0 and pause scheduler
./infra/teardown.sh        # Tear down deployed resources (leaves Spanner instance intact)
```

## Operator Dashboard

`dashboard/` provides a standalone five-view operator console (**Overview**, **Incidents & recovery**, **Lineage graph**, **Steps & runs**, and **Dynamic table browser**) backed by read-only Spanner endpoints on the coordinator and reusing its existing containment, resolve, review, and replay mutations (`schema/` stays untouched).

In production, `./infra/deploy.sh` deploys `retcon-dashboard` on Cloud Run (`--min-instances=0`) behind native Identity-Aware Proxy (`--iap`) with a dedicated service account holding only `roles/run.invoker` on `retcon-coordinator` (zero Spanner or BigQuery IAM). The Go proxy verifies `X-Goog-IAP-JWT-Assertion` on `/api/*` and stamps `flagged_by` and `resolved_by` server-side from the verified operator email. See [dashboard/README.md](dashboard/README.md) and [infra/README.md](infra/README.md) for local development and IAP setup details.

## Documentation

- [AGENTS.md](AGENTS.md) — instructions and rules for AI agents working in this repository
- [docs/design.md](docs/design.md) — high-level design (source of truth)
- [docs/contracts.md](docs/contracts.md) — binding schema, Go package, HTTP API, and Python SDK contracts
- [docs/invariants.md](docs/invariants.md) — system invariants (I1–I12) and test coverage map
- [controlplane/README.md](controlplane/README.md) — Go control plane binaries, packages, and local run guide
- [sdk/README.md](sdk/README.md) — Python agent SDK usage and testing guide
- [dashboard/README.md](dashboard/README.md) — IAP-protected operator dashboard architecture and local dev
- [demo/README.md](demo/README.md) — PoC support swarm scenario and measured acceptance metrics
- [infra/README.md](infra/README.md) — Cloud Spanner, BigQuery, and Cloud Run deployment guide
- [tasks/README.md](tasks/README.md) — milestone backlog and workflow

## License

Copyright 2026 Kiarash Ahmadi. Licensed under the [Apache License, Version 2.0](LICENSE).
