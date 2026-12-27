# Retcon: You can't PITR a hallucination

**Why Retcon?** In storytelling, a *retcon* (short for *retroactive continuity*) revises an earlier part of the story. Retcon applies the same idea to agent swarms: it can undo an agent’s mistaken write and the changes that depended on it without rolling back unrelated work.

Retcon provides live, surgical causal recovery for AI agent swarms sharing Cloud Spanner databases. Every agent turn records what it read and wrote in the same serializable transaction as its business data, enabling sub-second live containment, atomic queue cancellation, policy-driven MVCC/reversal/reconciliation undo, multi-sink escrowed actions with compensation, legacy traffic coexistence, guardrail triggers, MCP integration, and multi-database operations without halting healthy traffic.

**Status:** Milestones **M0–M8** complete — universal brownfield attach (`INLINE` / `SIDECAR`, 7 PK types, multi-schema), per-table recovery policies, legacy traffic coexistence, multi-sink escrow with dynamic holds/approval/compensation, guardrail triggers, Retcon Spanner MCP server, declarative `retcon.yaml` + Terraform modules, and multi-database control plane with an IAP-protected operator dashboard, verified on Cloud Spanner Enterprise and Vertex AI Gemini.

![Architecture](docs/images/architecture.png)

## Layout

- `controlplane/` — Go control plane (`coordinator`, `dispatcher`, `detector`, `guard`, `retcon`, `migrate`), `Dockerfile`, and `cloudbuild.yaml`
- `dashboard/` — Standalone operator dashboard: Go IAP-verifying reverse proxy, React/Vite/TypeScript SPA (`dashboard/web/`), `Dockerfile`, and `cloudbuild.yaml`
- `sdk/` — Python agent SDK (`retcon-sdk`) for single-snapshot reads, lineage capture, dynamic escrow holds, read-only policy enforcement, and quarantine-gated commits
- `mcp/` — Python MCP server (`retcon-mcp`) exposing Retcon-tracked Spanner tables over stdio and streamable HTTP (`/mcp`, `GET /health`), plus `Dockerfile`
- `schema/` — Cloud Spanner DDL migrations (`0001_retcon_core.sql`) and shared golden vectors (`rowkey_vectors.json`, `hold_rule_vectors.json`)
- `demo/` — E-commerce support swarm proof-of-concept scenario (real Gemini on poisoned path + healthy background load)
- `e2e/` — Mid-thought race tests (M2.2), five PoC acceptance checks (M5.2), brownfield core-banking proof (M6.6), MCP recovery tests (M8.1), deployed smoke tests, and `smoke_sink/`
- `infra/` — Reusable Terraform modules (`infra/terraform/`), `retcon.example.yaml`, Spanner setup scripts, and Terraform deploy/pause/teardown wrappers
- `docs/` — High-level design, invariants (I1–I12), binding contracts, guardrails guide, Spanner notes, decisions, and open questions
- `tasks/` — Milestone task backlog (M0–M8 complete; deferred post-MVP items noted per file)

## Quick Start

Requirements: Go 1.27+, `uv`, Node.js 22+ (for dashboard frontend checks/development), and Terraform 1.10+ (for `make check-terraform` and cloud deployment). Integration, demo, and deployment commands also require a Cloud Spanner Enterprise instance (see [infra/README.md](infra/README.md)), application default credentials, and `RETCON_SPANNER_PROJECT` / `RETCON_SPANNER_INSTANCE` exported in the environment.

```bash
make check              # Offline Go, Python (sdk, demo, mcp, e2e), and dashboard lint, build, and unit tests
make check-terraform    # Format-check and validate all Terraform modules, examples, and live roots
make check-integration  # Create temp Spanner DBs (--secondary), run Go/sdk/mcp/demo/e2e integration tests, drop DBs
make check-demo         # Run the M5.2 five PoC acceptance checks (real Gemini + real Spanner) in a temp DB
make smoke-deployed     # Smoke-test a live Cloud Run + Spanner deployment (see infra/README.md)
```

To onboard databases declaratively and deploy, pause, or tear down the Terraform-managed Cloud Run control plane, MCP server, and dashboard:

```bash
(cd controlplane && go run ./cmd/retcon apply -f ../retcon.yaml --dry-run)
(cd controlplane && go run ./cmd/retcon apply -f ../retcon.yaml --apply)
./infra/deploy.sh           # Apply Terraform build root, push digest-pinned images, apply runtime root
./infra/teardown.sh --pause # Set worker_instances=0 and pause schedules
./infra/teardown.sh         # Destroy Terraform-managed runtime/build resources (leaves Spanner intact)
```

## Operator Dashboard

`dashboard/` provides a standalone operator console (**Overview**, **Incidents & recovery**, **Lineage graph**, **Steps & runs**, **Dynamic table browser**, and **Policies, Alerts & Action Approvals**) with a multi-database selector backed by the coordinator's `/v1/databases` and `/v1/db/{id}/...` routes.

In production, Terraform deploys `retcon-dashboard` on Cloud Run (`--min-instances=0`) behind native Identity-Aware Proxy (`iap_enabled = true`) with a dedicated service account holding only `roles/run.invoker` on `retcon-coordinator` (zero Spanner IAM). The Go proxy verifies `X-Goog-IAP-JWT-Assertion` on `/api/*`, stamps `flagged_by`, `resolved_by`, and `decided_by` server-side from the verified operator email on both unprefixed and `/api/db/{db}/...` routes, and refuses `/api/triggers` and `/api/db/{db}/triggers` with HTTP `403` because anomaly triggers are strictly machine-to-machine. See [dashboard/README.md](dashboard/README.md) and [infra/README.md](infra/README.md) for local development and IAP setup details.

## Documentation

- [AGENTS.md](AGENTS.md) — instructions and rules for AI agents working in this repository
- [docs/design.md](docs/design.md) — high-level design (source of truth)
- [docs/contracts.md](docs/contracts.md) — binding schema, Go package, HTTP API, Python SDK, and MCP server contracts
- [docs/invariants.md](docs/invariants.md) — system invariants (I1–I12) and test coverage map
- [docs/guardrails.md](docs/guardrails.md) — wiring Model Armor, fraud detectors, and SQL rules to `/v1/triggers`
- [controlplane/README.md](controlplane/README.md) — Go control plane binaries, packages, and local run guide
- [sdk/README.md](sdk/README.md) — Python agent SDK usage and testing guide
- [mcp/README.md](mcp/README.md) — Retcon Spanner MCP server tools, transports, and Docker usage
- [dashboard/README.md](dashboard/README.md) — IAP-protected operator dashboard architecture and local dev
- [schema/README.md](schema/README.md) — Core Spanner DDL, golden vectors, and namespace design
- [demo/README.md](demo/README.md) — PoC support swarm scenario and measured acceptance metrics
- [e2e/README.md](e2e/README.md) — Cross-component integration, brownfield, MCP, and deployed smoke tests
- [infra/README.md](infra/README.md) — Declarative onboarding (`retcon.yaml`), Terraform modules, and deployment guide
- [tasks/README.md](tasks/README.md) — milestone backlog and workflow

## License

Copyright 2026 Kiarash Ahmadi. Licensed under the [Apache License, Version 2.0](LICENSE).
