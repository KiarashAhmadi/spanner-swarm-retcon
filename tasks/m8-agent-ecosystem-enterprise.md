# M8 — Agent Ecosystem, Packaging, and Multi-Database Operations (Phase 3)

M8 introduced the [MCP server](../mcp/README.md), declarative deployment and multi-database operations. The coordinator can serve multiple databases, but each MCP endpoint targets one. Use the [current manifest](../infra/retcon.example.yaml): M11–M12 removed escrow and drift configuration, and M13 made the Python engine private to MCP.

- [x] **M8.1 Retcon Spanner MCP server**
  - **Needs:** M6.4, M7.1
  - **Files:** `mcp/`, `sdk/`, `e2e/`, `Makefile`, `docs/contracts.md`
  - **Scope:** Expose the Retcon SDK as a standard Model Context Protocol (MCP) server pointed at any attached Spanner database. Auto-generate typed read, query, filtered aggregate, vector search, write, handoff, and escrowed action tools from `INFORMATION_SCHEMA` and `retcon.TablePolicies`, enforcing single-snapshot reads, I1/I2 commit gating, I3 think-outside-txn, I10 ID-only lineage, and I11 aggregate limits for any MCP-compatible agent framework (ADK, LangGraph, CrewAI, or non-Python agents).
  - **Done when:** Integration tests drive multi-turn agent reads, writes, and escrowed actions through the MCP server against a real Spanner database and verify causal lineage, commit-gate rejection under containment (I1, I2, I3, I10, I11), and surgical undo.

- [x] **M8.2 Declarative `retcon.yaml` manifest and reusable Terraform deployment module**
  - **Needs:** M6.4, M7.1, M7.3
  - **Files:** `infra/terraform/`, `controlplane/internal/config/`, `controlplane/cmd/retcon/`, `infra/deploy.sh`, `infra/teardown.sh`, `infra/build-images.sh`, `Makefile`, `infra/README.md`
  - **Scope:** Define a declarative `retcon.yaml` configuration schema (target Spanner databases, managed tables, undo policies, escrow sink routes, trusted legacy tags) applied via `retcon apply`, paired with a reusable Terraform module deploying versioned container images for the coordinator, IAP dashboard, dispatcher, and detector with VPC-SC / Private Service Connect support.
  - **Done when:** `terraform validate` passes, `retcon apply --dry-run` diffs declarative config cleanly against Spanner metadata tables, [infra/README.md](../infra/README.md) documents customer onboarding end-to-end, and the module applies cleanly to the project and a second plan is empty.

- [x] **M8.3 Multi-database control plane and dashboard switcher**
  - **Needs:** M6.1, M8.2
  - **Files:** `controlplane/internal/registry/`, `controlplane/cmd/coordinator/`, `controlplane/internal/api/`, `controlplane/internal/dashboard/`, `controlplane/internal/testdb/withdb/`, `dashboard/`, `infra/`
  - **Scope:** Allow a single coordinator and operator dashboard deployment to manage multiple registered customer Spanner databases (e.g., `retail-orders`, `brownfield-db`, across `dev`/`staging`/`prod`) via a database registry and UI database selector, isolating Spanner client pools and IAM boundaries per database.
  - **Done when:** Integration tests verify coordinator and dashboard endpoints route cleanly across at least two independent Spanner databases with strict isolation and zero cross-database leakage (I6, I12).
