# M8 — Agent Ecosystem, Packaging, and Enterprise Governance (Phase 3)

Enable any agent framework or service language to plug into Retcon, package declarative multi-database deployment for customer GCP environments, and add enterprise compliance controls for regulated industries such as banking.

- [ ] **M8.1 Retcon Spanner MCP server**
  - **Needs:** M6.4, M7.1
  - **Files:** `mcp/`, `sdk/`, `docs/contracts.md`
  - **Scope:** Expose the Retcon SDK as a standard Model Context Protocol (MCP) server pointed at any attached Spanner database. Auto-generate typed read, query, filtered aggregate, vector search, write, handoff, and escrowed action tools from `INFORMATION_SCHEMA` and `retcon.TablePolicies`, enforcing single-snapshot reads, I1/I2 commit gating, I3 think-outside-txn, I10 ID-only lineage, and I11 aggregate limits for any MCP-compatible agent framework (ADK, LangGraph, CrewAI, or non-Python agents).
  - **Done when:** Integration tests drive multi-turn agent reads, writes, and escrowed actions through the MCP server against a real Spanner database and verify causal lineage, commit-gate rejection under containment (I1, I2, I3, I10, I11), and surgical undo.

- [ ] **M8.2 Declarative `retcon.yaml` manifest and reusable Terraform deployment module**
  - **Needs:** M6.4, M7.1, M7.3
  - **Files:** `infra/terraform/`, `controlplane/cmd/retcon/`, `infra/README.md`
  - **Scope:** Define a declarative `retcon.yaml` configuration schema (target Spanner databases, managed tables, undo policies, escrow sink routes, trusted legacy tags, PII masking rules) applied via `retcon apply`, paired with a reusable Terraform module deploying versioned container images for the coordinator, IAP dashboard, dispatcher, detector, and BigQuery archive with VPC-SC / Private Service Connect support.
  - **Done when:** `terraform validate` passes, `retcon apply --dry-run` diffs declarative config cleanly against Spanner metadata tables, and [infra/README.md](../infra/README.md) documents customer onboarding end-to-end.

- [ ] **M8.3 Multi-database control plane and dashboard switcher**
  - **Needs:** M6.1, M8.2
  - **Files:** `controlplane/cmd/coordinator/`, `controlplane/internal/api/`, `controlplane/internal/dashboard/`, `dashboard/`
  - **Scope:** Allow a single coordinator and operator dashboard deployment to manage multiple registered customer Spanner databases (e.g., `retail-orders`, `banking-ledger`, across `dev`/`staging`/`prod`) via a database registry and UI database selector, isolating Spanner client pools and IAM boundaries per database.
  - **Done when:** Integration tests verify coordinator and dashboard endpoints route cleanly across at least two independent Spanner databases with strict isolation and zero cross-database leakage (I6, I12).

- [ ] **M8.4 Enterprise governance: PII masking and four-eyes approval (RBAC)**
  - **Needs:** M7.1, M8.2
  - **Files:** `schema/`, `controlplane/internal/resolve/`, `controlplane/internal/drift/`, `controlplane/internal/dashboard/`, `dashboard/`
  - **Scope:** Add compliance controls for regulated banking and enterprise environments:
    - Column-level sensitivity annotations (`mask`, `hash`, `omit`) enforced in dashboard row/diff views, `ReviewItems` snapshots, and BigQuery audit exports so sensitive PII/PAN/SSN columns are redacted for unprivileged operators.
    - Role-based IAP operator authorization (*Viewer*, *Responder* for containment, *Approver* for resolution) plus configurable dual-control ("four-eyes") approval requiring two distinct verified operator emails before executing `resolve` or `restore_base` on `REVIEW_ALWAYS` / high-risk tables.
  - **Done when:** Unit and integration tests verify PII redaction across API, review, and archive outputs and confirm single-operator approval is rejected while two distinct verified operators succeed on four-eyes-protected items.

- [ ] **M8.5 Multi-language SDK / data-plane sidecar and PostgreSQL dialect**
  - **Needs:** M6.4
  - **Files:** `controlplane/`, `docs/contracts.md`, `docs/spanner-notes.md`
  - **Scope:** Extend Retcon beyond Python and GoogleSQL:
    - Provide a native Go SDK or lightweight HTTP/gRPC data-plane sidecar so Java, Go, and TypeScript enterprise services and agents can join the same causal graph (`Kind='AGENT'` or `Kind='SERVICE'`).
    - Abstract dialect-specific DDL and catalog queries to support Cloud Spanner PostgreSQL-dialect databases once Spanner feature parity (queues, property graph, change streams) is verified on a real PostgreSQL-dialect instance and recorded in [spanner-notes.md](../docs/spanner-notes.md).
  - **Done when:** Non-Python clients satisfy the shared lineage and commit-gate contract (I1, I2, I10) against the shared Spanner schema, and PostgreSQL-dialect support and limits are verified and documented.
