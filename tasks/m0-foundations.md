# M0 — Foundations

Added by the scaffold because both the Go control plane and the Python SDK depend on a shared Spanner schema and emulator test harness.

- [ ] **M0.1 Schema**
  - **Needs:** Q2 ([open-questions.md](../docs/open-questions.md))
  - **Files:** `schema/`
  - **Scope:** Author DDL migrations for lineage tables, quarantine state, business-table tracking columns (D2), Spanner queues, property graph, change stream, and `version_retention_period='7d'`.
  - **Done when:** Migrations apply cleanly to an empty Spanner emulator database and [schema/README.md](../schema/README.md) describes every schema object.

- [ ] **M0.2 Integration test setup in Go and Python**
  - **Needs:** M0.1
  - **Files:** `controlplane/internal/testdb/`, `sdk/tests/conftest.py`, `Makefile`
  - **Scope:** Provision a fresh emulator database per test with `schema/migrations/` applied, and wire a `make check-integration` target.
  - **Done when:** One Go integration test and one Python integration test each write and read a row through `make check-integration`.

- [ ] **M0.3 CI workflow**
  - **Needs:** M0.2, owner approval to push
  - **Files:** `.github/workflows/`
  - **Scope:** Add a GitHub Actions workflow running `make check` and `make check-integration`.
  - **Done when:** The workflow runs both targets cleanly and passes on GitHub Actions once pushing is enabled.
