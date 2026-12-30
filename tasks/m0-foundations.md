# M0 — Foundations

M0.0–M0.2 established the shared [Spanner schema](../schema/README.md) and real-instance test harness. Fresh installs no longer create a Change Stream (M12), and the Python engine tests now run under [MCP](../mcp/README.md) rather than `sdk/` (M13).

- [x] **M0.0 Cloud Spanner test instance**
  - **Needs:** Q6 ([resolved decisions](../docs/decisions.md))
  - **Files:** `infra/`
  - **Scope:** Create the instance the owner approved and document how to create and delete it, with project and instance taken from `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE`.
  - **Done when:** A temporary database can be created and dropped on it, it accepts a test `CREATE QUEUE`, and [infra/README.md](../infra/README.md) has the create and delete commands.

- [x] **M0.1 Schema**
  - **Needs:** M0.0, Q2 ([resolved decisions](../docs/decisions.md))
  - **Files:** `schema/`, `controlplane/internal/store/`, `controlplane/internal/migrate/`, `controlplane/cmd/migrate/`
  - **Scope:** Author DDL migrations for lineage tables (including a column on each step row for the timestamp of the snapshot it read per D6), quarantine state, business-table tracking columns (D2), Spanner queues, property graph, change stream, and `version_retention_period='7d'`, plus shared row-key test vectors, `internal/store`, and `internal/migrate` / `cmd/migrate`.
  - **Done when:** Migrations apply cleanly to a new database on the test instance and [schema/README.md](../schema/README.md) describes every schema object.

- [x] **M0.2 Integration test setup in Go and Python**
  - **Needs:** M0.1
  - **Files:** `controlplane/internal/testdb/`, `sdk/tests/conftest.py`, `Makefile`
  - **Scope:** Create one temporary database per test run with `schema/migrations/` applied and drop it at the end even on failure; read `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE` and fail with a clear message if either is missing; keep these tests out of `make check` (Go build tag `integration`, pytest marker `integration`); add `make check-integration`.
  - **Done when:** One Go test and one Python test each write and read a row on the real instance, no temporary database is left behind, and `make check` still passes with no cloud access.

## Deferred past MVP: don't start

- [ ] **M0.3 CI workflow**
  - **Needs:** M0.2, owner approval to give CI access to the Google Cloud project
  - **Files:** `.github/workflows/`
  - **Scope:** Run `make check` on every push and pull request; run `make check-integration` only on `main` or by manual trigger, using Workload Identity Federation (no stored keys), never on pull requests from forks because the repo is public.
  - **Done when:** The workflow runs both targets cleanly under those triggers and passes on GitHub Actions once Workload Identity Federation is enabled.
