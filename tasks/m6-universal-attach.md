# M6 — Universal Attach Foundation (Phase 1)

M6 added onboarding for existing and new databases, including inline and sidecar tracking. Today [attach](../controlplane/README.md) does not create or alter `RetconChanges` (M12). The [banking test](../e2e/tests/test_m6_6_brownfield_attach_e2e.py) exercises tracked access through MCP, not a standalone SDK (M13).

- [x] **M6.1 Namespace isolation (`retcon` schema) and multi-schema catalog discovery**
  - **Needs:** M0.1, M1.1, M2.1, M3.2, M4.1
  - **Files:** `schema/`, `controlplane/internal/store/`, `controlplane/internal/lineage/`, `controlplane/internal/contain/`, `controlplane/internal/resolve/`, `controlplane/internal/replay/`, `controlplane/internal/escrow/`, `controlplane/internal/drift/`, `controlplane/internal/dashboard/`, `sdk/src/retcon/`, `docs/contracts.md`, `docs/spanner-notes.md`
  - **Scope:** Isolate Retcon's core tables, queues, and `RetconGraph` inside a dedicated Spanner named schema (`retcon.*` — verifying `CREATE QUEUE` and `CREATE PROPERTY GRAPH` inside a named schema on the real instance first and recording results in [spanner-notes.md](../docs/spanner-notes.md); fall back to a reserved prefix for any object Spanner restricts). Update Go and Python catalog discovery (`LoadCatalog` / `Catalog.load`) to discover opted-in business tables across both the default schema (`''`) and customer named schemas (e.g., `retail.*`, `ledger.*`), storing canonical schema-qualified table names across lineage, quarantine, drift, resolver, and dashboard APIs. Add live catalog refresh in long-running control-plane services (such as the drift detector) so newly attached tables are picked up without restarts.
  - **Done when:** Retcon metadata lives in an isolated namespace with zero collision against customer tables named `Actions`, `Incidents`, or `Handoffs`; catalog discovery works across default and named customer schemas; `make check` and `make check-integration` pass; and [schema/README.md](../schema/README.md) and [docs/contracts.md](../docs/contracts.md) are updated.

- [x] **M6.2 Universal primary-key support (`RowKey` codec)**
  - **Needs:** M6.1
  - **Files:** `schema/rowkey_vectors.json`, `controlplane/internal/store/rowkey.go`, `controlplane/internal/store/rowkey_test.go`, `controlplane/internal/dashboard/tables.go`, `controlplane/internal/drift/record.go`, `sdk/src/retcon/rowkey.py`, `sdk/tests/test_rowkey.py`, `docs/contracts.md`
  - **Scope:** Extend canonical `RowKey` encoding and decoding across Go and Python beyond `STRING` and `INT64` to support `UUID`, `TIMESTAMP` (nanosecond RFC3339 UTC), `DATE` (ISO `YYYY-MM-DD`), `BYTES` (canonical base64), and `BOOL`. Expand `schema/rowkey_vectors.json` with shared composite-key golden vectors and update dashboard filtering and change-stream key reconstruction (`ReconstructRowKey`) for every supported PK type.
  - **Done when:** Go and Python pass identical golden vectors for all supported PK types, and real-Spanner integration tests verify SDK read/commit, containment, MVCC undo, drift detection, and dashboard browsing on tables with `UUID`, `TIMESTAMP`, `DATE`, and `BYTES` composite primary keys.

- [x] **M6.3 Foreign-key and interleave-aware topological undo ordering**
  - **Needs:** M6.2
  - **Files:** `controlplane/internal/store/catalog.go`, `controlplane/internal/resolve/`, `docs/contracts.md`
  - **Scope:** Extend `LoadCatalog` to discover `INTERLEAVE IN PARENT` hierarchies (`INFORMATION_SCHEMA.TABLES.PARENT_TABLE_NAME`, `ON_DELETE_ACTION`) and `FOREIGN KEY` dependencies (`INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS` / `KEY_COLUMN_USAGE`). Update the resolve planner and batch executor to topologically sort undo mutations—deleting child/referencing rows before parent/referenced rows and re-inserting parent/referenced rows before children—and group tightly coupled parent/child undos in the same transaction when required by referential constraints, preserving I6, I7, I8, and I12.
  - **Done when:** Unit and real-Spanner integration tests naming I6, I7, I8, and I12 verify surgical undo of poisoned inserts, updates, and deletes across interleaved parent-child tables and foreign-key hierarchies without constraint violations or unintended cascades.

- [x] **M6.4 `retcon inspect`, `retcon attach`, and `retcon detach` onboarding CLI**
  - **Needs:** M6.1, M6.2, M6.3
  - **Files:** `controlplane/internal/migrate/`, `controlplane/cmd/retcon/`, `schema/`, `docs/spanner-notes.md`
  - **Scope:** Build an onboarding CLI for both existing (brownfield) and new (greenfield) Cloud Spanner databases:
    1. `retcon inspect` audits a target database and reports Spanner edition readiness (Queues/Graph), `version_retention_period`, dialect, naming collisions, PK types, and interleave/FK topology.
    2. `retcon attach --tables ... [--dry-run | --apply]` generates idempotent `UpdateDatabaseDdl` statements (directly applicable or exportable as auditable SQL for DBA Flyway/Liquibase/Terraform pipelines): creates the `retcon` namespace, configures `version_retention_period`, adds nullable tracking columns (`RetconStepId`, `RetconCommitTs` — verifying Spanner `HIDDEN` column behavior on the real instance so legacy `SELECT *` queries stay unaffected) to opted-in tables only, and creates/alters `RetconChanges` to watch opted-in tables plus Retcon recovery tables.
    3. `retcon detach [--dry-run | --apply]` drains queues and removes Retcon DDL objects cleanly.
  - **Done when:** Real-Spanner integration tests attach Retcon to an already-populated database via `UpdateDatabaseDdl` without recreating it or losing existing data, verify `--dry-run` emits valid DDL, and confirm non-opted-in tables remain untouched.

- [x] **M6.5 Optional zero-touch sidecar mode (`retcon.RowHeads`)**
  - **Needs:** M6.4
  - **Files:** `schema/`, `controlplane/internal/store/`, `controlplane/internal/resolve/`, `sdk/src/retcon/`, `docs/contracts.md`
  - **Scope:** For strict regulated or legacy customer tables where `ALTER TABLE` is prohibited, support an opt-in sidecar table `retcon.RowHeads(TableName, RowKey, LastStepId, LastCommitTs)` updated atomically alongside `RowWrites`. Support per-table inline tracking columns or sidecar `RowHeads` transparently across SDK reads, commit gating, and resolution without weakening I1, I2, or I7.
  - **Done when:** Integration tests naming I1, I2, I6, and I7 pass against a business table with zero Retcon tracking columns added to its DDL.

- [x] **M6.6 Multi-domain proof: core-banking schema end-to-end verification**
  - **Needs:** M6.4
  - **Files:** `e2e/`
  - **Scope:** Prove domain-agnostic pluggability by attaching Retcon to a second, unrelated domain schema—a mini core-banking database (e.g., `Accounts`, interleaved `AccountHolds`, `LedgerEntries` with `(AccountId, PostedAt TIMESTAMP, EntryId UUID)` composite PKs, foreign-key `Transfers`, and `NUMERIC` balances)—with zero domain-specific changes to `controlplane/`, `sdk/`, or `dashboard/`.
  - **Done when:** An end-to-end integration test attaches Retcon onto an already-seeded banking database and passes live containment, mid-thought commit-gate rejection, FK/interleave-safe MVCC undo, human review on overlapping healthy edits, drift detection, and read-only dashboard inspection (naming the covered I1–I12 invariants).
