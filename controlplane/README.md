# Retcon Control Plane

Go control plane for Retcon: stateless recovery coordinator, escrow action dispatcher, Change Stream drift detector & BigQuery audit archiver, and Spanner DDL migration tool (see [docs/contracts.md](../docs/contracts.md) §6–§11).

All persistent state lives in Cloud Spanner (`I8`), and the control plane shares only the Spanner schema in `schema/` with the Python SDK (`D4`). Business tables, columns, and primary keys are discovered dynamically from `INFORMATION_SCHEMA`.

## Binaries (`cmd/`)

| Binary | Role | Key flags / env vars |
| :--- | :--- | :--- |
| `cmd/coordinator` | Stateless HTTP service executing live containment, dry-run preview, surgical MVCC undo, human review resolution, healing replay, startup/periodic resume, and read-only dashboard inspection endpoints (`/v1/*`). | `PORT` (default `8080`) |
| `cmd/dispatcher` | Worker polling `retcon_ActionQueue` via `RECEIVE_retcon_ActionQueue`, gating dispatch on clean source lineage (`I9`), sending to the configured sink with `ActionId` as `Idempotency-Key`, and recovering stuck `SENDING` actions (`D10`). | `-sink` (`log`\|`http`), `-sink-url`, `-receive-duration`, `-stuck-threshold`, `-sweep-interval` (or `RETCON_DISPATCHER_*` env vars) |
| `cmd/detector` | Worker consuming the `RetconChanges` Spanner Change Stream, checkpointing `retcon.StreamPartitions`, flagging untracked direct writes in `retcon.DriftEvents`, and optionally streaming all records to BigQuery (`change_records` / `recovery_events`). | `-stream`, `-heartbeat-ms`, `-archive-dataset` (`RETCON_BIGQUERY_DATASET`), `-archive-location` (`RETCON_REGION`), `-ensure-archive-schema`, `-start-ts` |
| `cmd/retcon` | Self-contained onboarding CLI (embeds `0001_retcon_core.sql`) to inspect a Spanner database, attach Retcon idempotently to opted-in tables (inline `HIDDEN` columns or zero-touch sidecar), or detach cleanly. | `retcon <inspect\|attach\|detach> [--project=...] [--instance=...] [--database=...] [--dry-run\|--apply]` |
| `cmd/migrate` | Creates or drops a Spanner database and applies `schema/migrations/*.sql` in lexical order. | `migrate <create\|drop> [--project=...] [--instance=...] [--database=...] [--dir=...]` |

Every binary requires:

```bash
export RETCON_SPANNER_PROJECT="<gcp-project>"
export RETCON_SPANNER_INSTANCE="<spanner-instance>"
export RETCON_DATABASE="<your-app-database>"   # e.g. support-swarm
```

## Internal Packages (`internal/`)

- `store` — centralized `retcon.*` / top-level queue & stream names (`names.go`), status constants, canonical `RowKey` codec (`schema/rowkey_vectors.json`, 7 PK types), dynamic multi-schema `INFORMATION_SCHEMA` catalog & referential-topology discovery (`LoadCatalog`), and `Kind='RETCON'` step mutation builders (`D7`).
- `migrate` — SQL statement splitter (`${DATABASE}` substitution), embedded byte-for-byte copy of `schema/migrations/0001_retcon_core.sql` (`core_schema.sql`, `CoreSchemaSQL`, `EmbeddedCoreStatements`), and Spanner database create/drop/DDL-update helpers (`CreateDatabaseWithExtraDDL`, `CreateDatabaseRaw`, `UpdateDatabaseDDL`).
- `attach` — read-only database inspection (`Inspect`), pure offline-testable `AttachPlan`/`DetachPlan` DDL planners (`BuildAttachPlan`, `BuildDetachPlan`), transactional `UpdateDatabaseDdl` application (`ApplyAttach`, `ApplyDetach`), and human/SQL/JSON formatters powering `cmd/retcon`.
- `lineage` — concurrent hop-by-hop BFS blast-radius traversal over `retcon.RetconGraph` and row-carry `retcon.StepInputs`.
- `contain` — idempotent batched live containment, atomic queue cancellation (`I4`), and strong-read convergence loop (`I5`).
- `resolve` — pure 3-way MVCC undo planner shared by dry-run preview (`I12`) and surgical resolve (`I6`, `I7`), FK/interleave-aware 3-phase topological batching and `REFERENTIAL_CONFLICT` guard (`D19`), lossless `GenericColumnValue` read/write-back, and human review resolution.
- `replay` — idempotent healing replay (`retcon.HandoffsByReplayOf`) re-queueing clean upstream handoffs for `RESOLVED` incidents (`D6`).
- `escrow` — `retcon_ActionQueue` receiver, claim gate, `LogSink` / `HTTPSink`, and crash-recovery sweeper (`I9`, `D10`).
- `drift` — Change Stream partition reader, live periodic + cache-miss catalog refresh, `retcon.StreamPartitions` checkpointer, `retcon.RowWrites` drift reconciler, and BigQuery streaming archiver.
- `dashboard` — lock-free strong read-only Spanner queries backing `/v1/overview`, `/v1/incidents`, `/v1/steps`, `/v1/lineage/{step_id}`, and `/v1/tables/*` (`D15`).
- `api` — HTTP router and JSON handlers for coordinator mutation and read-only endpoints.
- `testdb` & `testdb/withdb` — real-Spanner integration test harness that creates a temporary database, runs a command with `RETCON_TEST_DATABASE`, and drops it on exit or signal (`D5`).

## Running Locally

```bash
cd controlplane

# Inspect and attach Retcon to an existing Spanner database (dry-run by default)
go run ./cmd/retcon inspect --database="$RETCON_DATABASE"
go run ./cmd/retcon attach --database="$RETCON_DATABASE" --all-tables --dry-run
go run ./cmd/retcon attach --database="$RETCON_DATABASE" --all-tables --apply

# Or create a fresh core-only database with schema migrations
go run ./cmd/migrate create

# Run the recovery coordinator (listens on :8080)
go run ./cmd/coordinator

# Run the escrow dispatcher (log sink by default)
go run ./cmd/dispatcher -sink=log

# Run the Change Stream drift detector (optional BigQuery archiving)
go run ./cmd/detector -archive-dataset="$RETCON_BIGQUERY_DATASET" -archive-location="$RETCON_REGION"
```

## Verification

```bash
cd controlplane

# Offline formatting, vet (including integration tag), build, and unit tests
gofmt -l .
go vet ./...
go vet -tags integration ./...
go build ./...
go test ./...

# Real-Spanner integration tests inside an isolated temporary database
go run ./internal/testdb/withdb --extra-ddl ./internal/testdb/testdata/generic_fixture.sql -- go test -p 1 -tags integration ./...
```

From the repository root, `make check` runs all offline checks and `make check-integration` runs Go, Python SDK, demo, and end-to-end integration tests together in one temporary database.

## Container Build

[Dockerfile](Dockerfile) builds static Linux binaries for `coordinator`, `dispatcher`, `detector`, and `retcon` into a single `gcr.io/distroless/static-debian12:nonroot` image:

```bash
docker build -t retcon-controlplane:local ./controlplane
```

Cloud Build uses [cloudbuild.yaml](cloudbuild.yaml) with `_IMAGE` and `_IMAGE_LATEST` substitutions (invoked by [infra/deploy.sh](../infra/deploy.sh)).
