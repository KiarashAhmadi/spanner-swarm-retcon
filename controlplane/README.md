# Retcon Control Plane

Go control plane for Retcon: multi-database recovery coordinator, multi-sink escrow & compensation dispatcher, coexistence-aware Change Stream drift detector, SQL guardrail evaluator, onboarding & declarative `retcon` CLI, and Spanner DDL migration tool (see [docs/contracts.md](../docs/contracts.md) §6–§11).

All persistent state lives in Cloud Spanner (`I8`), and the control plane shares only the Spanner schema and golden vectors in `schema/` with the Python SDK (`D4`). Business tables, columns, primary keys, referential topology, and recovery policies are discovered dynamically from `INFORMATION_SCHEMA` and `retcon.*` metadata tables.

## Binaries (`cmd/`)

| Binary | Role | Key flags / env vars |
| :--- | :--- | :--- |
| `cmd/coordinator` | Stateless multi-database HTTP service executing live containment, dry-run preview, policy-driven surgical undo, human review resolution, healing replay, guardrail triggers (`/v1/triggers`), action approvals (`/v1/actions/{id}/approval`), startup/periodic resume, and read-only governance/dashboard endpoints (`/v1/*`, `/v1/databases`, `/v1/db/{id}/*`). | `PORT` (default `8080`), `RETCON_REGISTRY` or `RETCON_REGISTRY_FILE` (optional JSON DB registry; defaults to single-DB env vars) |
| `cmd/dispatcher` | Per-database worker polling `retcon_ActionQueue` via `RECEIVE_retcon_ActionQueue`, gating dispatch on clean source lineage, live `HoldRules`, and approval (`I9`), routing per `ActionType` to Pub/Sub, HTTP (none/OIDC/Secret Manager), Cloud Workflows, or the default flag sink, recovering stuck `SENDING` actions (`D10`), and running an exclusive-claim, at-least-once compensation sweeper (`<ActionId>:compensation`, `D23`). | `-sink` (`log`\|`http`), `-sink-url`, `-receive-duration`, `-stuck-threshold`, `-sweep-interval` (or `RETCON_DISPATCHER_*` env vars) |
| `cmd/detector` | Per-database worker consuming `RetconChanges`, checkpointing `retcon.StreamPartitions`, classifying untracked writes via `retcon.DriftRules` (`transaction_tag`), recording `retcon.DriftEvents` and `retcon.Alerts` (`QUARANTINED_ROW_MUTATED_EXTERNALLY`), publishing quarantine transitions to Pub/Sub, and posting alert webhooks. | `-stream`, `-heartbeat-ms`, `-start-ts`, `-notify-topic`, `-alert-webhook` |
| `cmd/guard` | Per-database SQL invariant rule evaluator reading enabled `retcon.GuardRules` in read-only transactions and posting deduplicated `contain` or `preview` triggers to the coordinator (`/v1/triggers` or `/v1/db/{id}/triggers`) with OIDC auth and Slack/PagerDuty/webhook alerting. | `-once`, `RETCON_COORDINATOR_URL`, optional `RETCON_DATABASE_ID`, `RETCON_COORDINATOR_AUTH`, `RETCON_ALERT_CHANNEL_*` |
| `cmd/retcon` | Self-contained CLI (embeds `0001_retcon_core.sql`) for brownfield onboarding (`inspect`, `attach`, `detach`), additive in-place schema upgrades (`upgrade`), quarantine-filtering `<Table>_Clean` views (`views`), and declarative `retcon.yaml` reconciliation (`apply`, `registry`). | `retcon <inspect\|attach\|detach\|upgrade\|views\|apply\|registry> [--dry-run\|--apply]` |
| `cmd/migrate` | Creates or drops a Spanner database and applies `schema/migrations/*.sql` (or `--dir`) in lexical order. | `migrate <create\|drop> [--project=...] [--instance=...] [--database=...] [--dir=...]` |

Single-database binaries (and `coordinator` when `RETCON_REGISTRY` / `RETCON_REGISTRY_FILE` are unset) require:

```bash
export RETCON_SPANNER_PROJECT="<gcp-project>"
export RETCON_SPANNER_INSTANCE="<spanner-instance>"
export RETCON_DATABASE="<your-app-database>"   # e.g. support-swarm
```

## Internal Packages (`internal/`)

- `store` — centralized `retcon.*` / top-level queue & stream names (`names.go`), status/policy constants, canonical `RowKey` codec (`schema/rowkey_vectors.json`, 7 PK types), dynamic multi-schema `INFORMATION_SCHEMA` catalog, policy & referential-topology discovery (`LoadCatalog`, `LoadCatalogWithTx`), and `Kind='RETCON'` step mutation builders (`D7`).
- `migrate` — SQL statement splitter (`${DATABASE}` substitution), embedded byte-for-byte copy of `schema/migrations/0001_retcon_core.sql` (`core_schema.sql`, `CoreSchemaSQL`, `EmbeddedCoreStatements`), and Spanner database create/drop/DDL-update helpers.
- `attach` — read-only database inspection (`Inspect`), pure offline-testable `AttachPlan`/`DetachPlan`/`UpgradePlan`/`ViewsPlan` planners (`BuildAttachPlan`, `BuildDetachPlan`, `BuildUpgradePlan`, `BuildCleanViewsPlan`), and transactional `UpdateDatabaseDdl` application powering `cmd/retcon`.
- `config` — strict `retcon.yaml` parser, environment interpolation, validation, metadata diffing (`TrackedTables`, `TablePolicies`, `EscrowPolicies`, `DriftRules`, `GuardRules`, `NamedQueries`), and idempotent apply planning (`retcon apply`, `retcon registry`).
- `registry` — multi-database registry loader (`RETCON_REGISTRY` / `RETCON_REGISTRY_FILE` / single-DB fallback) with per-database Spanner clients and optional IAM Credentials service-account impersonation (`D24`).
- `lineage` — concurrent hop-by-hop BFS blast-radius traversal over `retcon.RetconGraph` and row-carry `retcon.StepInputs`.
- `contain` — idempotent batched live containment, atomic queue cancellation (`I4`), and strong-read convergence loop (`I5`).
- `resolve` — pure 3-way MVCC + per-table policy planner (`MVCC_RESTORE`, `APPEND_REVERSAL` `ROW`/`ACTION` with D22 re-stamp, `DELTA_RECONCILE` with D21 additive subtraction & `CHECK` -> `CONSTRAINT_VIOLATION` review, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`) shared by dry-run preview (`I12`) and surgical resolve (`I6`, `I7`), FK/interleave-aware 3-phase topological batching and `REFERENTIAL_CONFLICT` guard (`D19`), lossless `GenericColumnValue` read/write-back, and human review resolution (`keep_current`, `restore_base`, `apply_policy`).
- `replay` — idempotent healing replay (`retcon.HandoffsByReplayOf`) re-queueing clean upstream handoffs for `RESOLVED` incidents (`D6`).
- `escrow` — `retcon_ActionQueue` receiver, claim gate with live `HoldRules` (`schema/hold_rule_vectors.json`) and approval gating (`I9`), per-`ActionType` multi-sink router (`PUBSUB`, `HTTP` none/OIDC/Secret Manager, `WORKFLOW`, `LOG`), stuck-`SENDING` crash recovery (`D10`), and exclusive-claim at-least-once compensation sweeper (`CompensationSendingAt`, `<ActionId>:compensation`, `D23`).
- `drift` — Change Stream partition reader, live periodic + cache-miss catalog & `DriftRules` refresh, `transaction_tag` classification (untagged writes never match `TRUSTED`, including bare `*`), quarantine-interval alert writer (`retcon.Alerts`), Pub/Sub quarantine notifier, alert webhook sender, and `retcon.StreamPartitions` checkpointer.
- `guard` — read-only SQL rule evaluator (`retcon.GuardRules`), idempotent trigger service (`retcon.GuardTriggers`, `retcon.Alerts`, step/conversation/row locators), and Slack/PagerDuty/webhook alert delivery ([docs/guardrails.md](../docs/guardrails.md)).
- `dashboard` — lock-free strong read-only Spanner queries backing `/v1/overview`, `/v1/incidents`, `/v1/steps`, `/v1/lineage/{step_id}`, `/v1/tables/*`, `/v1/policies`, `/v1/alerts`, and `/v1/actions` (`D15`).
- `api` — HTTP router, multi-database top-level mux (`/v1/databases`, `/v1/db/{id}/*`), and JSON handlers for all coordinator endpoints.
- `testdb` & `testdb/withdb` — real-Spanner integration test harness supporting `--extra-ddl` and `--secondary` (creates and drops isolated temporary databases on exit or signal, `D5`).

## Running Locally

```bash
cd controlplane

# Inspect, upgrade, or declaratively apply Retcon config (dry-run by default)
go run ./cmd/retcon inspect --database="$RETCON_DATABASE"
go run ./cmd/retcon upgrade --database="$RETCON_DATABASE" --dry-run
go run ./cmd/retcon apply -f ../retcon.yaml --dry-run

# Run the recovery coordinator (listens on :8080)
go run ./cmd/coordinator

# Run the escrow dispatcher, drift detector, and one-shot guard
go run ./cmd/dispatcher -sink=log
go run ./cmd/detector
RETCON_COORDINATOR_URL=http://localhost:8080 go run ./cmd/guard -once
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

# Real-Spanner integration tests inside isolated temporary databases
go run ./internal/testdb/withdb --secondary --extra-ddl ./internal/testdb/testdata/generic_fixture.sql -- go test -p 1 -tags integration ./...
```

From the repository root, `make check` runs all offline checks and `make check-integration` runs Go, Python SDK, MCP, demo, and end-to-end integration tests together in temporary databases.

## Container Build

[Dockerfile](Dockerfile) builds static Linux binaries for `coordinator`, `dispatcher`, `detector`, `guard`, and `retcon` into a single `gcr.io/distroless/static-debian12:nonroot` image:

```bash
docker build -t retcon-controlplane:local ./controlplane
```

Cloud Build uses [cloudbuild.yaml](cloudbuild.yaml) with `_IMAGE` and `_IMAGE_LATEST` substitutions (invoked by [infra/build-images.sh](../infra/build-images.sh) and [infra/deploy.sh](../infra/deploy.sh)).
