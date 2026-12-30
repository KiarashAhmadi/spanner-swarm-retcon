# Retcon Control Plane

Go control plane for Retcon: multi-database recovery coordinator, SQL guardrail evaluator, onboarding & declarative `retcon` CLI, and Spanner DDL migration tool (see [docs/contracts.md](../docs/contracts.md) §6–§11).

All persistent state lives in Cloud Spanner (`I8`). The [MCP server](../mcp/README.md) is the sole gateway for tracked agent, import, and human turns. The control plane manages recovery separately and shares only the [Spanner schema and golden vectors](../schema/README.md) with the private Python engine (`D4`, `D38`). Business tables, columns, primary keys, referential topology, and recovery policies are discovered dynamically from `INFORMATION_SCHEMA` and `retcon.*` metadata tables.

## Binaries (`cmd/`)

| Binary | Role | Key flags / env vars |
| :--- | :--- | :--- |
| `cmd/coordinator` | Stateless multi-database HTTP service executing live containment, dry-run preview, policy-driven surgical undo, human review resolution, healing replay, guardrail triggers (`/v1/triggers`), startup and HTTP-triggered resume, and read-only governance/dashboard endpoints (`/v1/*`, `/v1/databases`, `/v1/db/{id}/*`). | `PORT` (default `8080`), `RETCON_REGISTRY` or `RETCON_REGISTRY_FILE` (optional JSON DB registry; defaults to single-DB env vars) |
| `cmd/guard` | Per-database SQL invariant rule evaluator reading enabled `retcon.GuardRules` in read-only transactions and posting deduplicated `contain` or `preview` triggers to the coordinator (`/v1/triggers` or `/v1/db/{id}/triggers`) with OIDC auth and Slack/PagerDuty/webhook alerting. | `-once`, `RETCON_COORDINATOR_URL`, optional `RETCON_DATABASE_ID`, `RETCON_COORDINATOR_AUTH`, `RETCON_ALERT_CHANNEL_*` |
| `cmd/retcon` | Self-contained CLI (embeds `0001_retcon_core.sql`) for brownfield onboarding (`inspect`, `attach`, `detach`), additive in-place schema upgrades (`upgrade`), explicit legacy action removal (`retire-actions`), quarantine-filtering `<Table>_Clean` views (`views`), and declarative `retcon.yaml` reconciliation (`apply`, `registry`). | `retcon --help`; `inspect` and `apply` support `--json`; `apply` and `registry` require `-f <manifest>`. |
| `cmd/migrate` | Creates or drops a Spanner database and applies `schema/migrations/*.sql` (or `--dir`) in lexical order. | `migrate <create\|drop> [--project=...] [--instance=...] [--database=...] [--dir=...]` |

For `guard` and the single-database coordinator (both registry variables unset), set the physical Spanner target. These values also supply defaults for `migrate` and the single-database `retcon` commands:

```bash
export RETCON_SPANNER_PROJECT="<gcp-project>"
export RETCON_SPANNER_INSTANCE="<spanner-instance>"
export RETCON_DATABASE="<your-app-database>"
```

For multiple databases, set **one** of `RETCON_REGISTRY` (JSON array) or `RETCON_REGISTRY_FILE` (path to that JSON, not YAML). `GET /v1/databases` lists the registry. Use `/v1/db/{id}/...` for a specific database; unprefixed incident and trigger routes target the first entry. `POST /v1/resume` is different: it resumes incomplete incidents across **all** entries, just as coordinator startup does. The [Terraform module](../infra/terraform/modules/retcon/services.tf) schedules that POST; a standalone process does not run a periodic timer. Before listening, startup resumes each database in registry order (never repeating databases that already succeeded) and retries only the narrow transient IAM impersonation 403 (`iam.serviceAccounts.getAccessToken` / `IAM_PERMISSION_DENIED` on `iam.googleapis.com`, wrapped as gRPC `Unauthenticated`) within a shared 180s budget (cancelable `1s`–`10s` exponential backoff with `0–25%` jitter; zero new env vars or IAM privileges; healthy startup has zero added delay and long-running recovery is not cut short by the retry deadline). All other errors fail fast, startup exits `1` (fails closed) on budget exhaustion or cancellation, retry logs omit raw error bodies and credentials, and `POST /v1/resume` does not apply this retry.

## Internal Packages (`internal/`)

- `store` — centralized `retcon.*` / top-level queue name (`names.go`), status/policy constants, canonical `RowKey` codec (`schema/rowkey_vectors.json`, 7 PK types), dynamic multi-schema `INFORMATION_SCHEMA` catalog, policy & referential-topology discovery (`LoadCatalog`, `LoadCatalogWithTx`), and `Kind='RETCON'` step mutation builders (`D7`).
- `migrate` — SQL statement splitter (`${DATABASE}` substitution), embedded byte-for-byte copy of `schema/migrations/0001_retcon_core.sql` (`core_schema.sql`, `CoreSchemaSQL`, `EmbeddedCoreStatements`), and Spanner database create/drop/DDL-update helpers.
- `attach` — read-only database inspection (`Inspect`), pure offline-testable `AttachPlan`/`DetachPlan`/`UpgradePlan`/`ViewsPlan` planners (`BuildAttachPlan`, `BuildDetachPlan`, `BuildUpgradePlan`, `BuildCleanViewsPlan`), and `UpdateDatabaseDdl` operations powering `cmd/retcon`.
- `config` — strict `retcon.yaml` parser, environment interpolation, validation, metadata diffing (`TrackedTables`, `TablePolicies`, `GuardRules`, `NamedQueries`), and idempotent apply planning (`retcon apply`, `retcon registry`).
- `registry` — multi-database registry loader (`RETCON_REGISTRY` / `RETCON_REGISTRY_FILE` / single-DB fallback) with per-database Spanner clients and optional IAM Credentials service-account impersonation (`D24`).
- `lineage` — concurrent hop-by-hop BFS blast-radius traversal over `retcon.RetconGraph` and row-carry `retcon.StepInputs`.
- `contain` — idempotent batched live containment, atomic queue cancellation (`I4`), and strong-read convergence loop (`I5`).
- `resolve` — pure 3-way MVCC + per-table policy planner (`MVCC_RESTORE`, `APPEND_REVERSAL` `ROW` with D22 re-stamp, `DELTA_RECONCILE` with D21 additive subtraction & `CHECK` -> `CONSTRAINT_VIOLATION` review, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`) shared by dry-run preview (`I12`) and surgical resolve (`I6`, `I7`), FK/interleave-aware 3-phase topological batching and `REFERENTIAL_CONFLICT` guard (`D19`), lossless `GenericColumnValue` read/write-back, and human review resolution (`keep_current`, `restore_base`, `apply_policy`).
- `replay` — idempotent healing replay (`retcon.HandoffsByReplayOf`) re-queueing clean upstream handoffs for `RESOLVED` incidents (`D6`).
- `guard` — read-only SQL rule evaluator (`retcon.GuardRules`), idempotent trigger service (`retcon.GuardTriggers`, `retcon.Alerts`, step/conversation/row locators), and Slack/PagerDuty/webhook alert delivery ([docs/guardrails.md](../docs/guardrails.md)).
- `dashboard` — lock-free strong read-only Spanner queries backing `/v1/overview`, `/v1/incidents`, `/v1/steps`, `/v1/lineage/{step_id}`, `/v1/tables/*`, `/v1/policies`, and `/v1/alerts` (`D15`).
- `api` — HTTP router, multi-database top-level mux (`/v1/databases`, `/v1/db/{id}/*`), and JSON handlers for all coordinator endpoints.
- `testdb` & `testdb/withdb` — real-Spanner integration test harness supporting `--extra-ddl` and `--secondary` (creates and drops isolated temporary databases on exit or signal, `D5`).

## Running Locally

Use Application Default Credentials and an isolated test database. For declarative setup, adapt [retcon.example.yaml](../infra/retcon.example.yaml) to your own tables and targets as `retcon.yaml` at the repository root. `apply --database` selects a **logical manifest ID** (all entries if omitted); `inspect --database` and `upgrade --database` take a **physical Spanner database name**.

```bash
cd controlplane
go run ./cmd/retcon inspect --database="$RETCON_DATABASE"
# For an already-attached database:
go run ./cmd/retcon upgrade --database="$RETCON_DATABASE" --dry-run
# For declarative onboarding or updates:
go run ./cmd/retcon apply -f ../retcon.yaml --dry-run
go run ./cmd/retcon apply -f ../retcon.yaml --dry-run --json
```

`attach`, `detach`, `upgrade`, `retire-actions`, `views`, and `apply` default to dry-run. Review the plan before replacing `--dry-run` with `--apply`. Declarative reconciliation leaves omitted metadata alone unless `--prune` is specified. `registry` only renders JSON; it does not install the schema.

Once configured, start the coordinator from `controlplane/` with `go run ./cmd/coordinator` for one database, or use the manifest for multiple databases:

```bash
registry=$(go run ./cmd/retcon registry -f ../retcon.yaml) && \
  RETCON_REGISTRY="$registry" go run ./cmd/coordinator
```

Open the [operator dashboard](../dashboard/README.md) against that coordinator. To evaluate due [guard rules](../docs/guardrails.md) from another terminal in `controlplane/`, run `RETCON_COORDINATOR_URL=http://localhost:8080 go run ./cmd/guard -once`. **This can trigger live containment.** For a registry, also set `RETCON_DATABASE_ID` to the logical ID matching the guard's physical Spanner target.

Pass `--json` to `retcon apply` (with `--dry-run` or `--apply`) for a machine-readable JSON summary on stdout without altering default text output or exit codes (`0` on success including no-op, `1` on runtime error, `2` on usage or unknown `--database` error; nonzero exits emit errors to stderr and leave stdout empty). The JSON object contains `mode` (`dry-run` or `apply`), `changed`, `applied` (always `false` on `--dry-run`), `mcp_catalog_changed` (true for any DDL or `retcon.TrackedTables`, `retcon.TablePolicies`, or `retcon.NamedQueries` change; `retcon.GuardRules`-only edits stay `false`), `mcp_catalog_digest` (16-character lowercase hex SHA-256 prefix of the canonical post-plan MCP-visible catalog, excluding guard rules; non-PK columns are tracked by name only, so out-of-band type-only `ALTER COLUMN` changes do not alter it), `ddl_count`, `metadata_change_count`, and a `databases` array carrying the same per-database fields plus `id`, `database`, and `warnings`.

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

From the repository root, `make check` runs all offline checks and `make check-integration` runs Go, MCP, demo, and end-to-end integration tests together in temporary databases.

## Container Build

[Dockerfile](Dockerfile) builds static Linux binaries for `coordinator`, `guard`, and `retcon` into a single `gcr.io/distroless/static-debian12:nonroot` image. Per the standing cloud-only policy ([D38](../docs/decisions.md)), build and push images in Google Cloud Build (no local Docker) using [infra/build-images.sh](../infra/build-images.sh), which invokes [cloudbuild.yaml](cloudbuild.yaml) with `_IMAGE` and `_IMAGE_LATEST` substitutions and publishes an immutable `@sha256:...` digest to Artifact Registry:

```bash
./infra/build-images.sh --images controlplane
```

Run the build from the repository root. It does not deploy or verify the coordinator or guard jobs. Follow the [deployment guide](../infra/README.md) to preview the pinned digests, apply the reviewed plan, and check the running services.
