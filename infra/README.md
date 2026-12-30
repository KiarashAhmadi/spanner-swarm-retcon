# Infrastructure & Customer Onboarding

Deploy the Go control plane, dashboard and [Retcon MCP gateway](../mcp/README.md) to Cloud Run using Terraform and immutable Cloud Build images. The [Cloud Support Portal](../demo/infra/README.md) has its own database and Terraform root.

Never commit real GCP project IDs, instance names, emails, credentials, or internal URLs. Keep local settings in git-ignored `.env`, `retcon.yaml`, and `*.tfvars` files.

## Prerequisites & Environment Variables

Run commands from the repository root with Bash, `gcloud`, Terraform (`>= 1.10.0`), Go, Python 3, and `uv` (portal bootstrap and tests). Both the Cloud CLI and Application Default Credentials need access to the intended project.

**Before any cloud operation**, verify the project and instance in the private `.env` against the Terraform backend configuration and the resolved database manifest. Stop if the target is ambiguous or differs. Load the verified values (`set -a; source .env; set +a`), export `CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"`, and pass `--project="$RETCON_SPANNER_PROJECT"` to `gcloud`. Never use the CLI default to select a project. For testing, use [isolated run-owned stacks](#isolated-run-owned-verification-stacks-m132m136), not the default production or shared roots.

Example private settings:

```bash
export RETCON_SPANNER_PROJECT="<your-gcp-project>"
export RETCON_SPANNER_INSTANCE="<your-spanner-instance>"
export RETCON_REGION="europe-west1"
export RETCON_DATABASE="<your-app-database>"   # required by retcon.example.yaml and single-DB deploys
# Optional: defaults to active `gcloud config get-value account`
# export RETCON_INVOKER_EMAIL="<your-email>"
# Optional: comma-separated principals granted IAP access to retcon-dashboard
# (defaults to RETCON_INVOKER_EMAIL; supports user:, group:, serviceAccount:, domain: prefixes)
# export RETCON_DASHBOARD_USERS="<your-email>,group:operators@example.com"
# Optional: GCS bucket for Terraform remote state (defaults to <project>-retcon-tfstate)
# export RETCON_TFSTATE_BUCKET="<your-gcp-project>-retcon-tfstate"
# Optional: JSON object binding IAM members (serviceAccount:<email> or user:<email>) to
# retcon-mcp agent ID patterns and allowed step kinds (default: {}, kinds default to ["AGENT"])
# export RETCON_MCP_AGENT_BINDINGS='{"serviceAccount:agent@<your-gcp-project>.iam.gserviceaccount.com":{"agents":["support-*"],"kinds":["AGENT"]}}'
```

## Step 1: Cloud Spanner Enterprise Instance

Retcon requires a Cloud Spanner **Enterprise** edition instance (for Spanner Queues and Spanner Graph). Retcon's Terraform modules never create, drop, or alter Spanner instances or databases.

> **Quota note:** At 200 processing units, Cloud Spanner permits up to 20 queues per instance (and 20 databases). Because each attached Retcon database creates 1 top-level queue (`retcon_HandoffQueue`), up to 20 Retcon databases fit concurrently on a 200 PU instance.

```bash
./infra/spanner-create.sh     # first-time provisioning only; creates a 200 PU Enterprise instance if absent
```

## Step 2: Declarative Database Onboarding (`retcon.yaml` & `retcon apply`)

Start from [retcon.example.yaml](retcon.example.yaml), copy it to a git-ignored `retcon.yaml` at the repo root, and declare your target Spanner databases, tracked tables, per-table recovery policies (`MVCC_RESTORE`, `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`), `_Clean` views, guard SQL rules, and operator-registered named queries (`queries:`, synced to `retcon.NamedQueries` and exposed by `retcon-mcp` as `run_<name>`, D32).

The example is a single-database, application-neutral onboarding sample using required environment placeholders with no defaults (`RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, and `RETCON_DATABASE`, failing closed when unset), one placeholder table (`ExampleItems`), and commented optional `guards:` and `queries:` examples. Replace `ExampleItems` with your own tables (and use distinct logical `id` values for multi-database setups). (For the two-database runtime test fixture, see [runtime_smoke.example.yaml](../e2e/schemas/runtime_smoke.example.yaml).) Existing private `retcon.yaml` files are never overwritten. The databases and business tables must already exist. `deploy.sh` reads the registry but does **not** run `retcon apply`. Preview schema and metadata changes, review the targets and plan, then apply:

```bash
(cd controlplane && go run ./cmd/retcon apply -f ../retcon.yaml --dry-run)
(cd controlplane && go run ./cmd/retcon apply -f ../retcon.yaml --apply)
```

To upgrade an already-attached Retcon database in place with additive core-schema changes:

```bash
(cd controlplane && go run ./cmd/retcon upgrade --database="$RETCON_DATABASE" --dry-run)
(cd controlplane && go run ./cmd/retcon upgrade --database="$RETCON_DATABASE" --apply)
```

`retcon registry -f retcon.yaml` emits the resolved database list as a JSON array consumed by both the coordinator (`RETCON_REGISTRY`) and `infra/terraform/live/runtime` (`TF_VAR_databases`), keeping one source of truth.

## Step 3: Terraform Architecture (`infra/terraform/`)

All modules and roots pin `hashicorp/google` to `~> 8.12`, which natively supports `iap_enabled` on `google_cloud_run_v2_service` and `google_iap_web_cloud_run_service_iam_member`.

```text
infra/terraform/
  modules/retcon/         Reusable runtime module (for customer Terraform repos)
  modules/retcon-build/   Optional Artifact Registry repo, Cloud Build SA, staging bucket
  examples/basic/         Public ingress, minimal single-database inputs
  examples/private/       Internal ingress, Direct VPC egress, PSC Google APIs + DNS, VPC-SC
  live/build/             Root config wrapping modules/retcon-build (GCS backend prefix: retcon/build)
  live/runtime/           Root config wrapping modules/retcon + optional smoke fixtures (prefix: retcon/runtime)
```

The [separate demo roots](../demo/infra/README.md) also call `modules/retcon` directly. Neither depends on a running standalone stack or its state.

### Reusable Runtime Module (`modules/retcon`)

Deploys the full Retcon control plane from digest-pinned container images (never touches Spanner DDL):

- **`retcon-coordinator`**: Cloud Run service (`min=0`, `max=2`, `/health` probes) configured with `RETCON_REGISTRY`. Has zero direct Spanner IAM; impersonates each per-database runtime service account via the IAM Credentials API (`iamcredentials.googleapis.com`). Its `/health:8080` startup probe keeps `initial_delay_seconds = 2`, `period_seconds = 5`, and `timeout_seconds = 3` with `failure_threshold = 42` (~212s window) to cover the coordinator's 180s startup-only retry budget for IAM impersonation propagation (no new IAM privileges; healthy startup latency is unchanged).
- **`retcon-dashboard`**: IAP-protected Cloud Run service (`iap_enabled = true`, `min=0`, `max=2`, `256Mi`) serving the operator SPA and reverse-proxying `/api/*` to the coordinator with OIDC and server-side identity stamping.
- **`retcon-mcp`**: Cloud Run service (`min=0`, `max=2`) exposing the Retcon Spanner MCP server over streamable HTTP at `/mcp` (`GET /health`). Required for every tracked caller, including trusted `IMPORT` and `HUMAN` writers (D38). Supply `mcp_image` and select one registered database with `RETCON_MCP_DATABASE_ID` (defaults to the runtime's default database). The coordinator's multi-database registry does not make MCP a multi-database endpoint. Runs with `RETCON_MCP_AUTH_MODE=cloud-run` and trusts Cloud Run's IAM-validated ID token (preferring `X-Serverless-Authorization` over `Authorization`), so the module forbids `allUsers` and `allAuthenticatedUsers` in `mcp_invokers` and enforces per-principal `mcp_agent_bindings` (whose keys are automatically granted `roles/run.invoker`, with `RETCON` forbidden in `kinds`).
- **`retcon-guard-<db>` & Cloud Scheduler**: Per-database Cloud Run job (`guard -once`) and per-minute schedule, plus `retcon-coordinator-resume` invoking `POST /v1/resume`. Both obey `schedules_paused`.
- **Private networking & VPC-SC**: Supports `ingress` (`INGRESS_TRAFFIC_INTERNAL_ONLY` / `INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER`), Direct VPC egress (`vpc_egress`), an optional Private Service Connect endpoint for Google APIs (`vpc-sc` or `all-apis`) with a private Cloud DNS zone (`psc_google_apis`), and attachment of the project to an existing VPC Service Controls perimeter (`vpc_sc_perimeter_name`). See [examples/private/main.tf](terraform/examples/private/main.tf).

### Validating Terraform Locally

For the standalone platform use `make check-terraform-platform`: two modules, two examples, `infra/terraform/live/build` and `infra/terraform/live/runtime`. `make check-terraform-demo` checks the two independent demo roots (`swarm-smoke` and `support-portal`) with the reusable Retcon module present. The full `make check-terraform` runs both sets in order. A missing required root fails the gate.

The targets run recursive `terraform fmt -check`, then `terraform init -backend=false` and `terraform validate` using a fresh temporary `TF_DATA_DIR` per root. Each temporary directory is cleaned up without reusing or overwriting existing `.terraform/` backend pointers. Provider downloads may require network access. Validation does not authorize an apply or verify a running deployment.

For offline wrapper checks use `make check-deploy-platform`, or `make check-deploy` for both trees. The [disposable checkout proof](../e2e/README.md#offline-checks) in `make check-repo` stages images and records a simulated preview only. Run `make check-integration-platform` against real temporary Spanner databases after project verification, and follow the isolated deployment procedure for live Cloud Run checks.

## Step 4: Building Images & Deploying (`deploy.sh` / `teardown.sh`)

> **Standing cloud-only policy ([D38](../docs/decisions.md)):** Do not use local Docker (neither as a prerequisite nor as a fallback). Build the three core images in Google Cloud Build via `infra/build-images.sh`, publish them to Artifact Registry, and verify deployments only against live Cloud Run revisions pinned to immutable `@sha256:...` digests. Always source your private `.env` and verify the target GCP project before provisioning, passing `--project="$RETCON_SPANNER_PROJECT"` and exporting `CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"` (never rely on an arbitrary ambient/default `gcloud` project; stop on mismatch or ambiguity; other projects remain out of scope). Mandatory non-container checks (`make check`, `make check-terraform`, `make check-integration`) still run without local containers and do not substitute for deployed verification.

For verification, use the [isolated runtime procedure](#isolated-run-owned-verification-stacks-m132m136), not the default targets below. On an isolated stack `--reserve-ownership` starts a **full deployment**, not a preview or a standalone reservation.

The default full runtime deployment uses two Terraform roots separated by `infra/build-images.sh`. A non-default `RETCON_TFSTATE_PREFIX` instead checks existing shared infrastructure and skips steps 2–3:

1. Validate configuration and resolve the database registry (`--config` / `RETCON_CONFIG` is resolved relative to the caller's working directory before changing directories, so invalid manifests fail before any paid work).
2. Ensure the versioned GCS Terraform state bucket (`<project>-retcon-tfstate`, passed via `-backend-config` so no bucket name is committed) and the IAP service identity.
3. Guard-apply `infra/terraform/live/build` to provision Artifact Registry, the build staging bucket, and `retcon-build`.
4. Build and push digest-pinned images (`controlplane`, `dashboard`, `mcp`) via `./infra/build-images.sh` (bounded parallel submissions, default concurrency `2`, tunable via `--concurrency <n>` or `RETCON_BUILD_CONCURRENCY`).
5. Guard-apply `infra/terraform/live/runtime` with the image digests and database registry from `retcon registry -f retcon.yaml`.

```bash
./infra/deploy.sh                        # full deployment (reads ./retcon.yaml if present)
./infra/deploy.sh --config path/to.yaml  # explicit manifest (resolved relative to caller cwd)
./infra/deploy.sh --plan-only            # read-only preview (no bucket/IAP changes, builds, or apply)
./infra/deploy.sh --incremental          # opt-in repeat image-only update against a verified baseline
./infra/deploy.sh --concurrency 1        # limit parallel Cloud Build jobs (default: 2)
```

`./infra/build-images.sh` defaults to all three core images. It rejects portal flags and image names. For the five-image deployment use the [portal build command](../demo/infra/README.md#container-images) instead.

To build just the gateway, run `./infra/build-images.sh --images mcp --env`. [deploy_inputs.py](deploy_inputs.py) stages only the MCP Dockerfile, package metadata, README and source tree from `mcp/`, with [mcp/cloudbuild.yaml](../mcp/cloudbuild.yaml) as the build configuration. The build prints the immutable image reference; it does **not** deploy it or establish an incremental baseline.

**Map build output names before previewing.** `--env` prints `CONTROLPLANE_IMAGE`, `DASHBOARD_IMAGE` and `MCP_IMAGE`; export their values as `RETCON_CONTROLPLANE_IMAGE`, `RETCON_DASHBOARD_IMAGE` and `RETCON_MCP_IMAGE` for the wrappers. A preview can fill missing values from live outputs. To deploy the reviewed digests without rebuilding, supply all three runtime digests and pass `--skip-build`. (For the five-image Cloud Support Portal, see [demo/infra/README.md](../demo/infra/README.md).)

Both `live/build` and `live/runtime` use `terraform plan -detailed-exitcode` so no-change plans skip `apply` and plan errors always fail. Before applying either root, `deploy.sh` inspects the saved Terraform plan JSON (`infra/deploy_plan.py`) and aborts without applying if any resource would be deleted or replaced unless `--allow-deletions` (or `RETCON_ALLOW_DELETIONS=true`) is set.

### Preview, Incremental Updates, and Rollback

Both stacks fingerprint exactly three shared wrapper helpers (`SHARED_WRAPPER_FILES`): `infra/deploy-common.sh` for bounded builds and Terraform operations, `infra/deploy_inputs.py` for staging and atomic baseline records, and `infra/deploy_plan.py` for principal normalization and saved-plan validation. The runtime alone fingerprints `infra/build-images.sh` and `infra/deploy.sh`. The [portal adapters](../demo/infra/README.md#container-images) supply their own inputs and rollout rules; the runtime never loads them.

- **Read-only preview (`--plan-only`):** runs before any bucket/IAP changes, build-root apply, Cloud Build submission, or bootstrap. It only initializes Terraform, reads existing state outputs, prints pending image builds, distinguishes current deployed digests from newly supplied `RETCON_*_IMAGE` overrides, and runs `terraform plan -detailed-exitcode`. Every image must be a real immutable digest (`@sha256:<64-hex>`) from either environment variables or live Terraform outputs — `placeholder` values and mutable tags are rejected. If you previously relied on `./infra/deploy.sh --plan-only` to build images, run `./infra/build-images.sh --env` explicitly first.
- **Opt-in incremental update (`--incremental`):** for repeat code-only updates against an existing, verified deployment. Keep the default full command for first installs, dependency refreshes (input equality does not prove upstream base images or unpinned packages are unchanged), and configuration changes.
  - Compares working-tree inputs, configuration hashes (raw values are never stored), and live Terraform image outputs against the git-ignored local baseline record under `.retcon/deploy-state/` (override with `RETCON_DEPLOY_STATE_DIR`). Non-image hashing is scoped per stack: shared modules, `infra/terraform/live/build`, and shared helpers invalidate both stacks, while edits under `demo/infra/` affect only the portal stack. The first `--incremental` run after changing deployment paths or inputs (such as separating platform and demo deployments under D41–D42) may refuse an older baseline; run a reviewed full deployment to establish a new baseline rather than forcing an incremental update.
  - Rejects conflicting flags (`--skip-build`, `--allow-deletions`, `--plan-only`) and stops with a reason whenever any non-image input changed (Terraform, schema/migrations, manifest, `retcon` CLI sources, wrapper scripts, IAM/MCP bindings, or extra `TF_VAR_*` overrides). It never silently escalates to a full rollout.
  - Builds only changed images (zero submissions when unchanged), then validates the saved Terraform plan JSON structurally: only expected in-place container image updates (including `coordinator`/`guard[*]` and `mcp`/`mcp-b` on smoke stacks), matching `*_image` outputs, and allowlisted read-only Cloud Run status fields marked `after_unknown` are permitted. Replacements, deletions, creations, IAM edits, moved resources, and unexpected or unknown attribute changes abort before applying. No `-target` flags or direct `gcloud run` updates are used.
  - **Paused runtime stacks:** `live/runtime` does not expose a `schedules_paused` output, so pass `RETCON_SCHEDULES_PAUSED=true` when running `--incremental` against a runtime stack deployed paused (any mismatch fails closed before applying).
- **Rollback & baseline hygiene:** keep the previous complete set of immutable `@sha256:...` digests and matching configuration. To roll back, run the full wrapper with `--skip-build` and the prior digests and review the plan:
  ```bash
  RETCON_CONTROLPLANE_IMAGE="<prev>" RETCON_DASHBOARD_IMAGE="<prev>" RETCON_MCP_IMAGE="<prev>" \
    ./infra/deploy.sh --skip-build --plan-only
  RETCON_CONTROLPLANE_IMAGE="<prev>" RETCON_DASHBOARD_IMAGE="<prev>" RETCON_MCP_IMAGE="<prev>" \
    ./infra/deploy.sh --skip-build
  ```
  (For portal rollback with all five digests, see [demo/infra/README.md](../demo/infra/README.md).) Full `--skip-build` runs never claim external digests came from local sources and automatically clear the local baseline record. Partial apply failures leave the baseline marked `pending` so `--incremental` stays blocked until a full rollout succeeds. After any manual out-of-band rollback or direct Terraform apply, discard the stale record under `.retcon/deploy-state/` (or run a full verified deploy to rebuild it).

### Pause

To pause Cloud Scheduler jobs while keeping coordinator, dashboard, MCP, images, databases, and IAM intact:

```bash
./infra/teardown.sh --pause
```

This applies `schedules_paused = true` on `live/runtime`. Re-run the matching full deployment to resume. For isolated stacks provide the original `--config` and environment, preview with `--pause --plan-only`, and review the scheduler-only changes. The wrapper checks the saved plan against the active ownership record before applying it.

### Full Teardown

**Do not use global teardown for verification.** By default `./infra/teardown.sh` destroys both `live/runtime` and `live/build`, including shared build infrastructure. For isolated destruction `--runtime-only` is mandatory. Preview with `--runtime-only --plan-only` and the original configuration. The isolated wrapper validates a saved destroy plan and requests confirmation unless `--yes` is set. Do not suppress review. `--delete-database` targets **only** `RETCON_DATABASE` and requires the matching instance and physical database in the ownership record. It does not clean up a second database. Follow the [reviewed cleanup procedure](#isolated-run-owned-verification-stacks-m132m136).

## Cloud Support Portal

The interactive all-Gemini Cloud Support Portal (D33, D41–D42) is owned under `demo/infra/`, with its own [build command](../demo/infra/build-images.sh), Terraform root (`demo/infra/terraform/live/support-portal`, wrapping `infra/terraform/modules/retcon` directly without deploying `live/runtime` first), deployment wrappers (`demo/infra/portal-deploy.sh` and `demo/infra/portal-teardown.sh`, also exposed as `make portal-deploy` and `make portal-pause`, with no forwarding scripts under `infra/`), and manifest (`demo/infra/support-portal.example.yaml`). See [demo/infra/README.md](../demo/infra/README.md) for portal-specific commands, dependencies, access, rollout sequence, pause/resume, and teardown.

## Migrating from a Legacy Script-Deployed Stack

Stacks created by the pre-Terraform `gcloud` `deploy.sh` (which used single `retcon-runtime`, `retcon-detector`, and `retcon-dispatcher` names) can be migrated to Terraform cleanly without touching Spanner data:

1. Upgrade your existing Spanner database in place with `retcon upgrade --dry-run` then `--apply` while the old stack is still up.
2. Confirm no actions are `PENDING`/`SENDING` and no incidents are `FLAGGED`/`CONTAINING`/`RESOLVING`.
3. Remove the legacy Cloud Run, Scheduler, Artifact Registry, build bucket, and service account resources (leaving Spanner databases intact):
   ```bash
   ./infra/teardown-legacy.sh --yes
   ```
4. Recreate the stack with Terraform:
   ```bash
   ./infra/deploy.sh
   ```

## Removing external actions (M11 cutover runbook)

Milestone M11 retires external actions, escrow policies, dynamic hold rules, approval gating, compensation delivery, `APPEND_REVERSAL` `mode: "ACTION"`, and the Dispatcher ([D34, D35](../docs/decisions.md)). Retcon recovers agent state in Cloud Spanner only; applications own external business effects, delivery, deduplication, and compensation.

> **Coordinated breaking change:** Do not perform a rolling deployment or run an intermediate M11 commit against a database that is still processing external actions. No step in this runbook authorizes an implicit send, retry, cancellation, or destruction of historical records.

### Fresh installs vs. upgrades

- **Fresh installs (M11.5+):** `0001_retcon_core.sql` contains no action tables, indexes, queue, graph labels, or change-stream entries for `retcon.Actions`. Skip the upgrade procedure below and follow Steps 1–4 directly.
- **Historical demo cutover (D35):** The M11 decision called for rebuilding disposable demo stacks from scratch while retaining the instance and state bucket. It does not authorize tearing down existing stacks or shared infrastructure for current verification.
- **Existing production/upgraded databases:** Follow the full in-place cutover procedure below on each attached database **before** switching workloads to M11 images.

### In-place cutover procedure

1. **Freeze configuration and stop action producers.**
   - Pause or drain every agent workload, `retcon-mcp` client, and legacy pre-M13 direct Python caller that can call `request_action` or `turn.action()`.
   - Prevent incompatible clients from creating new staged actions during cutover (do not deploy M11 and pre-M11 `retcon-mcp` replicas concurrently against the same database).
   - Migrate any `APPEND_REVERSAL` table policy with `mode: "ACTION"` to `mode: "ROW"` or another recovery policy (`REVIEW_ALWAYS`, `MVCC_RESTORE`, etc.) via `retcon apply` (using the pre-M11 CLI) before switching versions.
   - Wait for any active incidents in `FLAGGED`, `CONTAINING`, or `RESOLVING` to reach `CONTAINED`, `REVIEW`, or `RESOLVED` on the pre-M11 coordinator.
2. **Inventory outstanding work (stop/go checks).**
   - Run all seven read-only checks below against each target database (or run `retcon retire-actions` in default dry-run mode). Cutover is **BLOCKED** unless every check returns zero rows/count (or every unresolvable action is explicitly reconciled and acknowledged in Step 3).

| # | Check | Verifiable Spanner SQL (must return `0` / empty) | How it clears |
| :--- | :--- | :--- | :--- |
| 1 | `PENDING` actions (including awaiting approval) | `SELECT COUNT(*) AS n, COUNTIF(ApprovalStatus = 'REQUIRED') AS awaiting_approval FROM retcon.Actions WHERE Status = 'PENDING'` | Dispatched, rejected, or cancelled on the pre-M11 version (or explicitly acknowledged in Step 3). |
| 2 | `SENDING` actions (uncertain delivery) | `SELECT ActionId, ActionType, StepId, SendingAt FROM retcon.Actions WHERE Status = 'SENDING' ORDER BY SendingAt` | Old dispatcher confirms `SENT`, or reconcile delivery status with the application owner and acknowledge. |
| 3 | Uncompensated `SENT` actions | `SELECT ActionId, ActionType, StepId, IncidentId, SentAt, CompensationStatus FROM retcon.Actions WHERE Status = 'COMPENSATION_REQUIRED' AND SentAt IS NOT NULL AND CompensationSentAt IS NULL ORDER BY SentAt` | Old dispatcher delivers compensation (`CompensationSentAt IS NOT NULL`), or reconcile with the application owner and acknowledge. |
| 4 | Queued messages in `retcon_ActionQueue` | `SELECT COUNT(*) AS n FROM retcon_ActionQueue` | Empty, or every remaining message belongs to an action explicitly acknowledged in Step 3. |
| 5 | Open, unexpired MCP turns containing staged actions | `SELECT TurnId, Principal, AgentId, RunId, ExpiresAt FROM retcon.PendingTurns WHERE Status = 'OPEN' AND ExpiresAt > CURRENT_TIMESTAMP() AND EXISTS (SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(PARSE_JSON(State), '$.staged_ops')) AS op WHERE JSON_VALUE(op, '$.op') = 'action')` | Commit or call `abort_turn` on the pre-M11 `retcon-mcp`, or wait until `ExpiresAt` passes. |
| 6 | `APPEND_REVERSAL` policies using `mode: "ACTION"` | `SELECT TableName, Policy, ReversalConfig FROM retcon.TablePolicies WHERE Policy = 'APPEND_REVERSAL' AND UPPER(COALESCE(JSON_VALUE(ReversalConfig, '$.mode'), 'ROW')) = 'ACTION'` | Change the policy to `mode: "ROW"` or another supported policy on the pre-M11 version. |
| 7 | Active in-flight incidents | `SELECT IncidentId, Phase, FlaggedStepId, CreatedAt FROM retcon.Incidents WHERE Phase IN ('FLAGGED', 'CONTAINING', 'RESOLVING')` | Wait/resume until `CONTAINED`, `REVIEW`, or `RESOLVED` on the pre-M11 coordinator. |

   *(Note: also inspect `Status = 'COMPENSATION_REQUIRED' AND SentAt IS NULL` if any action was quarantined while `SENDING` and never confirmed sent: `SELECT ActionId, ActionType, SendingAt FROM retcon.Actions WHERE Status = 'COMPENSATION_REQUIRED' AND SentAt IS NULL`. Treat those as uncertain deliveries requiring application-owner reconciliation.)*

3. **Reconcile uncertain deliveries (no implicit mutation).**
   - For any action stuck in `SENDING`, `COMPENSATION_REQUIRED` without `CompensationSentAt`, or `PENDING` against a decommissioned sink, verify whether the downstream system received the request (using `ActionId` or `<ActionId>:compensation` as the idempotency key).
   - Record an explicit per-action acknowledgment file listing the exact outstanding `ActionId`s, who reconciled them with the application owner, and a short reconciliation note. `retcon retire-actions` verifies the acknowledgment set matches the exact outstanding blocker set and prints it to the evidence report without modifying rows in `retcon.Actions`.
4. **Stop dispatchers and re-verify.**
   - Scale all `*-dispatcher-*` worker pools to `0` instances and wait until running instances terminate.
   - Re-run all seven stop/go checks (and verify `SELECT COUNT(*) FROM retcon.Actions` has not increased since Step 1) to confirm no producer or dispatcher mutated action state while stopping.
5. **Audit retention (export before drop, D35).**
   - Because `retcon retire-actions --apply` permanently drops `retcon.Actions` and `retcon.EscrowPolicies` (and their rows), export both tables (for example via Cloud Spanner Export / Dataflow or Avro/CSV extract) and archive the acknowledgment evidence report from Step 3 if you must retain historical action audit data.
6. **Rollback point.**
   - **Before** running `retcon retire-actions --apply`, the legacy schema and tables remain intact. If deploying M11 fails or must be aborted, restore the pre-M11 container images (coordinator, MCP, dashboard, dispatcher), re-apply the pre-M11 Terraform configuration, and re-enable producers.
   - **After** `retcon retire-actions --apply` runs, the drop is irreversible; rolling back requires restoring from the Step 5 export or a Spanner backup taken before Step 7.
7. **Switch manifests, images, and infrastructure.**
   - Remove `escrow:` blocks and any `reversal.mode: ACTION` / `reversal.action_type` fields from `retcon.yaml` (and `demo/infra/support-portal.example.yaml` derivatives). M11 rejects obsolete manifests with migration guidance in both `retcon apply` and `retcon registry`.
   - Deploy the new M11 `controlplane`, `dashboard`, and `mcp` (plus `portal-backend`/`portal-web` if used) images, and review the `terraform plan` separately before applying the removal of dispatcher worker pools, `actions`/`compensations` Pub/Sub topics, publisher IAM grants, and sink/smoke-sink fixtures.
8. **Run the explicit schema transition (M11.5+).**
   - `retcon upgrade` stays strictly additive (D20) and never drops action objects; coordinator and MCP startup ignore leftover action objects. `retcon attach`, `retcon apply`, and `retcon detach` refuse to modify a database containing legacy action objects until the transition completes.
   - Preview and apply the transition explicitly:
     ```bash
     cd controlplane
     go run ./cmd/retcon retire-actions --database="$RETCON_DATABASE"          # dry-run (default)
     go run ./cmd/retcon retire-actions --database="$RETCON_DATABASE" --apply  # re-checks blockers, then drops action objects
     ```
   - On `--apply`, the command re-runs all stop/go checks, removes `retcon.Actions` from every change stream watching it, replaces `retcon.RetconGraph` without the `Action` node or `QueuedAction` edge, and drops `retcon_ActionQueue`, `retcon.ActionsByStep`, `retcon.ActionsByStatus`, `retcon.Actions`, and `retcon.EscrowPolicies`.
9. **Incompatible clients and post-cutover verification.**
   - **Old MCP turns:** If an `OPEN` `retcon.PendingTurns` row containing a staged `action` op survives past cutover (for example from a stale client or un-expired turn), M11 `retcon-mcp` rejects reads, staging, and commits on that turn with `LEGACY_ACTION_TURN` (`retryable: false`, `stop: true`) before opening any Spanner transaction, committing no partial writes and leaving the row `OPEN` until `abort_turn` or TTL expiry.
   - **Old SDK/MCP callers:** Do not run pre-M11 SDK or MCP binaries against an M11 database; once `retcon_ActionQueue` and `retcon.Actions` are dropped, any write to them fails loudly in Spanner.
   - **Removed HTTP routes:** `GET /v1/actions` and `POST /v1/actions/{id}/approval` (and `/v1/db/{id}/...`) return `404`.
   - **Stored `ACTION` policies (safety net):** If an `APPEND_REVERSAL` `mode: "ACTION"` row ever remains in `retcon.TablePolicies`, the catalog loader does not fail the database; the planner routes affected rows to human review (preserving I12) and `apply_policy` returns `409` with migration guidance.
   - **Post-checks:** Confirm `retcon inspect` reports no legacy action objects, verify `retcon.Handoffs` / `retcon_HandoffQueue` and historical lineage (`retcon.AgentSteps`, `retcon.RowWrites`, `retcon.StepInputs`, `retcon.Incidents`) remain intact, and run a recovery smoke check.

## Removing the drift detector (M12 cutover runbook)

Milestone M12 retires `retcon-detector`, external-write classification, drift reporting, external-mutation alert generation, detector webhooks, quarantine Pub/Sub notifications, and the `RetconChanges` Change Stream requirement ([D36, D37](../docs/decisions.md)). Retcon recovers tracked agent work, not arbitrary database activity: direct writes outside Retcon are not monitored asynchronously because their read dependencies cannot be reconstructed. Direct edits to quarantined rows remain protected during resolution by MVCC diffing (I7).

> **Separate stopping from cleanup — verify ownership first:** Disabling and removing the detector worker is decoupled from optional cleanup of legacy Change Streams, Pub/Sub topics, or historical drift tables. **Never assume a Change Stream or Pub/Sub topic belongs exclusively to Retcon based on its name.** Do not destroy a shared topic or drop any Change Stream or legacy table without verifying zero external subscribers and obtaining explicit owner approval.

### What disappears vs. what stays

| Area | Disappears in M12 | Stays |
| :--- | :--- | :--- |
| **Workers & runtime paths** | `retcon-detector-<db>` Cloud Run worker pools (`cmd/detector`, `internal/drift`), external-write classification, `retcon.DriftRules` reconciliation, `retcon.DriftEvents` and `retcon.StreamPartitions` writes, and `RetconChanges` watch-list management. | `retcon-coordinator`, `retcon-dashboard`, `retcon-mcp`, `retcon-guard-<db>` (`cmd/guard`), Cloud Scheduler jobs (`resume`, `guard`), quarantine visibility and commit-gate checks (I2), `<Table>_Clean` views (`retcon views`), MVCC diffing and conflict review (I7), internal handoffs (`retcon.Handoffs`, `retcon_HandoffQueue`), healing replay (D6), and `Kind = 'RETCON'` steps (for audit attribution only). |
| **Alerts & notifications** | New `QUARANTINED_ROW_MUTATED_EXTERNALLY` alert generation, detector webhooks (`-alert-webhook`, `RETCON_ALERT_WEBHOOK`, `alert_webhook_url`), and quarantine Pub/Sub notifications (`-notify-topic`, `RETCON_NOTIFY_TOPIC`, `retcon-quarantine-events`, `portal-quarantine-events`). | Shared `retcon.Alerts` storage and historical alert readability (including pre-M12 `QUARANTINED_ROW_MUTATED_EXTERNALLY` rows), Guard SQL rules (`retcon.GuardRules`), external machine-to-machine triggers (`POST /v1/triggers`, `retcon.GuardTriggers`), and Guard `GUARD_BREACH` alerts and Slack/PagerDuty/webhook delivery. |
| **HTTP API & dashboard** | `GET /v1/overview` (and `/v1/db/{id}/overview`) drops `total_drift_events`, `recent_drift`, and `partitions` (M12.2). The dashboard removes the drift alert panel, drift-events KPI card, and change-stream partition watermark table. | `GET /v1/alerts`, `open_alerts`, `active_quarantined_rows`, `open_reviews`, `incidents_by_phase`, `total_steps`, `quarantined_steps`, and all remaining coordinator/dashboard routes. |
| **Manifests, CLI & scripts** | `retcon.yaml` `databases[].drift` is rejected (M12.2) and `databases[].stream` is rejected (M12.4) with migration guidance. `retcon` CLI `--stream` (on `inspect`, `attach`, `detach`) is rejected (M12.4). `RETCON_WORKER_INSTANCES` (`infra/deploy.sh`) and `PORTAL_WORKER_INSTANCES` (`demo/infra/portal-deploy.sh`) are rejected if explicitly set (M12.3). | All other `retcon.yaml` sections (`tables`, `policies`, `guards`, `queries`, etc.), the [onboarding and registry commands](../controlplane/README.md), and `retcon retire-actions` (for pre-M11.5 upgrades). No `retcon retire-drift` subcommand is added, and `retcon attach` / `retcon apply` do not block on leftover drift tables or streams. |
| **Terraform inputs** | `databases[*].detector_args`, `databases[*].detector_env`, `worker_instances`, `worker_cpu`, `worker_memory`, `create_pubsub_topics`, `pubsub_topic_names`, `quarantine_events_topic`, `alert_webhook_url` (M12.3). | All other `modules/retcon` inputs. In `demo/infra/terraform/live/support-portal`, `worker_max_instances`, `worker_concurrency`, and the portal AI agent `worker` Cloud Run service are untouched. |
| **Terraform resources & IAM** | `google_cloud_run_v2_worker_pool.detector`, `google_pubsub_topic.retcon`, `google_pubsub_topic_iam_member.db_runtime_publisher`, and `live/runtime`'s `google_pubsub_subscription.smoke` / `google_pubsub_subscription_iam_member.smoke_subscribers` (M12.3). | `retcon-db-<id>` per-database service accounts and `roles/spanner.databaseUser` (still impersonated by `retcon-coordinator`), `retcon-smoke-agent`, all Cloud Run services/jobs/schedules, and private networking / VPC-SC resources. |
| **Terraform outputs** | `detector_worker_pool_names`, `pubsub_topics`, and `smoke_subscriptions` (M12.3). | All remaining `modules/retcon` and `live/runtime` outputs (including `database_service_account_emails`, `guard_job_names`, `coordinator_url`, `dashboard_url`, `mcp_url`). |
| **Schema** | Fresh installs (`0001_retcon_core.sql`, M12.4+) omit `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions`. | `retcon.Alerts`, `retcon.RetconGraph`, `version_retention_period = '7d'`, and all remaining core tables, indexes, and `retcon_HandoffQueue`. Existing drift tables and streams survive `retcon upgrade` untouched (D20). |

### Fresh installs vs. existing deployments

- **Fresh installs (M12.4+):** `0001_retcon_core.sql` contains no `RetconChanges` Change Stream and no `retcon.DriftEvents`, `retcon.DriftRules`, or `retcon.StreamPartitions` tables. `retcon attach` and `retcon apply` create no Change Streams. Skip the rollout below and follow Steps 1–4 directly.
- **Existing deployments:** Follow the ordered rollout below to stop `*-detector-*` worker pools and update manifests, API clients, images, and Terraform while leaving existing Change Streams and drift tables intact. Treat dropping legacy streams or drift tables as a separate, optional, owner-approved step.
- **Historical portal cutover (D37):** The one-time M12 decision to retire the detector, topic, IAM, stream and drift tables in the original portal deployment does not apply to verification runs. Leave existing portal resources untouched and use [isolated fixtures](#isolated-run-owned-verification-stacks-m132m136).

### Identifying subscribers and shared or custom streams

Before retiring any Pub/Sub topic or altering/dropping any Change Stream, inventory every potential consumer. **Never assume ownership from a name** such as `RetconChanges`, `retcon-quarantine-events`, `portal-quarantine-events`, or a custom name passed via `quarantine_events_topic`, `--stream`, or `databases[].stream` — Dataflow pipelines, analytics jobs, or other internal services may share them.

1. **Pub/Sub topics and subscriptions** (check both Terraform-managed topics and any custom topic configured via `quarantine_events_topic`, `-notify-topic`, or `RETCON_NOTIFY_TOPIC`):
   ```bash
   gcloud pubsub topics list-subscriptions "<topic>" --project="$RETCON_SPANNER_PROJECT"
   gcloud pubsub subscriptions describe "<subscription>" --project="$RETCON_SPANNER_PROJECT"
   gcloud pubsub topics get-iam-policy "<topic>" --project="$RETCON_SPANNER_PROJECT"
   ```
   Also inspect Cloud Monitoring Pub/Sub publish/pull metrics for unexpected clients (and verify webhook targets configured via `alert_webhook_url` / `-alert-webhook` / `RETCON_ALERT_WEBHOOK`), and confirm with the owning team that no paused or external consumer expects messages on the topic.

2. **Cloud Spanner Change Streams** (run read-only against every attached database):
   ```sql
   -- List every Change Stream and the tables it watches (regardless of stream name).
   SELECT cs.CHANGE_STREAM_NAME, cs.`ALL`, cst.TABLE_SCHEMA, cst.TABLE_NAME
   FROM INFORMATION_SCHEMA.CHANGE_STREAMS cs
   LEFT JOIN INFORMATION_SCHEMA.CHANGE_STREAM_TABLES cst
     ON cs.CHANGE_STREAM_NAME = cst.CHANGE_STREAM_NAME
   ORDER BY cs.CHANGE_STREAM_NAME, cst.TABLE_SCHEMA, cst.TABLE_NAME;

   -- List explicit column-level watches (e.g. RetconStepId / RetconCommitTs, which can block --drop-columns).
   SELECT CHANGE_STREAM_NAME, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME
   FROM INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS
   ORDER BY CHANGE_STREAM_NAME, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME;

   -- List streams checkpointed by the detector itself (when retcon.StreamPartitions exists).
   SELECT StreamName, MAX(Watermark) AS last_watermark, COUNT(*) AS partitions
   FROM retcon.StreamPartitions
   GROUP BY StreamName
   ORDER BY StreamName;
   ```
   Because Spanner metadata does not list active readers of a Change Stream, also inspect **Cloud Monitoring** (Spanner change-stream read traffic after stopping the detector), **database IAM** (`gcloud spanner databases get-iam-policy "$RETCON_DATABASE" --instance="$RETCON_SPANNER_INSTANCE" --project="$RETCON_SPANNER_PROJECT"` for principals other than `retcon-db-<id>`), and obtain **explicit owner confirmation** (a paused Dataflow job or batch consumer will not appear in live metrics).

### Ordered rollout (stop worker before retiring dependencies)

1. **Inventory subscribers and confirm ownership.** Complete the Pub/Sub, webhook, and Change Stream checks above for every attached database. Migrate any downstream consumer that relied on `retcon-quarantine-events` or `alert_webhook_url`, and record owner confirmation for every topic or stream you intend to remove.
2. **Stop `*-detector-*` worker pools first.** Stop every running detector before removing topics, publisher IAM, manifests, or streams so no worker races against disappearing dependencies.
   - On pre-M12.3 code, scale `worker_instances = 0` (for example `RETCON_WORKER_INSTANCES=0 ./infra/deploy.sh` or `PORTAL_WORKER_INSTANCES=0 ./infra/portal-deploy.sh`, or `./infra/teardown.sh --pause` / `./infra/portal-teardown.sh --pause`, using those historical pre-D41 portal wrapper paths; note that `--pause` also pauses Cloud Scheduler jobs, and on the support portal disables intake and pauses the Cloud Tasks queue).
   - Wait until every `*-detector-*` worker pool reports `0` active instances before continuing (verify via `gcloud run worker-pools describe "<pool>" --region="$RETCON_REGION" --project="$RETCON_SPANNER_PROJECT"`).
3. **Update manifests, API clients, scripts, and images.**
   - Remove `databases[].drift` (and `databases[].stream` on M12.4+) from `retcon.yaml` and any support-portal manifest derivatives.
   - Remove `--stream` from any automated `retcon inspect`, `retcon attach`, or `retcon detach` calls, and unset `RETCON_WORKER_INSTANCES` / `PORTAL_WORKER_INSTANCES` in automation (wrapper scripts fail fast when either is set starting in M12.3).
   - Update `GET /v1/overview` (and `/v1/db/{id}/overview`) callers to ignore or remove `total_drift_events`, `recent_drift`, and `partitions`. `GET /v1/alerts` and `open_alerts` are unchanged.
   - Build and deploy the new M12 `controlplane` and `dashboard` images (plus `portal-backend` / `portal-web` if used).
4. **Detach shared Pub/Sub topics and apply Terraform.**
   - In any custom Terraform root calling `modules/retcon`, remove the retired inputs and any references to removed outputs (`detector_worker_pool_names`, `pubsub_topics`, `smoke_subscriptions`).
   - If a Terraform-managed Pub/Sub topic is shared, has **any** non-Retcon subscriber, or lacks confirmed exclusive ownership, detach it from Terraform state **before** running `apply` so Terraform leaves it untouched:
     ```bash
     terraform state rm 'module.retcon.google_pubsub_topic.retcon["quarantine_events"]'
     ```
   - Generate and review `terraform plan` first (`./infra/deploy.sh --plan-only` or `./demo/infra/portal-deploy.sh --plan-only`). Verify only the expected detector worker pools, `db_runtime_publisher` IAM bindings, Retcon-exclusive Pub/Sub topics, and (when enabled) smoke subscriptions will be destroyed — and confirm `retcon-db-<id>` service accounts, `retcon-coordinator`, `retcon-dashboard`, `retcon-mcp`, and `retcon-guard-*` stay intact.
   - Apply with `--allow-deletions` (`./infra/deploy.sh --allow-deletions` or `./demo/infra/portal-deploy.sh --allow-deletions`).
5. **Run `retcon upgrade --dry-run` and verify.**
   - Run `retcon upgrade --database="$RETCON_DATABASE" --dry-run` on each attached database (and `--apply` only if additive statements are reported). Because `retcon upgrade` is strictly additive (D20), existing Change Streams, `retcon.DriftEvents`, `retcon.DriftRules`, `retcon.StreamPartitions`, and their rows survive untouched with an informational warning.
   - Confirm the dashboard loads without drift panels, `GET /v1/alerts` still returns `GUARD_BREACH` and any historical `QUARANTINED_ROW_MUTATED_EXTERNALLY` rows, and `retcon-guard-*` remains operational.
   - The detector is now retired. Leftover drift tables and streams do not block `retcon attach` or `retcon apply` and may remain indefinitely or be removed in the separate step below.

### Optional destructive cleanup (separate, owner-approved)

Execute this phase **only** after the rollout above is verified, after confirming zero non-Retcon subscribers and exclusive ownership, and with **explicit owner approval**. There is no `retcon retire-drift` CLI subcommand (D37).

1. **Optional export of historical data.** If audit retention is required, export `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions` (for example via Cloud Spanner Export / Dataflow or SQL extract) before dropping them. Optionally export historical rows matching `SELECT * FROM retcon.Alerts WHERE Kind = 'QUARANTINED_ROW_MUTATED_EXTERNALLY'` (keep `retcon.Alerts` itself — it remains active and readable for Guard and historical alerts).
2. **Alter or drop the Change Stream.** Only proceed after verifying `*-detector-*` pools are stopped and removed, and **never** run `DROP CHANGE STREAM` unless the stream is confirmed exclusively owned by Retcon.
   - If the stream is **shared** with customer tables or other consumers that only need non-`retcon` tables, narrow its watch list instead of dropping it (list only the remaining tables to keep):
     ```sql
     ALTER CHANGE STREAM <stream_name> SET FOR <remaining_table_1>, <remaining_table_2>;
     ```
   - If the stream is **exclusively owned by Retcon** and has zero remaining subscribers:
     ```sql
     DROP CHANGE STREAM <stream_name>;
     ```
3. **Drop the legacy drift tables.** Once no Change Stream watches them, apply the following DDL explicitly (e.g., via `gcloud spanner databases ddl update`):
   ```sql
   DROP TABLE retcon.DriftEvents;
   DROP TABLE retcon.DriftRules;
   DROP TABLE retcon.StreamPartitions;
   ```
4. **Effect on `retcon detach`.** `retcon detach --all` refuses and reports every Change Stream referencing any `retcon.*` table (regardless of stream name) rather than silently dropping a stream (D37); `retcon detach --drop-columns` likewise refuses when a Change Stream blocks dropping `RetconStepId` or `RetconCommitTs`. Alter or drop every blocking stream above before running `retcon detach`.

### Rollback

- **Before optional destructive cleanup (and before deleting a Retcon-exclusive Pub/Sub topic):** Legacy drift tables, historical rows, and the Change Stream remain intact. Revert to the pre-M12 `controlplane` and `dashboard` images, restore `drift:` / `stream:` in `retcon.yaml`, revert Terraform configuration (re-importing any topic detached with `terraform state rm` via `terraform import` if Terraform should manage it again), and restore `worker_instances = 1` (or re-run `./infra/deploy.sh`) to restart the detector. If the detector stayed stopped longer than the Change Stream's `retention_period`, previously checkpointed partitions will have expired and must be restarted from a newer `-start-ts`.
- **After optional destructive cleanup (or after dropping a stream or Pub/Sub topic):** Dropping a Change Stream, Pub/Sub topic, or `retcon.DriftEvents` / `retcon.DriftRules` / `retcon.StreamPartitions` table is irreversible. Recreate the Change Stream and legacy tables from pre-M12 DDL (or restore from a Cloud Spanner backup taken before cleanup and reload exported rows if needed), recreate any deleted Pub/Sub topic and subscriptions, and then revert images, manifests, and Terraform as above. A newly created Change Stream captures changes only from its creation time onward.

## Folding the SDK into MCP (M13 cutover runbook)

Milestone M13 makes `retcon-mcp` the sole tracked Cloud Spanner access gateway for all callers and folds the former Python SDK into private `retcon_mcp._internal` internals ([D38](../docs/decisions.md); full contracts in [docs/contracts.md](../docs/contracts.md#16-m13-tracked-gateway-contracts-d38)). **No Cloud Spanner schema change or data migration is required.**

> **No mixed portal writers:** Do not run pre-M13.3 (`in_transaction`-based) and M13.3+ (two-phase `portal.Meta`-based) `retcon-portal-controller` revisions concurrently against an unresolved operation.

### Fresh install

1. [Verify the project and backend](#prerequisites--environment-variables). For verification, use the existing shared build infrastructure and isolated runtime/portal state as described below.
2. Bootstrap database ownership and layered DDL (`retcon-portal-bootstrap` without `--seed` for the portal; core + workload DDL for runtime databases).
3. Register tracked tables, policies and named queries via `retcon apply` using the manifest for the intended deployment. Use the [runtime fixture](../e2e/schemas/runtime_smoke.example.yaml) for multi-database verification; [demo deployments](../demo/infra/README.md#declarative-manifests) have their own manifests.
4. Build immutable images in Cloud Build (`./demo/infra/build-images.sh --with-portal` for the portal, `./infra/build-images.sh` for a standalone runtime) and deploy `retcon-mcp` with the updated `mcp_agent_bindings` (and `PORTAL_MCP_URL` for the portal controller). Verify `mcp_catalog_revision` and exposed MCP tools/bindings before activating consumers.
5. Activate `retcon-portal-controller` and trigger controller-owned seeding (`POST /internal/seed`, permitted while `intake_enabled = false`) via the authenticated, deployment-restricted caller allowlist so seeding runs over `retcon-mcp` under the same principal as `/internal/reconcile`.
6. Verify seed completion (`seed_version` set, no unresolved `portal.Meta` seed operation). Only then flip `portal.Meta.intake_enabled = 'true'` and enable/resume the Cloud Tasks queue (refuse to enable intake on seed failure).
7. Confirm deployed Cloud Run revisions match the built `@sha256:...` digests and run the [authenticated smoke tests](../e2e/README.md#deployed-smoke-tests) on their respective stacks. Gemini runs require separate opt-in.

### Upgrade (existing deployments)

1. Capture the current complete set of pinned `@sha256:...` image digests and matching Terraform/manifest configuration for rollback.
2. Pause intake and drain active work (let in-flight portal operations and open `retcon.PendingTurns` finish or expire).
3. Stage updated `retcon.NamedQueries` (`retcon apply`) and `mcp_agent_bindings` (including the controller SA's `portal-seed`, `portal-intake`, `portal-rush-seed`, `portal-vip-seed`, and `human-*` bindings with `kinds = ["IMPORT", "HUMAN"]`) **before** activating migrated callers.
4. MCP discovers tables and named queries at startup. Roll a fresh `retcon-mcp` revision after catalog changes; verify `tools/list` and principal access (`AGENT`/`IMPORT`/`HUMAN`) before switching callers. The portal wrapper manages `mcp_catalog_revision` and atomic `catalog-refresh-*.json` markers; the runtime wrapper does not refresh the catalog automatically.
5. Review the Terraform plan (`--plan-only`, keeping deletion protections) and switch migrated callers (`portal-controller`, `portal-bootstrap`, and smoke/demo consumers) to the new digest-pinned images.
6. Verify there are no stuck pending operations in `portal.Meta`, re-enable intake, and resume Cloud Tasks queues and scheduler jobs.

### Rollback

1. Freeze new intake (and pause the Cloud Tasks queue if rolling back the portal).
2. Finish or explicitly resolve any pending `portal.Meta` operations using the **compatible** `retcon-portal-controller` / `retcon-mcp` pair (run `/internal/reconcile` or resolve any `NEEDS_INVESTIGATION` reservation; never silently drop or double-commit).
3. Drain staged `OPEN` turns in `retcon.PendingTurns`.
4. Restore the pinned prior **caller** container images **before** reverting `retcon-mcp`, `mcp_agent_bindings`, or configuration (always previewing with `--skip-build --plan-only`, then applying with `--skip-build` and `--skip-bootstrap` on the portal when keeping existing data).
5. Retain compatible `retcon.NamedQueries` metadata until no active caller invokes them. No table drops, history rewrites, or implicit resource teardown are permitted during rollback.

### Isolated run-owned verification stacks (M13.2–M13.6)

M14.4 updates this procedure for the standalone runtime. For isolated deploys, `--reserve-ownership` is required on first use.

Use **only resources created for this run** in the verified project. Keep a private inventory of reserved names, verified absences and actual creations, including partial failures. A name, state prefix or local file alone does not prove a database belongs to this run. The [demo deployments](../demo/infra/README.md) use separate state, databases and principals. Use separate shells and serialize applies.

1. **Verify the target.** Follow the [project preflight](#prerequisites--environment-variables). Confirm the state bucket and existing Artifact Registry repository, build bucket and build service account. Do not change shared build resources, bucket settings or IAP service identity. Keep `psc_google_apis.enabled = false`, `vpc_sc_perimeter_name = ""` and `enable_monitoring_alerts = false` to avoid project-level collisions.
2. **Choose fresh names.** Export `RETCON_TFSTATE_BUCKET` and a fresh `RETCON_TFSTATE_PREFIX` such as `verify/<run>/runtime`. Never use or overlap the shared `retcon/build`, default `retcon/runtime` or any existing stack. Avoid `..`, leading/trailing `/` and `//`. Set a unique `RETCON_NAME_PREFIX` (1–15 lowercase letters, digits or hyphens, starting with a letter, not `retcon`). Keep generated account IDs such as `<prefix>-db-<id>` within 30 characters. Never recycle deleted names. The wrapper selects a dedicated `TF_DATA_DIR` per root and backend, and skips the build root.
3. **Prepare two run-owned databases.** Export `RETCON_DATABASE` (A) and `RETCON_DATABASE_B` (B) alongside the verified project and instance. Use core migrations plus [generic_fixture.sql](../controlplane/internal/testdb/testdata/generic_fixture.sql) on A and core migrations plus [brownfield_fixture.sql](../e2e/schemas/brownfield_fixture.sql) on B. Review `retcon registry` and `retcon apply --dry-run` for [runtime_smoke.example.yaml](../e2e/schemas/runtime_smoke.example.yaml) before `retcon apply --apply`. Confirm logical IDs match the intended physical databases. A tracks `Entities`, `EntityLinks` and `Records`, with `run_entity_links` on MCP. B exercises brownfield policies and the guard. Do not use a root manifest.
4. **Preview with real digests.** Build in Cloud Build and [map the three digests](#step-4-building-images--deploying-deploysh--teardownsh). Set both MCP IDs explicitly and review the plan. `--plan-only` can preview a fresh target without creating an ownership record. It does not authorize mutation.

```bash
manifest=e2e/schemas/runtime_smoke.example.yaml
export RETCON_MCP_DATABASE_ID="$RETCON_DATABASE" RETCON_MCP_DATABASE_ID_B="$RETCON_DATABASE_B"
./infra/deploy.sh --config "$manifest" --smoke-fixtures --plan-only
```

On a new GCS prefix, `terraform init` during the first preview can write an empty `default.tfstate` with `serial: 1`. A repeat preview leaves it unchanged. `--reserve-ownership` requires an empty prefix or that file alone in its initial state (`version: 4`, `serial: 0` or `1`, `resources: []`, `outputs: {}`). A serial of 2 or higher, any resources or outputs, extra objects or locks, or unreadable state blocks reservation. Do not delete state to pass this check.

5. **Reserve and deploy once.** After review, clear preview-only digest overrides and run `./infra/deploy.sh --config "$manifest" --smoke-fixtures --reserve-ownership`. This option is isolated-only and conflicts with `--plan-only` and `--incremental`. Before building, the wrapper checks the GCS prefix for absence, rejects collisions with sibling records and writes a `reserved` record. After resolving the images and initializing Terraform, it verifies empty outputs and an empty `terraform state list` before planning. Review the actual plan and final digests; the full build may differ from the preview. The record becomes `active` before applying the first changes. It is not a success receipt.
6. **Verify and repeat.** Check the serving Cloud Run revisions, traffic and executed guard image against immutable digests. Run [the runtime smoke suite](../e2e/README.md#runtime--make-smoke-deployed) with only this stack's outputs. The secondary MCP identity has database access only on B; both fixture callers have no Spanner roles. Preserve the operator's unbound negative test. Repeat the preview, then use `--incremental` instead of `--reserve-ownership` to confirm no changes, builds or applies. Keep the same `--config`, `--smoke-fixtures` and MCP IDs. Normal deployments use one MCP endpoint: omit the fixture flag and unset the secondary ID.

#### Private ownership and cleanup

The runtime and portal wrappers keep private, atomic `0600` JSON records in `ownership/` under `RETCON_DEPLOY_STATE_DIR` (default `.retcon/deploy-state/`). Keep this directory stable and private across operations, including teardown. `RETCON_OWNERSHIP_FILE` overrides the record path relative to the caller's working directory; it is not a substitute for the state directory or an inventory of other runs. Prefer the default record location so sibling checks see all reservations. Never commit, hand-edit or manufacture a record. It is separate from Terraform state and the incremental build baseline.

The record binds project, instance, region, root, backend bucket and prefix, resource prefix, logical-to-physical database mappings and stack-specific settings (runtime MCP IDs and fixtures, or portal queue). The wrappers compare resolved targets, caller overrides, live outputs and saved plans. Stop on conflicting `TF_VAR_*` settings, ambiguous aliases, foreign resources or missing, damaged or mismatched evidence. Do not re-reserve an existing stack. Retry an interrupted deployment only after reconciling actual resources against its original scope. Incremental updates and pauses require `active` status.

Even on failure, preview cleanup with `./infra/teardown.sh --runtime-only --config "$manifest" --plan-only`. Keep the same environment, root and inputs. Review every target, then repeat without `--plan-only` to validate and apply a freshly saved destroy plan. Never destroy shared `live/build`, pre-existing stacks, the bucket or the instance. The wrapper retains the `destroying` record for cleanup retries. Verify removal of all run-created resources, including **both** databases; drop only databases whose creation you independently confirmed. Report any leftovers.

After verified cleanup only, release the private record. `ownership release` deletes a local record, not cloud resources. It refuses `active` records. Release an unused `reserved` record only after proving no resources remain. From the repository root, with the same exported bucket and prefix:

```bash
python3 infra/deploy_plan.py ownership release --stack runtime \
  --project "$RETCON_SPANNER_PROJECT" --bucket "$RETCON_TFSTATE_BUCKET" \
  --state-prefix "$RETCON_TFSTATE_PREFIX" \
  --state-dir "${RETCON_DEPLOY_STATE_DIR:-$PWD/.retcon/deploy-state}" \
  --ownership-file "${RETCON_OWNERSHIP_FILE:-}"
```

## Identity-Aware Proxy (IAP) & Local Dashboard Dev

`modules/retcon` enables Cloud Run native IAP (`iap_enabled = true`), grants the project's IAP service agent (`service-<PROJECT_NUMBER>@gcp-sa-iap.iam.gserviceaccount.com`) `roles/run.invoker` on `retcon-dashboard`, and grants each principal in `dashboard_iap_members` `roles/iap.httpsResourceAccessor`.

Before first deploy, configure the project's **OAuth consent screen** (APIs & Services > OAuth consent screen). Cloud Run's Google-managed OAuth client restricts access to the same Google Cloud organization; standalone projects require a custom OAuth client on IAP.

For local dashboard development without IAP, see [dashboard/README.md](../dashboard/README.md).

## Least-Privilege IAM Model

Every IAM binding in `modules/retcon` and `modules/retcon-build` is non-authoritative (`*_iam_member`):

| Service Account | Permissions |
| :--- | :--- |
| `retcon-coordinator` | `roles/iam.serviceAccountTokenCreator` on each `retcon-db-<id>` SA only (zero direct Spanner IAM). |
| `retcon-db-<id>` (one per DB) | `roles/spanner.databaseUser` only on the physical database mapped to registry ID `<id>`. |
| `retcon-dashboard` | `roles/run.invoker` on `retcon-coordinator` only (zero Spanner IAM). |
| `retcon-scheduler` | `roles/run.invoker` on `retcon-coordinator` and each `retcon-guard-<id>` job. |
| `retcon-guard` | `roles/spanner.databaseUser` on guard-enabled databases; `roles/run.invoker` on `retcon-coordinator`. |
| `retcon-mcp` | `roles/spanner.databaseUser` on its single configured target database only. |
| Agent service accounts (`mcp_agent_bindings`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` only, scoped to the bound agent ID patterns and step kinds (D29, D30). |
| `retcon-smoke-agent` (`smoke_fixtures = true`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` bound to `mcp-smoke-*` (`AGENT` only). `coordinator_invokers` receive `roles/iam.serviceAccountTokenCreator` on this SA for deployed smoke tests. |
| `retcon-smoke-bf` (`smoke_fixtures = true`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` (`smoke-multidb-a`, `AGENT`) and `retcon-mcp-b` (brownfield/multi-DB patterns, `AGENT`/`HUMAN`/`IMPORT`). `coordinator_invokers` receive `roles/iam.serviceAccountTokenCreator`. |
| `retcon-mcp-b` (`smoke_fixtures = true`) | `roles/spanner.databaseUser` on the configured secondary smoke database (`mcp_database_id_b`) only. |
| `retcon-build` | `roles/artifactregistry.writer` on the Retcon AR repo; `roles/storage.objectViewer` on the build source bucket; `roles/logging.logWriter`. |

For portal-specific service accounts (`portal-web`, `portal-controller`, `portal-worker`, `portal-tasks`, `portal-sched`), see [demo/infra/README.md](../demo/infra/README.md#least-privilege-portal-service-accounts).

## Expected Running Cost

Use the [Google Cloud Pricing Calculator](https://cloud.google.com/products/calculator) for your region and workload. Include:

- **Spanner:** 200 processing units for the example regional Enterprise instance, plus storage. Pausing schedules does not stop provisioned capacity charges. Never delete a shared instance during cleanup.
- **Runtime:** Cloud Run requests, guard jobs, scheduled invocations and, for the portal, Cloud Tasks. Services with zero minimum instances can scale to zero between requests.
- **Builds and tests:** Cloud Build, Artifact Registry, Cloud Storage and any Vertex AI model calls. The [test guide](../e2e/README.md) separates scripted checks from paid Gemini runs.
