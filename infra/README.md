# Infrastructure & Customer Onboarding

Declarative infrastructure, Terraform modules, and deployment wrappers for running Retcon on Google Cloud Spanner and Cloud Run (D11, D12, D14, D27, D28, D29, D30).

Never commit real GCP project IDs, instance names, emails, credentials, or internal URLs. Keep local settings in git-ignored `.env`, `retcon.yaml`, and `*.tfvars` files.

## Prerequisites & Environment Variables

Required tools: `gcloud`, `terraform` (`>= 1.10.0`), `go`, and `python3`.

```bash
export RETCON_SPANNER_PROJECT="<your-gcp-project>"
export RETCON_SPANNER_INSTANCE="<your-spanner-instance>"
export RETCON_REGION="europe-west1"
export RETCON_DATABASE="<your-app-database>"   # required unless using retcon.yaml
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
./infra/spanner-create.sh     # creates a 200 PU Enterprise instance if absent
./infra/spanner-delete.sh     # deletes the Spanner instance explicitly
```

## Step 2: Declarative Database Onboarding (`retcon.yaml` & `retcon apply`)

Start from [retcon.example.yaml](retcon.example.yaml), copy it to a git-ignored `retcon.yaml` at the repo root, and declare your target Spanner databases, tracked tables, per-table recovery policies (`MVCC_RESTORE`, `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`), `_Clean` views, guard SQL rules, and operator-registered named queries (`queries:`, synced to `retcon.NamedQueries` and exposed by `retcon-mcp` as `run_<name>`, D32).

Preview and apply schema + metadata changes without dropping or recreating any customer database:

```bash
cd controlplane
go run ./cmd/retcon apply -f ../retcon.yaml --dry-run
go run ./cmd/retcon apply -f ../retcon.yaml --apply
```

To upgrade an already-attached Retcon database in place with additive core-schema changes:

```bash
cd controlplane
go run ./cmd/retcon upgrade --database="$RETCON_DATABASE" --dry-run
go run ./cmd/retcon upgrade --database="$RETCON_DATABASE" --apply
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
  live/support-portal/    Isolated Cloud Support Portal root wrapping modules/retcon (prefix: retcon/support-portal)
```

### Reusable Runtime Module (`modules/retcon`)

Deploys the full Retcon control plane from digest-pinned container images (never touches Spanner DDL):

- **`retcon-coordinator`**: Cloud Run service (`min=0`, `max=2`, `/health` probes) configured with `RETCON_REGISTRY`. Has zero direct Spanner IAM; impersonates each per-database runtime service account via the IAM Credentials API (`iamcredentials.googleapis.com`).
- **`retcon-dashboard`**: IAP-protected Cloud Run service (`iap_enabled = true`, `min=0`, `max=2`, `256Mi`) serving the operator SPA and reverse-proxying `/api/*` to the coordinator with OIDC and server-side identity stamping.
- **`retcon-mcp`**: Cloud Run service (`min=0`, `max=2`) exposing the Retcon Spanner MCP server over streamable HTTP at `/mcp` (`GET /health`). Always deployed, because it is the only path agents have to Spanner (D29); `mcp_image` is a required input. Runs with `RETCON_MCP_AUTH_MODE=cloud-run` and trusts Cloud Run's IAM-validated ID token (preferring `X-Serverless-Authorization` over `Authorization`), so the module forbids `allUsers` and `allAuthenticatedUsers` in `mcp_invokers` and enforces per-principal `mcp_agent_bindings` (whose keys are automatically granted `roles/run.invoker`, with `RETCON` forbidden in `kinds`).
- **`retcon-guard-<db>` & Cloud Scheduler**: Per-database Cloud Run job (`guard -once`) and per-minute schedule, plus `retcon-coordinator-resume` invoking `POST /v1/resume`. Both obey `schedules_paused`.
- **Private networking & VPC-SC**: Supports `ingress` (`INGRESS_TRAFFIC_INTERNAL_ONLY` / `INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER`), Direct VPC egress (`vpc_egress`), an optional Private Service Connect endpoint for Google APIs (`vpc-sc` or `all-apis`) with a private Cloud DNS zone (`psc_google_apis`), and attachment of the project to an existing VPC Service Controls perimeter (`vpc_sc_perimeter_name`). See [examples/private/main.tf](terraform/examples/private/main.tf).

### Validating Terraform Locally

```bash
make check-terraform
```

Runs `terraform fmt -check -recursive infra/terraform`, `terraform init -backend=false`, and `terraform validate` across both modules, both examples, and all three live roots (requires network access for the HashiCorp provider registry).

## Step 4: Building Images & Deploying (`deploy.sh` / `teardown.sh`)

> **Standing cloud-only policy ([D38](../docs/decisions.md)):** Do not use local Docker (neither as a prerequisite nor as a fallback). Build all container images in Google Cloud Build via `infra/build-images.sh`, publish them to Artifact Registry, and verify deployments only against live Cloud Run revisions pinned to immutable `@sha256:...` digests. Always source your private `.env` and verify the target GCP project before provisioning, passing `--project="$RETCON_SPANNER_PROJECT"` and exporting `CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"` (never rely on an arbitrary ambient/default `gcloud` project; stop on mismatch or ambiguity; other projects remain out of scope). Mandatory non-container checks (`make check`, `make check-terraform`, `make check-integration`) still run without local containers and do not substitute for deployed verification.

Because Cloud Run services require pushed images before `live/runtime` can apply, full deployment runs in two Terraform roots separated by `infra/build-images.sh`:

1. Validate configuration and resolve the database registry (`--config` / `RETCON_CONFIG` is resolved relative to the caller's working directory before changing directories, so invalid manifests fail before any paid work).
2. Ensure the versioned GCS Terraform state bucket (`<project>-retcon-tfstate`, passed via `-backend-config` so no bucket name is committed) and the IAP service identity.
3. Guard-apply `infra/terraform/live/build` to provision Artifact Registry, the build staging bucket, and `retcon-build`.
4. Build and push digest-pinned images (`controlplane`, `dashboard`, `mcp`) via `./infra/build-images.sh` (bounded parallel submissions, default concurrency `2`, tunable via `--concurrency <n>` or `RETCON_BUILD_CONCURRENCY`).
5. Guard-apply `infra/terraform/live/runtime` with the image digests and database registry from `retcon registry -f retcon.yaml`.

```bash
./infra/deploy.sh                        # full deployment (reads ./retcon.yaml if present)
./infra/deploy.sh --config path/to.yaml  # explicit manifest (resolved relative to caller cwd)
./infra/deploy.sh --smoke-fixtures       # also deploys smoke SAs (agent/demo/bf) + secondary mcp-b endpoint (requires RETCON_MCP_DATABASE_ID_B)
./infra/deploy.sh --plan-only            # read-only preview (no bucket/IAP changes, builds, or apply)
./infra/deploy.sh --incremental          # opt-in repeat image-only update against a verified baseline
./infra/deploy.sh --concurrency 1        # limit parallel Cloud Build jobs (default: 2)
./infra/deploy.sh --allow-deletions      # permit terraform apply to destroy or replace resources
```

Both `live/build` and `live/runtime` use `terraform plan -detailed-exitcode` so no-change plans skip `apply` and plan errors always fail. Before applying either root, `deploy.sh` inspects the saved Terraform plan JSON (`infra/deploy_plan.py`) and aborts without applying if any resource would be deleted or replaced unless `--allow-deletions` (or `RETCON_ALLOW_DELETIONS=true`) is set.

### Preview, Incremental Updates, and Rollback

Shared wrapper helpers live in `infra/deploy-common.sh` (validation, Terraform reads, guarded plan execution, cleanup), `infra/deploy_inputs.py` (deterministic input fingerprinting and atomic baseline records), and `infra/deploy_plan.py` (principal normalization, saved-plan structural validation, and portal catalog-refresh markers).

- **Read-only preview (`--plan-only`):** runs before any bucket/IAP changes, build-root apply, Cloud Build submission, or bootstrap. It only initializes Terraform, reads existing state outputs, prints pending image builds, distinguishes current deployed digests from newly supplied `RETCON_*_IMAGE` (and `PORTAL_*_IMAGE`) overrides, and runs `terraform plan -detailed-exitcode`. Every image must be a real immutable digest (`@sha256:<64-hex>`) from either environment variables or live Terraform outputs — `placeholder` values and mutable tags are rejected. If you previously relied on `./infra/deploy.sh --plan-only` to build images, run `./infra/build-images.sh --env` explicitly first.
- **Opt-in incremental update (`--incremental`):** for repeat code-only updates against an existing, verified deployment. Keep the default full command for first installs, dependency refreshes (input equality does not prove upstream base images or unpinned packages are unchanged), and configuration changes.
  - Compares working-tree inputs, configuration hashes (raw values are never stored), and live Terraform image outputs against the git-ignored local baseline record under `.retcon/deploy-state/` (override with `RETCON_DEPLOY_STATE_DIR`).
  - Rejects conflicting flags (`--skip-build`, `--allow-deletions`, `--plan-only`, plus `--skip-bootstrap` and `--enable-intake` on the portal) and stops with a reason whenever any non-image input changed (Terraform, schema/migrations, manifest, `retcon` CLI sources, wrapper scripts, IAM/MCP bindings, extra `TF_VAR_*` overrides, or portal bootstrap/seed code). It never silently escalates to a full rollout.
  - Builds only changed images (zero submissions when unchanged), then validates the saved Terraform plan JSON structurally: only expected in-place container image updates (including `coordinator`/`guard[*]` and `controller`/`worker` fan-out), matching `*_image` outputs, and allowlisted read-only Cloud Run status fields marked `after_unknown` are permitted. Replacements, deletions, creations, IAM edits, moved resources, and unexpected or unknown attribute changes abort before applying. No `-target` flags or direct `gcloud run` updates are used.
  - **Paused runtime stacks:** `live/runtime` does not expose a `schedules_paused` output, so pass `RETCON_SCHEDULES_PAUSED=true` when running `--incremental` against a runtime stack deployed paused (any mismatch fails closed before applying).
- **Rollback & baseline hygiene:** keep the previous complete set of immutable `@sha256:...` digests and matching configuration. To roll back, run the full wrapper with `--skip-build` and the prior digests and review the plan:
  ```bash
  RETCON_CONTROLPLANE_IMAGE="<prev>" RETCON_DASHBOARD_IMAGE="<prev>" RETCON_MCP_IMAGE="<prev>" \
    ./infra/deploy.sh --skip-build --plan-only
  RETCON_CONTROLPLANE_IMAGE="<prev>" RETCON_DASHBOARD_IMAGE="<prev>" RETCON_MCP_IMAGE="<prev>" \
    ./infra/deploy.sh --skip-build
  ```
  (On the support portal, also supply `PORTAL_BACKEND_IMAGE` and `PORTAL_WEB_IMAGE` and pass `--skip-bootstrap` if you only want to restore container images without re-seeding.) Full `--skip-build` runs never claim external digests came from local sources and automatically clear the local baseline record. Partial apply failures leave the baseline marked `pending` so `--incremental` stays blocked until a full rollout succeeds. After any manual out-of-band rollback or direct Terraform apply, discard the stale record under `.retcon/deploy-state/` (or run a full verified deploy to rebuild it).

### Pause

To pause Cloud Scheduler jobs while keeping coordinator, dashboard, MCP, images, databases, and IAM intact:

```bash
./infra/teardown.sh --pause
```

This applies `schedules_paused = true` on `live/runtime`. Re-run `./infra/deploy.sh` to resume.

### Full Teardown

Destroys `live/runtime` and `live/build` via Terraform. Prompts unless `--yes` is passed; leaves Spanner databases, the Spanner instance, and the Terraform state bucket intact unless `--delete-database` is explicitly passed:

```bash
./infra/teardown.sh
./infra/teardown.sh --yes
./infra/teardown.sh --yes --runtime-only  # destroys live/runtime only, keeping shared live/build intact
./infra/teardown.sh --yes --delete-database
```

## Cloud Support Portal (Isolated Stack, M10)

The interactive all-Gemini Cloud Support Portal (D33) runs in its own Terraform root (`infra/terraform/live/support-portal`, GCS backend prefix `retcon/support-portal`) with `name_prefix = "portal"` and an isolated Spanner database (default `support-portal`). It never modifies `infra/terraform/live/runtime` or existing databases.

- **Declarative manifest:** [support-portal.example.yaml](support-portal.example.yaml) declares all 10 tracked business tables (`clean_view: true`), `refund-velocity` preview guard, and the `customer_links` named query.
- **Images:** `./infra/build-images.sh --with-portal` adds `portal-backend` (`demo/cloudbuild.yaml`) and `portal-web` (`dashboard/cloudbuild.support.yaml`); `--portal-only` builds only those two images; `--images <csv>` selects a subset; `--concurrency <n>` bounds parallel Cloud Build jobs (default `2`, option `1`). Default invocations without either flag are unchanged.
- **Deploy / pause / teardown:**
  ```bash
  ./infra/portal-deploy.sh                 # full rollout (or: make portal-deploy)
  ./infra/portal-deploy.sh --plan-only     # read-only preview (preserves custom queue, shows pending builds/refresh & staged intake transitions)
  ./infra/portal-deploy.sh --incremental   # opt-in repeat image-only update (preserves live intake, schedule, catalog revision & custom queue)
  ./infra/portal-deploy.sh --skip-build --skip-bootstrap --enable-intake  # explicit immutable digests (clears local baseline)
  ./infra/portal-teardown.sh --pause       # or: make portal-pause (pauses schedules + queue, disables intake, retains mcp_catalog_revision)
  ./infra/portal-teardown.sh --destroy     # destroys live/support-portal only; pass --drop-database to also drop the owned DB
  ```
  - Full portal flags: `--skip-build`, `--skip-bootstrap`, `--enable-intake`, `--allow-deletions`, `--concurrency <n>`. Both `live/build` (when initialized) and `live/support-portal` use `-detailed-exitcode` and abort on deletions or replacements unless `--allow-deletions` (or `RETCON_ALLOW_DELETIONS=true`) is set.
  - **Terraform-managed MCP catalog refresh:** instead of an out-of-band timestamp update, `portal-deploy.sh` runs `retcon apply -f infra/support-portal.example.yaml --apply --json` and updates `mcp_catalog_revision` (`r<seq>-<digest16>`) only when DDL or MCP-relevant catalog metadata changes (excluding guard rules), applying it **after** metadata changes and strictly **before** seeding/enabling intake. An atomic local marker (`catalog-refresh-*.json` in `.retcon/deploy-state/`) guards interrupted refreshes so the next full rollout retries them (and `--incremental` blocks until cleared). On repeat no-op rollouts, `mcp_catalog_revision` stays stable and MCP is not restarted.
  - **Queue resume safety:** after a full rollout with `PORTAL_SCHEDULES_PAUSED=false`, a `gcloud tasks queues resume` failure aborts the rollout unless `gcloud tasks queues describe` confirms the queue state is `RUNNING`.
  - **Incremental prerequisites:** `portal-deploy.sh --incremental` requires a live stack exposing `mcp_catalog_revision` (non-empty), `intake_enabled`, `schedules_paused`, `queue_name`, and all 5 immutable `*_image` outputs, plus no pending catalog-refresh marker. Older stacks missing those outputs need one reviewed full rollout first. Running a full deploy with `--skip-bootstrap` keeps the baseline only when `bootstrap_seed` and `schema` inputs already match a verified baseline (otherwise it clears the baseline so unexecuted bootstrap/seed edits cannot later use `--incremental`). Omit `PORTAL_SCHEDULES_PAUSED` during `--incremental` to preserve paused or unpaused state; passing an override that differs from live outputs fails closed.
- **Least-privilege portal service accounts** (all prefixed with `name_prefix`, default `portal`): `portal-web` (`roles/run.invoker` on `portal-controller` only; zero Spanner/coordinator IAM), `portal-controller` (`roles/spanner.databaseUser` on the portal DB only, `roles/cloudtasks.enqueuer` on the portal queue, `roles/iam.serviceAccountUser` on `portal-tasks`), `portal-worker` (zero Spanner IAM; `roles/run.invoker` on `portal-controller` and `portal-mcp` via `mcp_agent_bindings`, plus `roles/aiplatform.user`), `portal-tasks` (`roles/run.invoker` on `portal-worker` only), and `portal-sched` (`roles/run.invoker` on `portal-controller` only).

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
- **Demo/disposable stacks (this repository's own GCP project, D35):** Tear down the existing stacks and application databases (`./infra/portal-teardown.sh --destroy --drop-database`, `./infra/teardown.sh --yes --delete-database`, plus any remaining application databases listed in local `retcon.yaml`) using the pre-M11.4 scripts before removing the dispatcher/sink Terraform definitions, keeping the Cloud Spanner instance and Terraform state bucket, then deploy fresh from final M11 code.
- **Existing production/upgraded databases:** Follow the full in-place cutover procedure below on each attached database **before** switching workloads to M11 images.

### In-place cutover procedure

1. **Freeze configuration and stop action producers.**
   - Pause or drain every agent workload, `retcon-mcp` client, and trusted `retcon-sdk` caller that can call `request_action` or `turn.action()`.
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
   - Remove `escrow:` blocks and any `reversal.mode: ACTION` / `reversal.action_type` fields from `retcon.yaml` (and `support-portal.example.yaml` derivatives). M11 rejects obsolete manifests with migration guidance in both `retcon apply` and `retcon registry`.
   - Deploy the new M11 `controlplane`, `dashboard`, and `mcp` (plus `portal-backend`/`portal-web` if used) images, and review the `terraform plan` separately before applying the removal of dispatcher worker pools, `actions`/`compensations` Pub/Sub topics, publisher IAM grants, and sink/smoke-sink fixtures.
8. **Run the explicit schema transition (M11.5+).**
   - `retcon upgrade` stays strictly additive (D20) and never drops action objects; coordinator, SDK, and MCP startup ignore leftover action objects. `retcon attach`, `retcon apply`, and `retcon detach` refuse to modify a database containing legacy action objects until the transition completes.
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
| **Manifests, CLI & scripts** | `retcon.yaml` `databases[].drift` is rejected (M12.2) and `databases[].stream` is rejected (M12.4) with migration guidance. `retcon` CLI `--stream` (on `inspect`, `attach`, `detach`) is rejected (M12.4). `RETCON_WORKER_INSTANCES` (`infra/deploy.sh`) and `PORTAL_WORKER_INSTANCES` (`infra/portal-deploy.sh`) are rejected if explicitly set (M12.3). | All other `retcon.yaml` sections (`tables`, `policies`, `guards`, `queries`, etc.), `retcon inspect|attach|detach|upgrade|views|apply|registry`, and `retcon retire-actions` (for pre-M11.5 upgrades). No `retcon retire-drift` subcommand is added, and `retcon attach` / `retcon apply` do not block on leftover drift tables or streams. |
| **Terraform inputs** | `databases[*].detector_args`, `databases[*].detector_env`, `worker_instances`, `worker_cpu`, `worker_memory`, `create_pubsub_topics`, `pubsub_topic_names`, `quarantine_events_topic`, `alert_webhook_url` (M12.3). | All other `modules/retcon` inputs. In `live/support-portal`, `worker_max_instances`, `worker_concurrency`, and the portal AI agent `worker` Cloud Run service are untouched. |
| **Terraform resources & IAM** | `google_cloud_run_v2_worker_pool.detector`, `google_pubsub_topic.retcon`, `google_pubsub_topic_iam_member.db_runtime_publisher`, and `live/runtime`'s `google_pubsub_subscription.smoke` / `google_pubsub_subscription_iam_member.smoke_subscribers` (M12.3). | `retcon-db-<id>` per-database service accounts and `roles/spanner.databaseUser` (still impersonated by `retcon-coordinator`), `retcon-smoke-agent`, all Cloud Run services/jobs/schedules, and private networking / VPC-SC resources. |
| **Terraform outputs** | `detector_worker_pool_names`, `pubsub_topics`, and `smoke_subscriptions` (M12.3). | All remaining `modules/retcon` and `live/runtime` outputs (including `database_service_account_emails`, `guard_job_names`, `coordinator_url`, `dashboard_url`, `mcp_url`). |
| **Schema** | Fresh installs (`0001_retcon_core.sql`, M12.4+) omit `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions`. | `retcon.Alerts`, `retcon.RetconGraph`, `version_retention_period = '7d'`, and all remaining core tables, indexes, and `retcon_HandoffQueue`. Existing drift tables and streams survive `retcon upgrade` untouched (D20). |

### Fresh installs vs. existing deployments

- **Fresh installs (M12.4+):** `0001_retcon_core.sql` contains no `RetconChanges` Change Stream and no `retcon.DriftEvents`, `retcon.DriftRules`, or `retcon.StreamPartitions` tables. `retcon attach` and `retcon apply` create no Change Streams. Skip the rollout below and follow Steps 1–4 directly.
- **Existing deployments:** Follow the ordered rollout below to stop `*-detector-*` worker pools and update manifests, API clients, images, and Terraform while leaving existing Change Streams and drift tables intact. Treat dropping legacy streams or drift tables as a separate, optional, owner-approved step.
- **This repository's own GCP project (D37):** Because nothing outside Retcon is deployed there, update `infra/terraform/live/support-portal` in place: stop `portal-detector-support-portal` first, verify zero external subscribers, apply with `--allow-deletions` to destroy the detector worker pool, `portal-quarantine-events` topic, and publisher IAM, and explicitly drop `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions` from `support-portal`. Remove `drift:` from local `retcon.yaml`. For verification, run `make check-demo` and a temporary `infra/terraform/live/runtime` stack with `--smoke-fixtures` for `make smoke-deployed`, then destroy `live/runtime` and its two temporary databases.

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
   Because Spanner metadata does not list active readers of a Change Stream, also inspect **Cloud Monitoring** (Spanner change-stream read traffic after stopping the detector), **database IAM** (`gcloud spanner databases get-iam-policy "$RETCON_DATABASE" --instance="$RETCON_SPANNER_INSTANCE"` for principals other than `retcon-db-<id>`), and obtain **explicit owner confirmation** (a paused Dataflow job or batch consumer will not appear in live metrics).

### Ordered rollout (stop worker before retiring dependencies)

1. **Inventory subscribers and confirm ownership.** Complete the Pub/Sub, webhook, and Change Stream checks above for every attached database. Migrate any downstream consumer that relied on `retcon-quarantine-events` or `alert_webhook_url`, and record owner confirmation for every topic or stream you intend to remove.
2. **Stop `*-detector-*` worker pools first.** Stop every running detector before removing topics, publisher IAM, manifests, or streams so no worker races against disappearing dependencies.
   - On pre-M12.3 code, scale `worker_instances = 0` (for example `RETCON_WORKER_INSTANCES=0 ./infra/deploy.sh` or `PORTAL_WORKER_INSTANCES=0 ./infra/portal-deploy.sh`, or `./infra/teardown.sh --pause` / `./infra/portal-teardown.sh --pause`; note that `--pause` also pauses Cloud Scheduler jobs, and on the support portal disables intake and pauses the Cloud Tasks queue).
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
   - Generate and review `terraform plan` first (`./infra/deploy.sh --plan-only` or `./infra/portal-deploy.sh --plan-only`). Verify only the expected detector worker pools, `db_runtime_publisher` IAM bindings, Retcon-exclusive Pub/Sub topics, and (when enabled) smoke subscriptions will be destroyed — and confirm `retcon-db-<id>` service accounts, `retcon-coordinator`, `retcon-dashboard`, `retcon-mcp`, and `retcon-guard-*` stay intact.
   - Apply with `--allow-deletions` (`./infra/deploy.sh --allow-deletions` or `./infra/portal-deploy.sh --allow-deletions`).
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

Milestone M13 makes `retcon-mcp` the sole tracked Cloud Spanner access gateway for all callers and folds `sdk/` into private `retcon_mcp._internal` internals ([D38](../docs/decisions.md); full contracts in [docs/contracts.md](../docs/contracts.md#16-m13-tracked-gateway-contracts-d38)). **No Cloud Spanner schema change or data migration is required.**

> **No mixed portal writers:** Do not run pre-M13.3 (`in_transaction`-based) and M13.3+ (two-phase `portal.Meta`-based) `retcon-portal-controller` revisions concurrently against an unresolved operation.

### Fresh install

1. Verify the target GCP project from private `.env` (`set -a; source .env; set +a; export CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"`). Provision the required build (`live/build`) and runtime/portal infrastructure in that verified project (using isolated fixtures for verification; see below).
2. Bootstrap database ownership and layered DDL (`retcon-portal-bootstrap` without `--seed` for the portal; core + workload DDL for runtime databases).
3. Register tracked tables, policies, and named queries via `retcon apply` (including `demo_customer_tier` and `demo_support_links` for `support-swarm`, and `customer_links` for `support-portal`).
4. Build immutable images in Cloud Build (`./infra/build-images.sh --with-portal`) and deploy `retcon-mcp` with the updated `mcp_agent_bindings` (and `PORTAL_MCP_URL` for the portal controller). Verify `mcp_catalog_revision` and exposed MCP tools/bindings before activating consumers.
5. Activate `retcon-portal-controller` and trigger controller-owned seeding (`POST /internal/seed`, permitted while `intake_enabled = false`) via the authenticated, deployment-restricted caller allowlist so seeding runs over `retcon-mcp` under the same principal as `/internal/reconcile`.
6. Verify seed completion (`seed_version` set, no unresolved `portal.Meta` seed operation). Only then flip `portal.Meta.intake_enabled = 'true'` and enable/resume the Cloud Tasks queue (refuse to enable intake on seed failure).
7. Confirm deployed Cloud Run revisions match the built `@sha256:...` digests and run the authenticated smoke tests (`make smoke-deployed` and `PORTAL_TEST_ALLOW_PAID=true make smoke-support-portal`).

### Upgrade (existing deployments)

1. Capture the current complete set of pinned `@sha256:...` image digests and matching Terraform/manifest configuration for rollback.
2. Pause intake and drain active work (let in-flight portal operations and open `retcon.PendingTurns` finish or expire).
3. Stage updated `retcon.NamedQueries` (`retcon apply`) and `mcp_agent_bindings` (including the controller SA's `portal-seed`, `portal-intake`, `portal-rush-seed`, `portal-vip-seed`, and `human-*` bindings with `kinds = ["IMPORT", "HUMAN"]`) **before** activating migrated callers.
4. Deploy and refresh `retcon-mcp` (preserving `mcp_catalog_revision` and atomic `catalog-refresh-*.json` markers); verify the catalog revision and principal access (`AGENT`/`IMPORT`/`HUMAN`).
5. Review the Terraform plan (`--plan-only`, keeping deletion protections) and switch migrated callers (`portal-controller`, `portal-bootstrap`, and smoke/demo consumers) to the new digest-pinned images.
6. Verify there are no stuck pending operations in `portal.Meta`, re-enable intake, and resume Cloud Tasks queues and scheduler jobs.

### Rollback

1. Freeze new intake (and pause the Cloud Tasks queue if rolling back the portal).
2. Finish or explicitly resolve any pending `portal.Meta` operations using the **compatible** `retcon-portal-controller` / `retcon-mcp` pair (run `/internal/reconcile` or resolve any `NEEDS_INVESTIGATION` reservation; never silently drop or double-commit).
3. Drain staged `OPEN` turns in `retcon.PendingTurns`.
4. Restore the pinned prior **caller** container images **before** reverting `retcon-mcp`, `mcp_agent_bindings`, or configuration (always previewing with `--skip-build --plan-only`, then applying with `--skip-build` and `--skip-bootstrap` on the portal when keeping existing data).
5. Retain compatible `retcon.NamedQueries` metadata until no active caller invokes them. No table drops, history rewrites, or implicit resource teardown are permitted during rollback.

### Isolated run-owned verification stacks (M13.2–M13.6)

Live verification in the repository's own GCP project runs strictly against **isolated run-owned stacks**, leaving any existing live `portal-*` / `support-portal` stack and shared `retcon/build` infrastructure intact (wrapper support is added in M13.3/M13.4 via optional `RETCON_TFSTATE_PREFIX`, `RETCON_NAME_PREFIX` on `deploy.sh`, and `--runtime-only` on `teardown.sh`):

1. **Per-root `TF_DATA_DIR` & skip `live/build`:** Never share one `TF_DATA_DIR` across Terraform roots. Scope `TF_DATA_DIR` per `(root, state_prefix)` under `.retcon/deploy-state/tfdata/` (or `$RETCON_DEPLOY_STATE_DIR`) so workspace `.terraform/` pointers remain untouched. When `RETCON_TFSTATE_PREFIX` is non-default, skip applying `live/build` and fail closed if the shared Artifact Registry repo, build bucket, or `retcon-build` SA are absent.
2. **State-prefix & name/DB validation:** Reject invalid prefixes (`..`, leading/trailing `/`, `//`), `retcon/build`, and cross-stack defaults (`retcon/support-portal` in `deploy.sh`, `retcon/runtime` in `portal-deploy.sh`). When `RETCON_TFSTATE_PREFIX` is non-default, fail closed unless `name_prefix` is explicitly non-default (`!= retcon` / `!= portal`, matching `^[a-z][a-z0-9-]{0,14}$`), and for `portal-deploy.sh` unless `RETCON_PORTAL_DATABASE != support-portal`. Never reuse a deleted run prefix (avoids Cloud Tasks' 7-day queue-name tombstone and service-account soft-delete quirks).
3. **Shared project-level resources & ambient `gcloud` guard:** Keep `psc_google_apis.enabled = false`, `vpc_sc_perimeter_name = ""`, and `enable_monitoring_alerts = false` on isolated stacks (unprefixed networking resource names would collide). Serialize isolated runtime and portal `terraform apply`s to avoid transient `ServiceUsage` or project-IAM `etag` contention. On isolated runs, verify the state bucket exists without mutating shared bucket settings or the IAP service identity. Export `CLOUDSDK_CORE_PROJECT="$PROJECT"` alongside `--project` in wrappers and test runs.
4. **Scoped IAM & 30-char SA limit:** Use short fresh per-run prefixes and DB names (e.g. `m13r-<4hex>` with `m13r-<4hex>-a` / `m13r-<4hex>-b`, and `m13p-<4hex>`) so every service account stays `<= 30` chars (`-db-<id>`, `-mcp-b`, `-smoke-demo`, `-smoke-bf`). The secondary MCP SA (`-mcp-b`) receives `roles/spanner.databaseUser` only on DB B; smoke fixture SAs hold zero Spanner IAM and grant `roles/iam.serviceAccountTokenCreator` only to `var.coordinator_invokers` on smoke stacks. Gate `roles/iam.serviceAccountTokenCreator` on `${name_prefix}-web` SA behind an opt-in default-`false` boolean for isolated portal smoke stacks.
5. **Manifest & reviewed cleanup:** Pass `--config <run-temp-manifest>` to `deploy.sh` (never repo-root `./retcon.yaml`), and pass `PORTAL_DATABASE_ID` matching the isolated DB to `make smoke-support-portal`. Tear down **only** the run-owned isolated roots via direct reviewed `terraform destroy` with the exact same root-scoped `TF_DATA_DIR` and isolated `-backend-config="prefix=..."` (or `--runtime-only`; never run global `./infra/teardown.sh --yes`, which destroys shared `live/build`). Drop only the run-owned temporary databases (verifying `portal.Meta.owner == 'support-portal'` before dropping the isolated portal DB), and report any resource intentionally left running.

## Identity-Aware Proxy (IAP) & Local Dashboard Dev

`modules/retcon` enables Cloud Run native IAP (`iap_enabled = true`), grants the project's IAP service agent (`service-<PROJECT_NUMBER>@gcp-sa-iap.iam.gserviceaccount.com`) `roles/run.invoker` on `retcon-dashboard`, and grants each principal in `dashboard_iap_members` `roles/iap.httpsResourceAccessor`.

Before first deploy, configure the project's **OAuth consent screen** (APIs & Services > OAuth consent screen). Cloud Run's Google-managed OAuth client restricts access to the same Google Cloud organization; standalone projects require a custom OAuth client on IAP.

For local dashboard development without IAP, see [dashboard/README.md](../dashboard/README.md).

## Least-Privilege IAM Model

Every IAM binding in `modules/retcon` and `modules/retcon-build` is non-authoritative (`*_iam_member`):

| Service Account | Permissions |
| :--- | :--- |
| `retcon-coordinator` | `roles/iam.serviceAccountTokenCreator` on each `retcon-db-<id>` SA only (zero direct Spanner IAM). |
| `retcon-db-<id>` (one per DB) | `roles/spanner.databaseUser` on database `<id>` only. |
| `retcon-dashboard` | `roles/run.invoker` on `retcon-coordinator` only (zero Spanner IAM). |
| `retcon-scheduler` | `roles/run.invoker` on `retcon-coordinator` and each `retcon-guard-<id>` job. |
| `retcon-guard` | `roles/spanner.databaseUser` on guard-enabled databases; `roles/run.invoker` on `retcon-coordinator`. |
| `retcon-mcp` | `roles/spanner.databaseUser` on its single configured target database only. |
| Agent service accounts (`mcp_agent_bindings`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` only, scoped to the bound agent ID patterns and step kinds (D29, D30). |
| `retcon-smoke-agent` (`smoke_fixtures = true`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` bound to `mcp-smoke-*` (`AGENT` only). `coordinator_invokers` receive `roles/iam.serviceAccountTokenCreator` on this SA for deployed smoke tests. |
| `retcon-smoke-demo` (`smoke_fixtures = true`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` bound to the 21 M5 demo smoke patterns (`AGENT`/`HUMAN`/`IMPORT`). `coordinator_invokers` receive `roles/iam.serviceAccountTokenCreator`. |
| `retcon-smoke-bf` (`smoke_fixtures = true`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` (`smoke-multidb-a`, `AGENT`) and `retcon-mcp-b` (brownfield/multi-DB patterns, `AGENT`/`HUMAN`/`IMPORT`). `coordinator_invokers` receive `roles/iam.serviceAccountTokenCreator`. |
| `retcon-mcp-b` (`smoke_fixtures = true`) | `roles/spanner.databaseUser` on the configured secondary smoke database (`mcp_database_id_b`) only. |
| `retcon-build` | `roles/artifactregistry.writer` on the Retcon AR repo; `roles/storage.objectViewer` on the build source bucket; `roles/logging.logWriter`. |

## Expected Running Cost

Approximate ongoing costs in `europe-west1` (verify current regional pricing in the GCP Pricing Calculator):

- **Cloud Spanner Enterprise (200 PU regional)**: ~$1.30–$1.50/hr (~$950–$1,100/mo; the only baseline hourly cost — delete with `./infra/spanner-delete.sh` when not needed).
- **Cloud Run services (`retcon-coordinator`, `retcon-dashboard`, `retcon-mcp`)**: scale to zero when idle (negligible).
- **Cloud Run guard jobs, Cloud Scheduler, Artifact Registry, GCS buckets**: negligible for PoC/demo volumes.
