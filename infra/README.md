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

> **Quota note:** At 200 processing units, Cloud Spanner permits up to 20 queues per instance (and 20 databases). Because each attached Retcon database creates 2 top-level queues (`retcon_HandoffQueue` and `retcon_ActionQueue`), at most 10 Retcon databases fit concurrently on a 200 PU instance.

```bash
./infra/spanner-create.sh     # creates a 200 PU Enterprise instance if absent
./infra/spanner-delete.sh     # deletes the Spanner instance explicitly
```

## Step 2: Declarative Database Onboarding (`retcon.yaml` & `retcon apply`)

Start from [retcon.example.yaml](retcon.example.yaml), copy it to a git-ignored `retcon.yaml` at the repo root, and declare your target Spanner databases, tracked tables, per-table recovery policies (`MVCC_RESTORE`, `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`), `_Clean` views, escrow routes, trusted legacy transaction tags, guard SQL rules, and operator-registered named queries (`queries:`, synced to `retcon.NamedQueries` and exposed by `retcon-mcp` as `run_<name>`, D32).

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

All modules and roots pin `hashicorp/google` to `~> 8.12`, which natively supports `google_cloud_run_v2_worker_pool`, `iap_enabled` on `google_cloud_run_v2_service`, and `google_iap_web_cloud_run_service_iam_member`.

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
- **`retcon-detector-<db>` & `retcon-dispatcher-<db>`**: Per-database Cloud Run worker pools (`for_each = var.databases`, `worker_instances` defaults to `1`; set `0` to pause). Detector publishes quarantine events to `-notify-topic` and optional `-alert-webhook`. Dispatcher routes escrow actions and compensations via `retcon.EscrowPolicies` with `-sink`/`-sink-url` fallback.
- **`retcon-guard-<db>` & Cloud Scheduler**: Per-database Cloud Run job (`guard -once`) and per-minute schedule, plus `retcon-coordinator-resume` invoking `POST /v1/resume`. Both obey `schedules_paused`.
- **Pub/Sub topics** (optional, `create_pubsub_topics = true`): `retcon-actions`, `retcon-compensations`, and `retcon-quarantine-events`.
- **Private networking & VPC-SC**: Supports `ingress` (`INGRESS_TRAFFIC_INTERNAL_ONLY` / `INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER`), Direct VPC egress (`vpc_egress`), an optional Private Service Connect endpoint for Google APIs (`vpc-sc` or `all-apis`) with a private Cloud DNS zone (`psc_google_apis`), and attachment of the project to an existing VPC Service Controls perimeter (`vpc_sc_perimeter_name`). See [examples/private/main.tf](terraform/examples/private/main.tf).

### Validating Terraform Locally

```bash
make check-terraform
```

Runs `terraform fmt -check -recursive infra/terraform`, `terraform init -backend=false`, and `terraform validate` across both modules, both examples, and all three live roots (requires network access for the HashiCorp provider registry).

## Step 4: Building Images & Deploying (`deploy.sh` / `teardown.sh`)

Because Cloud Run services require pushed images before `live/runtime` can apply, deployment runs in two Terraform roots separated by `infra/build-images.sh`:

1. Ensure the versioned GCS Terraform state bucket (`<project>-retcon-tfstate`, passed via `-backend-config` so no bucket name is committed).
2. Apply `infra/terraform/live/build` to provision Artifact Registry, the build staging bucket, and `retcon-build`.
3. Build and push digest-pinned images (`controlplane`, `dashboard`, `mcp`, and optionally `smoke-sink`) via `./infra/build-images.sh`.
4. Apply `infra/terraform/live/runtime` with the image digests and database registry from `retcon registry -f retcon.yaml`.

```bash
./infra/deploy.sh                        # standard deployment (reads ./retcon.yaml if present)
./infra/deploy.sh --smoke-fixtures       # also deploys smoke-sink, secret, workflow, pull subscriptions, and retcon-smoke-agent SA
./infra/deploy.sh --plan-only            # build images and run terraform plan on live/runtime
```

### Pause (Zero Ongoing Compute Cost)

To stop worker-pool billing while keeping coordinator, dashboard, images, databases, and IAM intact:

```bash
./infra/teardown.sh --pause
```

This applies `worker_instances = 0` and `schedules_paused = true` on `live/runtime`. Re-run `./infra/deploy.sh` to resume.

### Full Teardown

Destroys `live/runtime` and `live/build` via Terraform. Prompts unless `--yes` is passed; leaves Spanner databases, the Spanner instance, and the Terraform state bucket intact unless `--delete-database` is explicitly passed:

```bash
./infra/teardown.sh
./infra/teardown.sh --yes
./infra/teardown.sh --yes --delete-database
```

## Cloud Support Portal (Isolated Stack, M10)

The interactive all-Gemini Cloud Support Portal (D33, in progress) runs in its own Terraform root (`infra/terraform/live/support-portal`, GCS backend prefix `retcon/support-portal`) with `name_prefix = "portal"`, dedicated Pub/Sub topics (`portal-actions`, `portal-compensations`, `portal-quarantine-events`), and an isolated Spanner database (default `support-portal`). It never modifies `infra/terraform/live/runtime` or existing databases.

- **Declarative manifest:** [support-portal.example.yaml](support-portal.example.yaml) declares all 10 tracked business tables (`clean_view: true`), `refund_instant` (1 s) and `refund_standard` (600 s) HTTP OIDC escrow + compensation routes, `legacy-sync` trusted tag, `refund-velocity` preview guard, and the `customer_links` named query.
- **Images:** `./infra/build-images.sh --with-portal` adds `portal-backend` (`demo/cloudbuild.yaml`) and `portal-web` (`dashboard/cloudbuild.support.yaml`); `--portal-only` builds only those two images. Default invocations without either flag are unchanged.
- **Deploy / pause / teardown:**
  ```bash
  ./infra/portal-deploy.sh                 # or: make portal-deploy (supports --skip-build, --skip-bootstrap, --plan-only, --enable-intake)
  ./infra/portal-teardown.sh --pause       # or: make portal-pause (scales worker pools to 0, pauses schedules + queue, disables intake)
  ./infra/portal-teardown.sh --destroy     # destroys live/support-portal only; pass --drop-database to also drop the owned DB
  ```
- **Least-privilege portal service accounts** (all prefixed with `name_prefix`, default `portal`): `portal-web` (`roles/run.invoker` on `portal-controller` only; zero Spanner/coordinator IAM), `portal-controller` (`roles/spanner.databaseUser` on the portal DB only, `roles/cloudtasks.enqueuer` on the portal queue, `roles/iam.serviceAccountUser` on `portal-tasks`), `portal-worker` (zero Spanner IAM; `roles/run.invoker` on `portal-controller` and `portal-mcp` via `mcp_agent_bindings`, plus `roles/aiplatform.user`), `portal-tasks` (`roles/run.invoker` on `portal-worker` only), `portal-sched` (`roles/run.invoker` on `portal-controller` only), and `portal-sink` (zero Spanner IAM; `roles/run.invoker` on `portal-controller` only; invoked by the portal database's Retcon runtime SA).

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
   - Run all seven read-only checks below against each target database (or run `retcon retire-actions` in default dry-run mode once M11.5 is built). Cutover is **BLOCKED** unless every check returns zero rows/count (or every unresolvable action is explicitly reconciled and acknowledged in Step 3).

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

## Identity-Aware Proxy (IAP) & Local Dashboard Dev

`modules/retcon` enables Cloud Run native IAP (`iap_enabled = true`), grants the project's IAP service agent (`service-<PROJECT_NUMBER>@gcp-sa-iap.iam.gserviceaccount.com`) `roles/run.invoker` on `retcon-dashboard`, and grants each principal in `dashboard_iap_members` `roles/iap.httpsResourceAccessor`.

Before first deploy, configure the project's **OAuth consent screen** (APIs & Services > OAuth consent screen). Cloud Run's Google-managed OAuth client restricts access to the same Google Cloud organization; standalone projects require a custom OAuth client on IAP.

For local dashboard development without IAP, see [dashboard/README.md](../dashboard/README.md).

## Least-Privilege IAM Model

Every IAM binding in `modules/retcon` and `modules/retcon-build` is non-authoritative (`*_iam_member`):

| Service Account | Permissions |
| :--- | :--- |
| `retcon-coordinator` | `roles/iam.serviceAccountTokenCreator` on each `retcon-db-<id>` SA only (zero direct Spanner IAM). |
| `retcon-db-<id>` (one per DB) | `roles/spanner.databaseUser` on database `<id>` only; `roles/pubsub.publisher` on Retcon topics. (With `smoke_fixtures = true`, also `roles/run.invoker` on `retcon-smoke-sink`, `roles/secretmanager.secretAccessor` on `retcon-sink-token`, and `roles/workflows.invoker`.) |
| `retcon-dashboard` | `roles/run.invoker` on `retcon-coordinator` only (zero Spanner IAM). |
| `retcon-scheduler` | `roles/run.invoker` on `retcon-coordinator` and each `retcon-guard-<id>` job. |
| `retcon-guard` | `roles/spanner.databaseUser` on guard-enabled databases; `roles/run.invoker` on `retcon-coordinator`. |
| `retcon-mcp` | `roles/spanner.databaseUser` on its single configured target database only. |
| Agent service accounts (`mcp_agent_bindings`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` only, scoped to the bound agent ID patterns and step kinds (D29, D30). |
| `retcon-smoke-agent` (`smoke_fixtures = true`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` bound to `mcp-smoke-*` (`AGENT` only). `coordinator_invokers` receive `roles/iam.serviceAccountTokenCreator` on this SA for deployed smoke tests. |
| `retcon-build` | `roles/artifactregistry.writer` on the Retcon AR repo; `roles/storage.objectViewer` on the build source bucket; `roles/logging.logWriter`. |

## Expected Running Cost

Approximate ongoing costs in `europe-west1` (verify current regional pricing in the GCP Pricing Calculator):

- **Cloud Spanner Enterprise (200 PU regional)**: ~$1.30–$1.50/hr (~$950–$1,100/mo; delete with `./infra/spanner-delete.sh` when not needed).
- **Cloud Run worker pools (`retcon-detector-<db>` + `retcon-dispatcher-<db>`, 1 vCPU / 512 MiB each)**: ~$0.10/hr per pool (~$0.40/hr or ~$290/mo for two databases / four pools), or **$0/hr** after `./infra/teardown.sh --pause`.
- **Cloud Run services (`retcon-coordinator`, `retcon-dashboard`, `retcon-mcp`, `retcon-smoke-sink`)**: scale to zero when idle (negligible).
- **Cloud Run guard jobs, Cloud Scheduler, Pub/Sub, Secret Manager, Workflows, Artifact Registry, GCS buckets**: negligible for PoC/demo volumes.
