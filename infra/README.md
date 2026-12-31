# Deploying Retcon

This guide deploys Retcon to your own Google Cloud project. The Go control plane, the operator dashboard and the [Retcon MCP gateway](../mcp/README.md) run on Cloud Run, deployed with Terraform from immutable images built in Cloud Build. To see Retcon working on sample data first, deploy the [demo](../demo/README.md) instead. Its [Cloud Support Portal](../demo/infra/README.md) has its own database and Terraform root.

Keep your settings in the git-ignored `.env`, `retcon.yaml` and `*.tfvars` files, so that project IDs, instance names, emails and credentials stay out of Git.

## Prerequisites & Environment Variables

Run commands from the repository root with Bash, `gcloud`, Terraform (`>= 1.10.0`), Go, Python 3, and `uv` (portal bootstrap and tests). Both the Cloud CLI and Application Default Credentials need access to the intended project.

**Name the project explicitly.** The wrappers take the project from `RETCON_SPANNER_PROJECT`. Before you run anything that changes resources, check that the project, the Spanner instance, the Terraform state bucket and the databases in your manifest are the ones you intend. Load your settings (`set -a; source .env; set +a`), export `CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"`, and pass `--project="$RETCON_SPANNER_PROJECT"` to any `gcloud` command you run yourself, so that nothing falls back to the CLI's default project.

The steps below deploy one default stack. To run a second stack beside an existing one, see [Isolated stacks](#isolated-stacks).

Example settings for `.env`:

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

Start from [retcon.example.yaml](retcon.example.yaml), copy it to a git-ignored `retcon.yaml` at the repo root, and declare your target Spanner databases, tracked tables, per-table recovery policies (`MVCC_RESTORE`, `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`), `_Clean` views, guard SQL rules, and operator-registered named queries (`queries:`, synced to `retcon.NamedQueries` and exposed by `retcon-mcp` as `run_<name>`).

The example is a single-database, application-neutral onboarding sample using required environment placeholders with no defaults (`RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, and `RETCON_DATABASE`, failing closed when unset), one placeholder table (`ExampleItems`), and commented optional `guards:` and `queries:` examples. Replace `ExampleItems` with your own tables (and use distinct logical `id` values for multi-database setups). Existing private `retcon.yaml` files are never overwritten. The databases and business tables must already exist. `deploy.sh` reads the registry but does **not** run `retcon apply`. Preview schema and metadata changes, review the targets and plan, then apply:

```bash
(cd controlplane && go run ./cmd/retcon apply -f ../retcon.yaml --dry-run)
(cd controlplane && go run ./cmd/retcon apply -f ../retcon.yaml --apply)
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
  live/runtime/           Root config wrapping modules/retcon (prefix: retcon/runtime)
```

The [separate demo roots](../demo/infra/README.md) also call `modules/retcon` directly. Neither depends on a running standalone stack or its state.

### Reusable Runtime Module (`modules/retcon`)

Deploys the full Retcon control plane from digest-pinned container images (never touches Spanner DDL):

- **`retcon-coordinator`**: Cloud Run service (`min=0`, `max=2`, `/health` probes) configured with `RETCON_REGISTRY`. Has zero direct Spanner IAM; impersonates each per-database runtime service account via the IAM Credentials API (`iamcredentials.googleapis.com`). Its `/health:8080` startup probe keeps `initial_delay_seconds = 2`, `period_seconds = 5`, and `timeout_seconds = 3` with `failure_threshold = 42` (~212s window) to cover the coordinator's 180s startup-only retry budget for IAM impersonation propagation (no new IAM privileges; healthy startup latency is unchanged).
- **`retcon-dashboard`**: IAP-protected Cloud Run service (`iap_enabled = true`, `min=0`, `max=2`, `256Mi`) serving the operator SPA and reverse-proxying `/api/*` to the coordinator with OIDC and server-side identity stamping.
- **`retcon-mcp`**: Cloud Run service (`min=0`, `max=2`) exposing the Retcon Spanner MCP server over streamable HTTP at `/mcp` (`GET /health`). Required for every tracked caller, including trusted `IMPORT` and `HUMAN` writers. Supply `mcp_image` and select one registered database with `RETCON_MCP_DATABASE_ID` (defaults to the runtime's default database). The coordinator's multi-database registry does not make MCP a multi-database endpoint. Runs with `RETCON_MCP_AUTH_MODE=cloud-run` and trusts Cloud Run's IAM-validated ID token (preferring `X-Serverless-Authorization` over `Authorization`), so the module forbids `allUsers` and `allAuthenticatedUsers` in `mcp_invokers` and enforces per-principal `mcp_agent_bindings` (whose keys are automatically granted `roles/run.invoker`, with `RETCON` forbidden in `kinds`).
- **`retcon-guard-<db>` & Cloud Scheduler**: Per-database Cloud Run job (`guard -once`) and per-minute schedule, plus `retcon-coordinator-resume` invoking `POST /v1/resume`. Both obey `schedules_paused`.
- **Private networking & VPC-SC**: Supports `ingress` (`INGRESS_TRAFFIC_INTERNAL_ONLY` / `INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER`), Direct VPC egress (`vpc_egress`), an optional Private Service Connect endpoint for Google APIs (`vpc-sc` or `all-apis`) with a private Cloud DNS zone (`psc_google_apis`), and attachment of the project to an existing VPC Service Controls perimeter (`vpc_sc_perimeter_name`). See [examples/private/main.tf](terraform/examples/private/main.tf).

### Offline checks

The [local checks](../e2e/README.md#running) exercise the wrappers' ownership rules, plan refusal, teardown and standalone deployment with simulated tools. They need no cloud credentials and say nothing about a running deployment. If you run Terraform directly instead of through the wrappers, keep a separate `TF_DATA_DIR` for each root and backend.

## Step 4: Building Images & Deploying (`deploy.sh` / `teardown.sh`)

> **Images are built in Cloud Build.** You do not need Docker locally. `infra/build-images.sh` builds the three core images in Google Cloud Build and publishes them to Artifact Registry, and every deployment pins its images to immutable `@sha256:...` digests. A successful build deploys nothing: after deploying, check the Cloud Run revisions that are actually serving.

The commands below deploy the default stack. For a second stack beside it, follow [Isolated stacks](#isolated-stacks) instead. There, `--reserve-ownership` starts a **full deployment**, not a preview or a standalone reservation.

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

- **Read-only preview (`--plan-only`):** runs before any bucket/IAP changes, build-root apply, Cloud Build submission, or bootstrap. It only initializes Terraform, reads existing state outputs, prints pending image builds, distinguishes current deployed digests from newly supplied `RETCON_*_IMAGE` overrides, and runs `terraform plan -detailed-exitcode`. Every image must be a real immutable digest (`@sha256:<64-hex>`) from either environment variables or live Terraform outputs — `placeholder` values and mutable tags are rejected. Preview never builds images; run `./infra/build-images.sh --env` first when you need new digests.
- **Opt-in incremental update (`--incremental`):** for repeat code-only updates against an existing, verified deployment. Keep the default full command for first installs, dependency refreshes (input equality does not prove upstream base images or unpinned packages are unchanged), and configuration changes.
  - Compares working-tree inputs, configuration hashes (raw values are never stored), and live Terraform image outputs against the git-ignored local baseline record under `.retcon/deploy-state/` (override with `RETCON_DEPLOY_STATE_DIR`). Non-image hashing is scoped per stack: shared modules, `infra/terraform/live/build`, and shared helpers invalidate both stacks, while edits under `demo/infra/` affect only the portal stack. After deployment paths or inputs change, the first `--incremental` run may refuse an older baseline; run a reviewed full deployment to establish a new baseline rather than forcing an incremental update.
  - Rejects conflicting flags (`--skip-build`, `--allow-deletions`, `--plan-only`) and stops with a reason whenever any non-image input changed (Terraform, schema/migrations, manifest, `retcon` CLI sources, wrapper scripts, IAM/MCP bindings, or extra `TF_VAR_*` overrides). It never silently escalates to a full rollout.
  - Builds only changed images (zero submissions when unchanged), then validates the saved Terraform plan JSON structurally: only expected in-place container image updates (including `coordinator` and `guard[*]` for a control-plane change), matching `*_image` outputs, and allowlisted read-only Cloud Run status fields marked `after_unknown` are permitted. Replacements, deletions, creations, IAM edits, moved resources, and unexpected or unknown attribute changes abort before applying. No `-target` flags or direct `gcloud run` updates are used.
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

By default `./infra/teardown.sh` destroys both `live/runtime` and `live/build`, including the build infrastructure that other stacks in the project share. To remove one [isolated stack](#isolated-stacks), `--runtime-only` is mandatory. Preview with `--runtime-only --plan-only` and the configuration you deployed with. For an isolated stack the wrapper validates a saved destroy plan and asks for confirmation unless `--yes` is set. `--delete-database` drops **only** `RETCON_DATABASE`, and only when the ownership record names the same instance and physical database. It does not clean up a second database. See [Ownership records and cleanup](#ownership-records-and-cleanup).

## Cloud Support Portal

The interactive Gemini-powered Cloud Support Portal lives under `demo/infra/`. It has its own [build command](../demo/infra/build-images.sh), Terraform root (`demo/infra/terraform/live/support-portal`, which calls `infra/terraform/modules/retcon` directly without deploying `live/runtime` first), deployment wrappers (`demo/infra/portal-deploy.sh` and `demo/infra/portal-teardown.sh`, also exposed as `make portal-deploy` and `make portal-pause`) and manifest (`demo/infra/support-portal.example.yaml`). See [demo/infra/README.md](../demo/infra/README.md) for portal-specific commands, dependencies, access, rollout sequence, pause/resume, and teardown.

## Isolated stacks

An isolated stack is a second runtime deployed beside an existing one in the same project, with its own Terraform state, resource names and databases. Use one to try a change or a different configuration without touching a stack that is already running. It reuses the project's build infrastructure and never modifies it.

The wrappers protect each isolated stack with an [ownership record](#ownership-records-and-cleanup). `--reserve-ownership` is required for its first deployment, and later updates, pauses and teardown are checked against the record. The [demo deployments](../demo/infra/README.md) use separate state, databases and principals. Each stack is selected by environment variables, so give each its own shell and run one apply at a time.

1. **Check the shared resources.** Follow the [prerequisites](#prerequisites--environment-variables). The state bucket, Artifact Registry repository, build bucket and build service account must already exist. An isolated deployment leaves them, the bucket settings and the IAP service identity unchanged. Keep `psc_google_apis.enabled = false` and `vpc_sc_perimeter_name = ""` to avoid project-level collisions.
2. **Choose fresh names.** Export `RETCON_TFSTATE_BUCKET` and a fresh `RETCON_TFSTATE_PREFIX` such as `verify/<run>/runtime`. The prefix must not equal or overlap the shared `retcon/build`, the default `retcon/runtime` or any existing stack's prefix, and must not contain `..`, a leading or trailing `/`, or `//`. Set a unique `RETCON_NAME_PREFIX` (1–15 lowercase letters, digits or hyphens, starting with a letter, not `retcon`). Keep generated account IDs such as `<prefix>-db-<id>` within 30 characters, and avoid reusing the names of deleted stacks. The wrapper selects a dedicated `TF_DATA_DIR` per root and backend, and skips the build root.
3. **Prepare the databases.** Create the database and business tables for this stack. A stack name, state prefix or local file does not make an existing database part of it. Adapt [retcon.example.yaml](retcon.example.yaml) into a manifest of its own, set `manifest` to its absolute path and export `RETCON_DATABASE` for the example. For several databases, give each a distinct logical ID and physical target. Review the resolved mappings with `retcon registry -f "$manifest"` and the plan with `retcon apply -f "$manifest" --dry-run` before `retcon apply -f "$manifest" --apply`. Use this manifest, not the default `./retcon.yaml`.
4. **Preview with real digests.** Build in Cloud Build and [map the three digests](#step-4-building-images--deploying-deploysh--teardownsh). Set `RETCON_MCP_DATABASE_ID` to the logical ID of the single database served by MCP and review the plan. `--plan-only` can preview a fresh target without creating an ownership record.

```bash
export RETCON_MCP_DATABASE_ID="$RETCON_DATABASE"  # if using the example logical ID
./infra/deploy.sh --config "$manifest" --plan-only
```

On a new GCS prefix, `terraform init` during the first preview can write an empty `default.tfstate` with `serial: 1`. A repeat preview leaves it unchanged. `--reserve-ownership` requires an empty prefix or that file alone in its initial state (`version: 4`, `serial: 0` or `1`, `resources: []`, `outputs: {}`). A serial of 2 or higher, any resources or outputs, extra objects or locks, or unreadable state blocks reservation. A blocked reservation means the prefix has been used; deleting state to get past the check would defeat it.

5. **Reserve and deploy once.** After reviewing the preview, clear the preview-only digest overrides and run `./infra/deploy.sh --config "$manifest" --reserve-ownership`. The option is valid only for isolated stacks and conflicts with `--plan-only` and `--incremental`. Before building, the wrapper checks that the GCS prefix is unused, rejects collisions with sibling records and writes a `reserved` record. After resolving the images and initializing Terraform, it verifies empty outputs and an empty `terraform state list` before planning. Review the actual plan and final digests, since the full build may differ from the preview. The record becomes `active` before the first change is applied, so `active` does not mean the deployment succeeded.
6. **Check the deployment.** Compare the serving Cloud Run revisions, traffic, guard job images and applied configuration with the plan and digests you reviewed. For later updates, repeat the preview and use `--incremental` instead of `--reserve-ownership`, with the same `--config` and MCP ID. With nothing changed, it performs no builds or applies.

## Ownership records and cleanup

For each isolated stack, the runtime and portal wrappers keep a private JSON record (mode `0600`, written atomically) in `ownership/` under `RETCON_DEPLOY_STATE_DIR` (default `.retcon/deploy-state/`). The record is how a wrapper refuses to change or destroy a stack it did not create. Keep that directory in place and private for the life of the stack, including teardown. `RETCON_OWNERSHIP_FILE` overrides the record path relative to the caller's working directory. It does not replace the state directory, and the default location is preferable because sibling checks then see every reservation. The record is separate from Terraform state and from the incremental build baseline, and is not meant to be committed, edited by hand or recreated.

The record binds project, instance, region, root, backend bucket and prefix, resource prefix, logical-to-physical database mappings and stack-specific settings (runtime default and MCP database IDs, or portal queue). The wrappers compare resolved targets, caller overrides, live outputs and saved plans against it. They stop on conflicting `TF_VAR_*` settings, ambiguous aliases, foreign resources, or missing, damaged or mismatched evidence. An existing stack cannot be reserved again, and incremental updates and pauses require an `active` record. If a deployment was interrupted, compare what was actually created with its original scope before retrying.

**Cleanup.** Preview with `./infra/teardown.sh --runtime-only --config "$manifest" --plan-only`, using the same environment, root and inputs as the deployment. This also works after a failed deployment. Review every target, then repeat without `--plan-only` to validate and apply a freshly saved destroy plan. The wrapper keeps the record in `destroying` state so that cleanup can be retried. Tearing down an isolated stack leaves the shared `live/build` root, other stacks, the state bucket and the Spanner instance alone. Afterwards, confirm that everything the stack created is gone, including its databases: `--delete-database` covers only `RETCON_DATABASE`.

**Release.** Once cleanup is confirmed, release the record. `ownership release` deletes a local record, not cloud resources. It refuses `active` records. Release an unused `reserved` record only when no resources remain. From the repository root, with the same exported bucket and prefix:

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
| Agent service accounts (`mcp_agent_bindings`) | Zero Spanner IAM; `roles/run.invoker` on `retcon-mcp` only, scoped to the bound agent ID patterns and step kinds. |
| `retcon-build` | `roles/artifactregistry.writer` on the Retcon AR repo; `roles/storage.objectViewer` on the build source bucket; `roles/logging.logWriter`. |

For portal-specific service accounts (`portal-web`, `portal-controller`, `portal-worker`, `portal-tasks`, `portal-sched`), see [demo/infra/README.md](../demo/infra/README.md#least-privilege-portal-service-accounts).

## Expected Running Cost

Use the [Google Cloud Pricing Calculator](https://cloud.google.com/products/calculator) for your region and workload. Include:

- **Spanner:** 200 processing units for the example regional Enterprise instance, plus storage. Neither pausing schedules nor tearing down a stack stops provisioned capacity charges: the instance keeps running until you delete it.
- **Runtime:** Cloud Run requests, guard jobs, scheduled invocations and, for the portal, Cloud Tasks. Services with zero minimum instances can scale to zero between requests.
- **Builds and development:** Cloud Build, Artifact Registry, Cloud Storage and any Vertex AI model calls. The [demo walkthrough](../docs/demo-details.md#try-a-recovery) says which steps call Gemini.
