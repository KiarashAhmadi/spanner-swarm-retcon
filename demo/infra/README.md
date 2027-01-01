# Demo & Cloud Support Portal Infrastructure

The interactive Cloud Support Portal deploys its own isolated Retcon services by calling the reusable [Retcon Terraform module](../../infra/terraform/modules/retcon) directly. It does **not** deploy `infra/terraform/live/runtime` first or consume its state.

Keep your settings in the git-ignored `.env`, `retcon.yaml` and `*.tfvars` files, so that project IDs, instance names, emails and credentials stay out of Git. For the short version of this guide, see the [demo README](../README.md).

## Layout

```text
demo/infra/
  terraform/live/support-portal/  Portal Terraform root (GCS backend prefix: retcon/support-portal)
    main.tf                       Wraps ../../../../../infra/terraform/modules/retcon + portal services
    variables.tf                  Portal inputs (budgets, models, IAP, queue, catalog revision)
    outputs.tf                    Service URLs, service accounts, digests, and operational state
    versions.tf                   Terraform >= 1.10.0, GCS backend block, google ~> 8.12
  build-images.sh                 Five-image Cloud Build command
  portal_inputs.py                Image staging, fingerprints, manifest and bootstrap inputs
  portal_plan.py                  Portal targets, operational outputs, catalog refresh and seeding
  portal-dev.sh                   Maintainers' helper for a long-lived development stack (docs/maintaining.md)
  portal-deploy.sh                Full, preview, and incremental portal deployment wrapper
  portal-teardown.sh              Pause and destroy wrapper (with optional verified DB drop)
  support-portal.example.yaml     Declarative manifest for the 13 portal tables + customer_links
  support-swarm.example.yaml      Standalone support swarm manifest for the demo CLI
```

To deploy Retcon for your own database, use the generic [infra/retcon.example.yaml](../../infra/retcon.example.yaml) and [infra/README.md](../../infra/README.md) instead of the demo manifests here.

## Prerequisites & Shared Dependencies

1. Follow [Prerequisites & Environment Variables](../../infra/README.md#prerequisites--environment-variables) and [Step 1: Cloud Spanner Enterprise Instance](../../infra/README.md#step-1-cloud-spanner-enterprise-instance) first. You need Bash, `gcloud`, Terraform (`>= 1.10.0`), Go, Python 3, and `uv`, plus Application Default Credentials and the project's OAuth consent screen for Cloud Run IAP.
2. Set `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE`, and check that they name the project and instance you intend. Export `CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"` and pass `--project="$RETCON_SPANNER_PROJECT"` to any `gcloud` command you run yourself, so that nothing falls back to the CLI's default project.
3. The portal uses the shared build root and generic helpers directly, not the standalone runtime build command. Default portal runs reuse and guard-apply `infra/terraform/live/build`. Isolated runs (non-default `RETCON_TFSTATE_PREFIX`) require that shared build infrastructure to already exist and never modify it; see [isolated stacks](../../infra/README.md#isolated-stacks).
4. The build, deploy and teardown commands can run from any working directory: they resolve shared tooling from the repository root and portal files (`terraform/live/support-portal` and `support-portal.example.yaml`) from `demo/infra/`.

The default targets are `name_prefix = "portal"`, database `support-portal` and state prefix `retcon/support-portal`. To run a second portal beside that one, use an [isolated portal stack](#isolated-portal-stacks).

## Container Images

The portal deploys five digest-pinned images built in Google Cloud Build (no local Docker): the three core Retcon images (`controlplane`, `dashboard`, `mcp`) plus `portal-backend` (`demo/cloudbuild.yaml`) and `portal-web` ([demo/portal/cloudbuild.yaml](../portal/cloudbuild.yaml), built from the independent Go proxy and SPA in `demo/portal/`). The companion operator dashboard uses the standard `dashboard` image. The two web services have separate binaries and do not select a mode at startup.

```bash
# Choose one command from the repository root:
./demo/infra/build-images.sh --with-portal --env  # all five (also the default without --with-portal)
./demo/infra/build-images.sh --portal-only        # portal-backend and portal-web only
./demo/infra/build-images.sh --images portal-web,mcp --concurrency 1  # explicit subset, serial
```

Use only one selection flag. The default concurrency is two. Relative `--fingerprints-out` and `--digests-out` paths resolve from the caller's working directory; results are written only after all builds succeed. The standalone `./infra/build-images.sh` accepts only the three core images and rejects portal flags and image names.

When pre-building with `--env` before `--skip-build`, export `CONTROLPLANE_IMAGE`, `DASHBOARD_IMAGE`, and `MCP_IMAGE` as `RETCON_CONTROLPLANE_IMAGE`, `RETCON_DASHBOARD_IMAGE`, and `RETCON_MCP_IMAGE`; `PORTAL_BACKEND_IMAGE` and `PORTAL_WEB_IMAGE` already match. Supply all five immutable `@sha256:...` digests for `--skip-build` applies (see [Step 4](../../infra/README.md#step-4-building-images--deploying-deploysh--teardownsh)).

[portal_inputs.py](portal_inputs.py) stages `portal-web` only from `demo/portal/` and excludes both `demo/infra/` and `demo/portal/` from `portal-backend` staging. Changing the portal UI does not change the operator image, or vice versa. [portal_plan.py](portal_plan.py) maps that image to both controller and worker, maps `portal-web` to the web service, and handles operational outputs, catalog markers and seed requests.

**Which changes require a full deployment?** The portal fingerprints its own build command, deploy wrapper and two Python helpers, not `infra/build-images.sh` or `infra/deploy.sh`. Changing a portal wrapper affects only the portal. Changing a shared Terraform module, the build root or one of the three shared helpers (`infra/deploy-common.sh`, `infra/deploy_inputs.py`, `infra/deploy_plan.py`) invalidates both stacks' incremental baselines.

## Declarative Manifests

- **[support-portal.example.yaml](support-portal.example.yaml):** Used directly by `portal-deploy.sh`. Declares all 13 tracked portal tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory`, `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`, `Payments`, `LoyaltyLedger`, `Fulfillments`) with `tracking: inline`, `policy: MVCC_RESTORE`, and `clean_view: true`; the `refund-velocity` preview guard; and the `customer_links` named query (`run_customer_links`, `max_rows: 200`).
- **[support-swarm.example.yaml](support-swarm.example.yaml):** Separate `support-swarm` database for [running just the agents](../../docs/demo-details.md#run-only-the-agents). Includes the `demo_customer_tier` and `demo_support_links` named queries used by the CLI. That workload seeds its own data and leaves it in place, so give it a database of its own, not the portal's.

## Isolated portal stacks

A second portal beside the default one follows the [isolated stack procedure](../../infra/README.md#isolated-stacks) and is protected by an [ownership record](../../infra/README.md#ownership-records-and-cleanup). Give it its own `RETCON_TFSTATE_PREFIX`, `RETCON_PORTAL_PREFIX` and `RETCON_PORTAL_DATABASE`, and set `RETCON_SPANNER_INSTANCE` explicitly. The state prefix must not equal or overlap `retcon/build`, `retcon/runtime` or `retcon/support-portal`, and the database must not be the default `support-portal`. Set the seed invoker list explicitly and keep it identical across pause and resume. If you need a custom queue, set `TF_VAR_work_queue_name` when you reserve. Later runs can omit it to keep the live queue, and a conflicting value stops the operation.

Preview with `./demo/infra/portal-deploy.sh --plan-only` and five immutable digests. Preview never writes an ownership record. After reviewing it, clear the preview-only overrides and run `./demo/infra/portal-deploy.sh --reserve-ownership` for the first full rollout. The wrapper checks for an unused GCS prefix, records `reserved` and verifies empty state. With bootstrap enabled, reservation and reserved retries also require `gcloud spanner databases describe` to confirm `NOT_FOUND`: an existing database, a 403 or an uncertain result stops the deployment. The record becomes `active` before bootstrap or the first apply, not after success.

`--reserve-ownership` cannot be combined with `--plan-only` or `--incremental`, or repeated for an active stack. `--skip-bootstrap` is for a database this stack already bootstrapped, not a way to adopt an existing one. Keep the same state directory and, if you supplied one, the same `RETCON_OWNERSHIP_FILE` for reruns and cleanup.

On a fresh GCS prefix, `terraform init` during `--plan-only` can write an empty `default.tfstate` with `serial: 1`; repeat previews leave it unchanged. `--reserve-ownership` accepts an empty prefix or only this initial file (`version: 4`, `serial: 0` or `1`, `resources: []`, `outputs: {}`). It rejects serials of 2 or higher, nonempty resources or outputs, extra objects or locks, and unreadable state.

## Commands

Run from the repository root (or invoke the scripts directly from any working directory):

```bash
./demo/infra/portal-deploy.sh                 # repeat full rollout of the owned stack (or: make portal-deploy)
./demo/infra/portal-deploy.sh --plan-only     # read-only preview (preserves custom queue, shows pending builds/refresh & staged intake transitions)
./demo/infra/portal-deploy.sh --incremental   # opt-in repeat image-only update (preserves live intake, schedule, catalog revision & custom queue)
./demo/infra/portal-deploy.sh --skip-build --skip-bootstrap --enable-intake  # explicit 5 immutable digests (clears local baseline)
./demo/infra/portal-teardown.sh --pause       # or: make portal-pause (pauses schedules + queue, disables intake, retains mcp_catalog_revision)
./demo/infra/portal-teardown.sh --destroy     # destroys demo/infra/terraform/live/support-portal only; pass --drop-database to also drop the owned DB
```

Full `portal-deploy.sh` flags: `--reserve-ownership` (isolated only), `--skip-build`, `--skip-bootstrap`, `--enable-intake`, `--allow-deletions`, `--concurrency <n>`. Both `infra/terraform/live/build` (when initialized on non-isolated runs) and `demo/infra/terraform/live/support-portal` run with `-detailed-exitcode` and abort on deletions or replacements unless `--allow-deletions` (or `RETCON_ALLOW_DELETIONS=true`) is set.

Both `portal-deploy.sh` and `portal-teardown.sh` share the repository-relative default state directory (`.retcon/deploy-state/`), caller-relative `RETCON_DEPLOY_STATE_DIR` override, catalog-refresh marker keys, and per-root `TF_DATA_DIR` derivation.

## Full Deployment Sequence

1. **State bucket & build root:** Ensure (or, for a non-default `RETCON_TFSTATE_PREFIX`, verify without modifying) the GCS state bucket, IAP service identity, and `infra/terraform/live/build`.
2. **Image digests:** Build via Cloud Build or validate the five supplied `@sha256:...` digests.
3. **Bootstrap database:** Run `uv run retcon-portal-bootstrap`. If the database is absent, bootstrap creates it with `schema/migrations/0001_retcon_core.sql`, `demo/schema/support_swarm.sql`, and `demo/schema/support_portal.sql`, plus `portal.Meta` ownership metadata. On existing databases, `--seed-only` checks ownership without writing tracked seed data.
4. **Apply Terraform (intake restricted):** Guard-apply `demo/infra/terraform/live/support-portal` with `intake_enabled = false` until catalog refresh and seeding succeed.
5. **Apply catalog manifest:** Run `retcon apply -f demo/infra/support-portal.example.yaml --apply --json`.
6. **Refresh MCP & seed:** Update `mcp_catalog_revision` (`r<seq>-<digest16>`) via Terraform **only** when DDL or MCP-relevant catalog metadata changes (excluding guard rules), strictly **after** metadata changes and **before** seeding or enabling intake. An atomic local marker (`catalog-refresh-*.json` in `.retcon/deploy-state/`) guards interrupted refreshes so the next full rollout retries them and `--incremental` stays blocked until cleared. On repeat no-op rollouts, `mcp_catalog_revision` stays stable and MCP is not restarted. Then call `POST /internal/seed` on the controller.
7. **Enable intake & resume queue:** Finalize `intake_enabled` and, when `PORTAL_SCHEDULES_PAUSED=false`, run `gcloud tasks queues resume`. A resume failure aborts the rollout unless `gcloud tasks queues describe` confirms the queue state is `RUNNING`.

`--skip-bootstrap` skips DB creation/ownership checks and controller seeding, **not** `retcon apply`; use it only against a verified, already-bootstrapped database. It leaves `intake_enabled = false` unless paired with `--enable-intake`.

### Preview, Incremental Updates, and Rollback

Shared rules live in [Preview, Incremental Updates, and Rollback](../../infra/README.md#preview-incremental-updates-and-rollback). Portal-specific rules:

- **Preview:** Supply all five immutable digests or use live Terraform outputs. `--plan-only` never submits builds, applies changes, seeds data, resumes the queue or clears a pending refresh.
- **Prerequisites:** `--incremental` requires a live stack exposing `mcp_catalog_revision` (non-empty), `intake_enabled`, `schedules_paused`, `queue_name`, and all five immutable `*_image` outputs, with no pending catalog-refresh marker. Otherwise run one reviewed full rollout first.
- **Flags & schedule state:** `--incremental` rejects `--skip-build`, `--skip-bootstrap`, `--enable-intake`, `--allow-deletions`, and `--plan-only`. Omit `PORTAL_SCHEDULES_PAUSED` during `--incremental` to preserve paused or unpaused state; passing an override that differs from live outputs fails closed.
- **Image-only updates:** A `portal-backend` change must update both controller and worker. The saved plan must contain only expected in-place image changes, matching image outputs and permitted status fields. A change to the manifest, schema or bootstrap/seed inputs requires a full rollout. A full `--skip-build` deployment clears the baseline; supplied digests alone do not verify source inputs.
- **Baseline handling with `--skip-bootstrap`:** A full deploy with `--skip-bootstrap` keeps the local baseline only when `bootstrap_seed` and `schema` inputs already match a verified baseline; otherwise it clears the baseline so unexecuted bootstrap or seed edits cannot later use `--incremental`.
- **Rollback:** Supply all five previous immutable `@sha256:...` digests, preview with `--skip-build --plan-only`, then run `./demo/infra/portal-deploy.sh --skip-build --skip-bootstrap --enable-intake` (or omit `--enable-intake` to keep intake disabled) to restore container images without re-seeding.

## Access, Environment Variables & IAM

In addition to `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, `RETCON_REGION`, `RETCON_TFSTATE_BUCKET`, `RETCON_INVOKER_EMAIL`, and `RETCON_DEPLOY_STATE_DIR` (see [infra/README.md](../../infra/README.md#prerequisites--environment-variables)):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `RETCON_PORTAL_DATABASE` | `support-portal` | Dedicated portal Spanner database ID. |
| `RETCON_PORTAL_PREFIX` | `portal` | Terraform `name_prefix` (2–15 chars matching `[a-z][a-z0-9-]`). |
| `RETCON_TFSTATE_PREFIX` | `retcon/support-portal` | GCS backend prefix. Non-default values require non-default `RETCON_PORTAL_PREFIX` and `RETCON_PORTAL_DATABASE`, use a root-scoped `TF_DATA_DIR`, and leave shared build/bucket/IAP untouched. |
| `PORTAL_ENABLE_IAP` | `true` | Enable Cloud Run native IAP on `portal-web` and companion `portal-dashboard`. |
| `PORTAL_SCHEDULES_PAUSED` | `false` | Pause Cloud Scheduler jobs (omit during `--incremental` to preserve live state). |
| `PORTAL_STAFF_USERS` | `RETCON_INVOKER_EMAIL` | Comma-separated IAP principals granted access to `portal-web`. |
| `PORTAL_SUPERVISOR_EMAILS` | `RETCON_INVOKER_EMAIL` | Comma-separated verified emails assigned the `supervisor` role in `portal-web`. |
| `PORTAL_OPERATOR_USERS` | `PORTAL_STAFF_USERS` | Comma-separated IAP principals for companion `portal-dashboard`. |
| `PORTAL_SEED_INVOKERS` | `PORTAL_SEED_IMPERSONATE_SA` or `RETCON_INVOKER_EMAIL` | Comma-separated `user:` or `serviceAccount:` principals allowed to invoke `POST /internal/seed` (empty fails closed; neither web nor worker may seed). |
| `PORTAL_SEED_IMPERSONATE_SA` | *(unset)* | Optional service account email impersonated when calling `POST /internal/seed`. |
| `PORTAL_ALLOW_WEB_IMPERSONATION` | `false` | Grants `extra_invokers` Token Creator on `<prefix>-web` if enabled. Off by default; IAP is the normal way in. |

Additional Terraform inputs (such as `work_queue_name` for overriding `<prefix>-work` within GCP's 7-day queue-name tombstone window, attempt budgets, concurrency, and Gemini model IDs) are documented in [variables.tf](terraform/live/support-portal/variables.tf).

### Least-Privilege Portal Service Accounts

All portal service accounts are prefixed with `name_prefix` (default `portal`). Companion Retcon service accounts created by `module.retcon` follow the [platform IAM model](../../infra/README.md#least-privilege-iam-model).

- **`portal-web`:** `roles/run.invoker` on `portal-controller` only; zero Spanner or coordinator IAM.
- **`portal-controller`:** `roles/run.invoker` on `portal-mcp` for `IMPORT` and `HUMAN` turns (`portal-seed`, `portal-intake`, `portal-rush-seed`, `portal-vip-seed`, `human-*`), `roles/spanner.databaseUser` on the portal DB only (operational reads and untracked `portal.*` writes), `roles/cloudtasks.enqueuer` on the portal queue, and `roles/iam.serviceAccountUser` on `portal-tasks`.
- **`portal-worker`:** zero Spanner IAM; `roles/run.invoker` on `portal-controller` and `portal-mcp` (`AGENT`-only via `mcp_agent_bindings`), plus `roles/aiplatform.user`.
- **`portal-tasks`:** `roles/run.invoker` on `portal-worker` only.
- **`portal-sched`:** `roles/run.invoker` on `portal-controller` only.

## Pause, Resume & Teardown

For an isolated target, preview first with `./demo/infra/portal-teardown.sh --pause --plan-only` or `./demo/infra/portal-teardown.sh --destroy --plan-only` (include `--drop-database` in the preview if intended). Neither preview applies changes, pauses the queue, drops data or changes ownership. Review the plan and original targets. Without `--plan-only` the wrapper checks a freshly saved plan against ownership before applying. Pause permits scheduler and controller intake changes, not unrelated service or IAM updates.

- **Pause:** Run `./demo/infra/portal-teardown.sh --pause` (or `make portal-pause`). It applies `schedules_paused = true` and `intake_enabled = false`, pauses the Cloud Tasks queue, and retains the deployed `mcp_catalog_revision` so pausing and resuming do not trigger an unrelated MCP restart. Pausing does not stop Cloud Spanner provisioned capacity charges.
- **Resume:** Re-run `./demo/infra/portal-deploy.sh` (or `./demo/infra/portal-deploy.sh --skip-bootstrap --enable-intake` on a verified, already-seeded database) to restore schedules, intake, and the Cloud Tasks queue.
- **Destroy:** Run `./demo/infra/portal-teardown.sh --destroy`. It destroys only `demo/infra/terraform/live/support-portal` and never touches `infra/terraform/live/runtime`, `infra/terraform/live/build`, the state bucket, or the Spanner instance. Pass `--drop-database` to also drop the portal database after verifying `portal.Meta` has `owner = 'support-portal'`. The database must match the record before Terraform destruction; `portal.Meta` must confirm the owner before dropping. The `destroying` record remains for retries. For an isolated stack, once everything it created is confirmed gone, run [ownership release](../../infra/README.md#ownership-records-and-cleanup) with `--stack support-portal` and this stack’s bucket, prefix and state paths.

## After Deploying

Open the `portal_web_url` and `dashboard_url` Terraform outputs, sign in through IAP and [walk through a recovery](../../docs/demo-details.md#try-a-recovery). The [local checks](../../e2e/README.md#running) cover the wrappers' targeting and ownership rules without touching cloud resources.
