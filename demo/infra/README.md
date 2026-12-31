# Demo & Cloud Support Portal Infrastructure

This directory owns two independent deployments: the interactive Cloud Support Portal and the [swarm smoke fixture](#isolated-swarm-smoke-fixture) ([D33, D41, D42](../../docs/decisions.md)). The portal deploys its own isolated Retcon services by calling the reusable [Retcon Terraform module](../../infra/terraform/modules/retcon) directly. It does **not** deploy `infra/terraform/live/runtime` first or consume its state.

Never commit real GCP project IDs, instance names, emails, credentials, or internal URLs. Keep local settings in git-ignored `.env`, `retcon.yaml`, and `*.tfvars` files.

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
  portal-deploy.sh                Full, preview, and incremental portal deployment wrapper
  portal-teardown.sh              Pause and destroy wrapper (with optional verified DB drop)
  support-portal.example.yaml     Declarative manifest for the 10 portal tables + customer_links
  support-swarm.example.yaml      Two-database demo fixture for M5 and manifest checks
  swarm-smoke.example.yaml        Single run-owned database for deployed swarm tests
  terraform/live/swarm-smoke/     Standalone swarm fixture with a dedicated MCP caller
```

For standalone customer onboarding, use the generic [infra/retcon.example.yaml](../../infra/retcon.example.yaml) and [infra/README.md](../../infra/README.md) instead of the demo manifests here.

## Prerequisites & Shared Dependencies

1. Follow [Prerequisites & Environment Variables](../../infra/README.md#prerequisites--environment-variables) and [Step 1: Cloud Spanner Enterprise Instance](../../infra/README.md#step-1-cloud-spanner-enterprise-instance) first. You need Bash, `gcloud`, Terraform (`>= 1.10.0`), Go, Python 3, and `uv`, plus Application Default Credentials and the project's OAuth consent screen for Cloud Run IAP.
2. Verify `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE` against your private `.env` and backend configuration, export `CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"`, and pass `--project="$RETCON_SPANNER_PROJECT"` to `gcloud`. Never rely on an ambient CLI default project.
3. The portal uses the shared build root and generic helpers directly, not the standalone runtime build command. Default portal runs reuse and guard-apply `infra/terraform/live/build`. Isolated runs (non-default `RETCON_TFSTATE_PREFIX`) require that shared build infrastructure to already exist and never modify it; see [isolated run-owned verification stacks](../../infra/README.md#isolated-run-owned-verification-stacks-m132m136).
4. The build, deploy and teardown commands can run from any working directory: they resolve shared tooling from the repository root and portal files (`terraform/live/support-portal` and `support-portal.example.yaml`) from `demo/infra/`. No forwarding scripts or symlinks remain under `infra/`.

Default targets (`name_prefix = "portal"`, database `support-portal`, state prefix `retcon/support-portal`) are **not** a disposable test stack.

> **Relocated Terraform root (D41):** Moving the root out of `infra/terraform/` into `demo/infra/terraform/live/support-portal` preserves the `retcon/support-portal` GCS backend prefix, `module "retcon"` label, provider constraints, service names, resource addresses, and outputs. Do not rename modules, move state, or import resources. When operating an existing stack from the relocated directory, reinitialize Terraform with its intended `-backend-config` bucket and prefix; do **not** copy an old `.terraform/` cache. If you previously used git-ignored root-local variable files (such as `terraform.tfvars` or `*.auto.tfvars`), supply those inputs explicitly at the new location.

## Container Images

The portal deploys five digest-pinned images built in Google Cloud Build (no local Docker, [D38](../../docs/decisions.md)): the three core Retcon images (`controlplane`, `dashboard`, `mcp`) plus `portal-backend` (`demo/cloudbuild.yaml`) and `portal-web` ([demo/portal/cloudbuild.yaml](../portal/cloudbuild.yaml), built from the independent Go proxy and SPA in `demo/portal/`). The companion operator dashboard uses the standard `dashboard` image. The two web services have separate binaries and do not select a mode at startup.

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

- **[support-portal.example.yaml](support-portal.example.yaml):** Used directly by `portal-deploy.sh`. Declares all 10 tracked portal tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory`, `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`) with `tracking: inline`, `policy: MVCC_RESTORE`, and `clean_view: true`; the `refund-velocity` preview guard; and the `customer_links` named query (`run_customer_links`, `max_rows: 200`).
- **[support-swarm.example.yaml](support-swarm.example.yaml):** Two-database fixture (`support-swarm` and `brownfield-db`) for the M5 demo, integration and manifest checks. Not the deployed runtime smoke manifest.
- **[swarm-smoke.example.yaml](swarm-smoke.example.yaml):** Single run-owned database for the deployed swarm, with six tracked tables, the `refund-velocity` guard and `customer_links`, `demo_customer_tier` and `demo_support_links`.

## Isolated swarm smoke fixture

The [swarm-smoke root](terraform/live/swarm-smoke/) calls the reusable Retcon module directly. It does **not** use the portal or runtime wrappers, manage databases or share either stack's state. Use a fresh shell with the verified project and an independent private inventory of ownership and actual creations. Never use the standalone A/B databases or the portal database.

1. Reserve a fresh short `name_prefix` (at most 15 characters, neither `portal` nor `retcon`), a separate database, a unique backend prefix and a root-specific `TF_DATA_DIR`. Prove absence first. Keep generated account IDs under the 30-character limit. Never reuse a deleted stack's names.
2. Create the run-owned database with core migrations and [support_swarm.sql](../schema/support_swarm.sql). Set `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE` and `RETCON_DATABASE` to its verified scope. Inspect `retcon registry` and `retcon apply --dry-run` with `-f demo/infra/swarm-smoke.example.yaml`, review the resolved database, then apply that manifest before MCP startup.
3. Initialize the root with the verified GCS bucket and isolated prefix via `-backend-config`. Supply [variables](terraform/live/swarm-smoke/variables.tf) explicitly: `project_id`, `region`, `name_prefix`, `spanner_instance`, `spanner_database`, and verified `controlplane_image`, `dashboard_image`, `mcp_image` digests. Keep IAP enabled and scope `dashboard_iap_members` and `coordinator_invokers` to authorized operators. The latter can mint tokens for `<prefix>-smoke-demo`, which has no Spanner IAM and only the 21 demo agent patterns on MCP.
4. Review and apply only a saved plan for this root. Confirm live revisions match the pinned images, inspect the [outputs](terraform/live/swarm-smoke/outputs.tf) and run [the scripted smoke test](../../e2e/README.md#deployed-swarm). Set `RETCON_SMOKE_DEMO_EMAIL` from `smoke_demo_email`. `make smoke-demo-scripted` uses real Cloud Run and Spanner, but makes no Gemini calls. `RETCON_DEMO_ALLOW_PAID=true make smoke-demo-gemini` is a separate paid opt-in.
5. On success or failure reconcile the run inventory, review a saved destroy plan using the same root, state and inputs, and remove only proven run-owned resources. Verify teardown, then drop only this fixture's database. Do not use either deployment wrapper to destroy the fixture.

## Isolated portal ownership

Use the [private ownership procedure](../../infra/README.md#private-ownership-and-cleanup) with a separate `RETCON_TFSTATE_PREFIX`, `RETCON_PORTAL_PREFIX`, `RETCON_PORTAL_DATABASE` and explicit `RETCON_SPANNER_INSTANCE`. Reject default or overlapping backend prefixes, including `retcon/build`, `retcon/runtime` and `retcon/support-portal`, and never target the default `support-portal` database. Set the seed invoker list explicitly and keep it identical across pause and resume. If a custom queue is needed, set `TF_VAR_work_queue_name` at reservation; later runs can omit it to retain the live queue. A conflicting value must stop the operation.

Preview with `./demo/infra/portal-deploy.sh --plan-only` and five immutable digests. After review, clear preview-only overrides and run `./demo/infra/portal-deploy.sh --reserve-ownership` for the first full isolated rollout. It checks for an unused GCS prefix, records `reserved` and verifies empty state. With bootstrap enabled, reservation and reserved retries also require `gcloud spanner databases describe` to confirm `NOT_FOUND` before proceeding. An existing database, a 403 or an uncertain result stops the deployment. The record becomes `active` before bootstrap or the first apply, not after success. Never use `--skip-bootstrap` to adopt an unowned database. Do not combine reservation with `--plan-only` or `--incremental` or repeat it for an active stack. Keep the same state directory and, if supplied, `RETCON_OWNERSHIP_FILE` for reruns and cleanup. Preview never writes an ownership record.

On a fresh GCS prefix, `terraform init` during `--plan-only` can write an empty `default.tfstate` with `serial: 1`; repeat previews leave it unchanged. `--reserve-ownership` accepts an empty prefix or only this initial file (`version: 4`, `serial: 0` or `1`, `resources: []`, `outputs: {}`). It rejects serials of 2 or higher, nonempty resources or outputs, extra objects or locks, and unreadable state.

## Persistent development stack

[D43](../../docs/decisions.md) designates **one isolated, non-default portal stack** for everyday development. It includes Retcon and the demo. Keep it running between tasks. This is not permission to take over an existing deployment or use the default database. Until [M15](../../tasks/m15-faster-verification.md) adds tooling, use the existing wrappers manually:

1. **First deployable task:** Complete [prerequisites](#prerequisites--shared-dependencies). Choose unused names and a private state prefix as in [isolated portal ownership](#isolated-portal-ownership). Keep the designation, inputs, state directory and ownership record private and stable. Preview, review and reserve once. Complete the [full deployment](#full-deployment-sequence), including bootstrap and seed. Missing or conflicting evidence for an existing target is a stop, not permission to re-reserve.
2. **Repeat:** Coordinate one updater at a time. Verify the project, instance, backend, private record, live outputs and database. Inspect `./demo/infra/portal-deploy.sh --plan-only` and the source inputs. For a verified image-only change use `./demo/infra/portal-deploy.sh --incremental`. If already current, do nothing. For non-image changes or stale baselines, inspect the reason and review the full rollout separately. Do not force an incremental update.
3. **Reset if needed:** Data, the dedicated database and even this stack may be replaced without another owner approval. Follow [teardown](#pause-resume--teardown) including ownership checks, plan review, confirmation, cleanup verification and release before a fresh reservation. Do not touch the shared build root, state bucket, instance, default targets or unrelated resources. Restore seed data, intake, queue and schedules; communicate any changed URLs privately.
4. **Verify:** Match the five immutable images to live serving revisions and guard job, check the applied schema and configuration, and demonstrate the changed behavior. A small real-Gemini scenario within configured budgets is authorized when needed, not on every update. Before finishing confirm the live inputs match pushed `main`. Report failures and leave the task open until reconciled. Do not pause or destroy this stack after ordinary verification.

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
- **First incremental after the split (D41–D42):** Moving the portal root, wrappers, manifest and build rules changes deployment inputs, so the first `--incremental` run may refuse an older baseline. Run a reviewed full `./demo/infra/portal-deploy.sh` to establish a new baseline rather than forcing an incremental update.
- **Prerequisites:** `--incremental` requires a live stack exposing `mcp_catalog_revision` (non-empty), `intake_enabled`, `schedules_paused`, `queue_name`, and all five immutable `*_image` outputs, with no pending catalog-refresh marker. Older stacks missing those outputs need one reviewed full rollout first.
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
| `PORTAL_ALLOW_WEB_IMPERSONATION` | `false` | Set `true` only on isolated portal smoke stacks to grant `extra_invokers` Token Creator on `<prefix>-web`. |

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
- **Destroy:** Run `./demo/infra/portal-teardown.sh --destroy`. It destroys only `demo/infra/terraform/live/support-portal` and never touches `infra/terraform/live/runtime`, `infra/terraform/live/build`, the state bucket, or the Spanner instance. Pass `--drop-database` to also drop the portal database after verifying `portal.Meta` has `owner = 'support-portal'`. Do not skip confirmation during verification. The database must match the record before Terraform destruction; `portal.Meta` must confirm the owner before dropping. The `destroying` record remains for retries. Only after reconciling all run-owned resources, use [ownership release](../../infra/README.md#private-ownership-and-cleanup) with `--stack support-portal` and this stack’s bucket, prefix and private state paths.

## Verification

- **Architecture & local integration:** See [demo/README.md](../README.md#cloud-support-portal-m10) (`make check-integration-portal`).
- **Web applications:** After both frontend installs, `make check-dashboard check-portal-app` checks the operator and portal separately, including a disposable build isolation test. See the [test guide](../../e2e/README.md#running).
- **Offline:** `make check-demo-offline` checks demo Python, the independent portal app and demo shell scripts with platform sources present. `make check-deploy-demo` focuses on the demo wrappers, helpers and tests; `make check-deploy` covers both trees. Neither deploys services.
- **Terraform:** `make check-terraform-demo` checks formatting and validates `swarm-smoke` and `support-portal` with the platform's reusable module present. `make check-terraform` first validates all six platform configurations, then these two. Each root uses a fresh temporary `TF_DATA_DIR` and `init -backend=false`; provider access is still required.
- **Real Spanner:** `make check-integration-demo` runs `make check-integration-swarm` then `make check-integration-portal` serially in temporary databases. `make check-demo` is the separate paid acceptance test.
- **Deployed smoke tests:** See [e2e/README.md](../../e2e/README.md#portal--make-smoke-support-portal) for reading isolated portal outputs with `TF_DATA_DIR` and running `make smoke-support-portal` (add `PORTAL_TEST_ALLOW_PAID=true` for the Gemini scenario).
