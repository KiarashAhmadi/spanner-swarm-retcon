# Infrastructure

Infrastructure scripts and deployment configuration for Cloud Spanner, BigQuery audit archives, and Cloud Run services (D11, D12, D14).

Never commit real GCP project IDs, instance names, emails, credentials, or internal URLs. Keep local settings in a git-ignored `.env` file.

## Environment Variables

```bash
export RETCON_SPANNER_PROJECT="<your-gcp-project>"
export RETCON_SPANNER_INSTANCE="<your-spanner-instance>"
export RETCON_REGION="europe-west1"
export RETCON_DATABASE="<your-app-database>"   # required (e.g. support-swarm)
export RETCON_BIGQUERY_DATASET="retcon_audit"
# Optional: defaults to active `gcloud config get-value account`
# export RETCON_INVOKER_EMAIL="<your-email>"
# Optional: comma-separated principals granted IAP access to retcon-dashboard
# (defaults to RETCON_INVOKER_EMAIL; supports user:, group:, serviceAccount:, domain: prefixes)
# export RETCON_DASHBOARD_USERS="<your-email>,group:operators@example.com"
```

## Cloud Spanner Instance (M0.0)

Retcon uses a regional Cloud Spanner **Enterprise** edition instance (required for Spanner Queues and Spanner Graph) with `200` processing units and no default backup schedule (D11).

> **Quota note:** At 200 processing units, Cloud Spanner permits up to 20 queues per instance (and 20 databases). Because the Retcon schema creates 2 top-level queues (`retcon_HandoffQueue` and `retcon_ActionQueue`) per database, at most 10 Retcon databases can exist concurrently on a 200 PU instance. Always drop temporary test databases after use.

### Create

Enables `spanner.googleapis.com` and `aiplatform.googleapis.com` and creates the instance if it does not already exist:

```bash
./infra/spanner-create.sh
```

Equivalent `gcloud` commands:

```bash
gcloud services enable spanner.googleapis.com aiplatform.googleapis.com \
  --project="$RETCON_SPANNER_PROJECT"

gcloud spanner instances create "$RETCON_SPANNER_INSTANCE" \
  --config="regional-${RETCON_REGION:-europe-west1}" \
  --edition=ENTERPRISE \
  --processing-units=200 \
  --default-backup-schedule-type=NONE \
  --description="Retcon" \
  --project="$RETCON_SPANNER_PROJECT"
```

### Delete

```bash
./infra/spanner-delete.sh
```

Equivalent `gcloud` command:

```bash
gcloud spanner instances delete "$RETCON_SPANNER_INSTANCE" \
  --project="$RETCON_SPANNER_PROJECT"
```

## BigQuery Audit Archive (M4.2)

See [bigquery/README.md](bigquery/README.md) for the `change_records` table and `recovery_events` view schema. `infra/deploy.sh` invokes `infra/bigquery/setup.sh` automatically.

## Onboarding an Existing Database (`retcon` CLI)

To attach Retcon to an existing Cloud Spanner database without recreating it or touching customer rows, run the self-contained `retcon` CLI (embedded `0001_retcon_core.sql`, also packaged at `/usr/local/bin/retcon` in the `controlplane` image):

```bash
cd controlplane
go run ./cmd/retcon inspect --database="$RETCON_DATABASE"
go run ./cmd/retcon attach --database="$RETCON_DATABASE" --tables=TableA,app.TableB --dry-run
go run ./cmd/retcon attach --database="$RETCON_DATABASE" --tables=TableA,app.TableB --apply
```

`attach` defaults to `--dry-run` (printing `;`-terminated DDL suitable for DBA migration pipelines such as Flyway/Liquibase/Terraform). Use `--all-tables` to attach every customer base table, `--mode=inline|sidecar` (default `inline` with `HIDDEN` tracking columns so legacy `SELECT *` queries stay unchanged), and `retcon detach [--tables=... | --all] [--drop-columns] [--force] [--dry-run | --apply]` to cleanly remove Retcon objects.

## Control Plane & Dashboard Deployment on Cloud Run (D12, D14)

A single multi-stage container image ([controlplane/Dockerfile](../controlplane/Dockerfile), built with [controlplane/cloudbuild.yaml](../controlplane/cloudbuild.yaml) on `gcr.io/distroless/static-debian12:nonroot`) packages static binaries for `coordinator`, `dispatcher`, `detector`, and `retcon`:

- **`retcon-coordinator`**: Cloud Run service (`--no-allow-unauthenticated`, `--min-instances=0`, `--max-instances=2`, `/health` probes).
- **`retcon-detector`**: Cloud Run worker pool (`1` instance, `1` vCPU, `512Mi`, `-archive-dataset=$RETCON_BIGQUERY_DATASET`, `-ensure-archive-schema=false`).
- **`retcon-dispatcher`**: Cloud Run worker pool (`1` instance, `1` vCPU, `512Mi`, `-sink=log`).
- **`retcon-coordinator-resume`**: Cloud Scheduler job invoking `POST <coordinator-url>/v1/resume` every minute with an OIDC token from `retcon-scheduler`.

A second multi-stage image ([dashboard/Dockerfile](../dashboard/Dockerfile), built with [dashboard/cloudbuild.yaml](../dashboard/cloudbuild.yaml) on `gcr.io/distroless/static-debian12:nonroot`) packages the standalone Go proxy and built React/Vite/TypeScript SPA:

- **`retcon-dashboard`**: Cloud Run service (`--no-allow-unauthenticated`, `--iap`, `--min-instances=0`, `--max-instances=2`, `1` vCPU, `256Mi`, port `8080`, `/health` probes). Configured with `RETCON_COORDINATOR_URL`, `RETCON_IAP_AUDIENCE=/projects/<PROJECT_NUMBER>/locations/<REGION>/services/retcon-dashboard`, `RETCON_COORDINATOR_AUTH=oidc`, and `RETCON_STATIC_DIR=/srv/web`.

### Identity-Aware Proxy (IAP) Setup & Prerequisites

`infra/deploy.sh` enables `iap.googleapis.com`, ensures the project's IAP service agent exists (`gcloud beta services identity create --service=iap.googleapis.com`), enables Cloud Run native IAP (`--iap`, no external load balancer required), grants the IAP service agent `roles/run.invoker` on `retcon-dashboard`, and grants each principal in `RETCON_DASHBOARD_USERS` `roles/iap.httpsResourceAccessor` on the Cloud Run service via `gcloud iap web add-iam-policy-binding --resource-type=cloud-run`.

Prerequisites before first deploy:

- Configure the project's **OAuth consent screen** (APIs & Services > OAuth consent screen) in the Google Cloud console.
- Cloud Run's default Google-managed OAuth client restricts sign-in to principals within the same Google Cloud organization. For external users or standalone projects without an organization, configure a custom OAuth client on IAP.

The dashboard proxy also verifies the `X-Goog-IAP-JWT-Assertion` header (ES256, audience `/projects/<PROJECT_NUMBER>/locations/<REGION>/services/retcon-dashboard`) in-process on every `/api/*` request, fails closed at startup if `RETCON_IAP_AUDIENCE` is unset, and overwrites `flagged_by` and `resolved_by` server-side from the verified email.

### Local Dashboard Development

To run the dashboard locally without IAP against a local coordinator (see [dashboard/README.md](../dashboard/README.md) for full details):

```bash
# Terminal 1: coordinator on :8080
cd controlplane && go run ./cmd/coordinator

# Terminal 2: dashboard Go proxy on :8081 (IAP explicitly disabled for local dev only)
cd dashboard && \
  RETCON_COORDINATOR_URL=http://localhost:8080 \
  RETCON_IAP_DISABLED=true \
  go run .

# Terminal 3: Vite dev server (proxies /api -> http://localhost:8081)
cd dashboard/web && npm ci && npm run dev
```

### Least-Privilege IAM Model

`infra/deploy.sh` creates four dedicated service accounts with minimal, resource-scoped roles:

| Service Account | Permissions |
| :--- | :--- |
| `retcon-runtime` | `roles/spanner.databaseUser` on `$RETCON_DATABASE` only; `roles/bigquery.dataEditor` on `$RETCON_BIGQUERY_DATASET` only. |
| `retcon-build` | `roles/artifactregistry.writer` on Artifact Registry repo `retcon` only (pushes `controlplane` and `dashboard` images); `roles/storage.objectViewer` on the regional Cloud Build source bucket (uniform access, 7-day delete lifecycle); `roles/logging.logWriter` for `CLOUD_LOGGING_ONLY`. |
| `retcon-scheduler` | `roles/run.invoker` on `retcon-coordinator` only (alongside the deploying user and `retcon-dashboard`; never `allUsers`). |
| `retcon-dashboard` | `roles/run.invoker` on `retcon-coordinator` only (zero Spanner or BigQuery IAM). |

In addition, Google's IAP service agent (`service-<PROJECT_NUMBER>@gcp-sa-iap.iam.gserviceaccount.com`) is granted `roles/run.invoker` on `retcon-dashboard`, and principals listed in `RETCON_DASHBOARD_USERS` receive `roles/iap.httpsResourceAccessor` on `retcon-dashboard`.

### Deploy

`infra/deploy.sh` requires `RETCON_DATABASE` explicitly (no default) and is idempotent and safe to re-run: it leaves existing Spanner databases untouched (creating a core-only database via `cmd/migrate create` only if absent):

```bash
./infra/deploy.sh
```

After deployment, verify the live stack with `make smoke-deployed` (see [README.md](../README.md)).

### Pause (Zero Ongoing Compute Cost)

To stop Cloud Run worker-pool billing while keeping the coordinator, database, dataset, images, and IAM intact:

```bash
./infra/teardown.sh --pause
```

This scales `retcon-detector` and `retcon-dispatcher` to `0` instances and pauses `retcon-coordinator-resume` (`retcon-coordinator` and `retcon-dashboard` already scale to `0` when idle). Re-run `./infra/deploy.sh` to resume.

### Teardown

Removes only resources created by `infra/deploy.sh` (scheduler job, worker pools, coordinator and dashboard services, Artifact Registry repo, build source bucket, and the four service accounts). Prompts for confirmation unless `--yes` is passed; leaves the Spanner database, BigQuery dataset, and Spanner instance intact unless explicitly opted in:

```bash
./infra/teardown.sh                                # interactive confirmation
./infra/teardown.sh --yes                          # non-interactive
./infra/teardown.sh --yes --delete-bigquery --delete-database
```

To also delete the Cloud Spanner instance, run `./infra/spanner-delete.sh`.

### Expected Running Cost

Approximate ongoing costs in `europe-west1` (verify current regional pricing in the GCP Pricing Calculator):

- **Cloud Spanner Enterprise (200 PU regional)**: ~$1.30–$1.50/hr (~$950–$1,100/mo if left running 24/7; delete with `./infra/spanner-delete.sh` when not needed).
- **Cloud Run worker pools (`retcon-detector` + `retcon-dispatcher`, 2 × 1 vCPU / 512 MiB continuously)**: ~$0.18–$0.22/hr (~$130–$160/mo), or **$0/hr** after `./infra/teardown.sh --pause`.
- **Cloud Run coordinator (`--min-instances=0`)**: pennies per day (scales to zero when idle; woken briefly by `/v1/resume`).
- **Cloud Run dashboard (`--min-instances=0`, native `--iap`)**: negligible (**$0/hr** when idle; no external load balancer required).
- **Cloud Scheduler (1 job), Artifact Registry, GCS build bucket (7-day lifecycle), BigQuery**: negligible (within or near free-tier limits for PoC volumes).
