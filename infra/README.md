# Infrastructure

Infrastructure scripts and deployment configuration for Cloud Spanner, BigQuery audit archives, and Cloud Run services (D11, D12).

Never commit real GCP project IDs, instance names, emails, credentials, or internal URLs. Keep local settings in a git-ignored `.env` file.

## Environment Variables

```bash
export RETCON_SPANNER_PROJECT="<your-gcp-project>"
export RETCON_SPANNER_INSTANCE="<your-spanner-instance>"
export RETCON_REGION="europe-west1"
export RETCON_DATABASE="retcon"
export RETCON_BIGQUERY_DATASET="retcon_audit"
# Optional: defaults to active `gcloud config get-value account`
# export RETCON_INVOKER_EMAIL="<your-email>"
```

## Cloud Spanner Instance (M0.0)

Retcon uses a regional Cloud Spanner **Enterprise** edition instance (required for Spanner Queues and Spanner Graph) with `200` processing units and no default backup schedule (D11).

> **Quota note:** At 200 processing units, Cloud Spanner permits up to 20 queues per instance (and 20 databases). Because the Retcon schema creates 2 queues (`HandoffQueue` and `ActionQueue`) per database, at most 10 Retcon databases can exist concurrently on a 200 PU instance. Always drop temporary test databases after use.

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

## Control Plane Deployment on Cloud Run (D12)

A single multi-stage container image ([controlplane/Dockerfile](../controlplane/Dockerfile), built with [controlplane/cloudbuild.yaml](../controlplane/cloudbuild.yaml) on `gcr.io/distroless/static-debian12:nonroot`) packages static binaries for `coordinator`, `dispatcher`, and `detector`:

- **`retcon-coordinator`**: Cloud Run service (`--no-allow-unauthenticated`, `--min-instances=0`, `--max-instances=2`, `/health` probes).
- **`retcon-detector`**: Cloud Run worker pool (`1` instance, `1` vCPU, `512Mi`, `-archive-dataset=$RETCON_BIGQUERY_DATASET`, `-ensure-archive-schema=false`).
- **`retcon-dispatcher`**: Cloud Run worker pool (`1` instance, `1` vCPU, `512Mi`, `-sink=log`).
- **`retcon-coordinator-resume`**: Cloud Scheduler job invoking `POST <coordinator-url>/v1/resume` every minute with an OIDC token from `retcon-scheduler`.

### Least-Privilege IAM Model

`infra/deploy.sh` creates three dedicated service accounts with minimal, resource-scoped roles:

| Service Account | Permissions |
| :--- | :--- |
| `retcon-runtime` | `roles/spanner.databaseUser` on `$RETCON_DATABASE` only; `roles/bigquery.dataEditor` on `$RETCON_BIGQUERY_DATASET` only. |
| `retcon-build` | `roles/artifactregistry.writer` on Artifact Registry repo `retcon` only; `roles/storage.objectViewer` on the regional Cloud Build source bucket (uniform access, 7-day delete lifecycle); `roles/logging.logWriter` for `CLOUD_LOGGING_ONLY`. |
| `retcon-scheduler` | `roles/run.invoker` on `retcon-coordinator` only (alongside the deploying user; never `allUsers`). |

### Deploy

`infra/deploy.sh` is idempotent and safe to re-run (it never drops or recreates an existing Spanner database):

```bash
./infra/deploy.sh
```

After deployment, verify the live stack with `make smoke-deployed` (see [README.md](../README.md)).

### Pause (Zero Ongoing Compute Cost)

To stop Cloud Run worker-pool billing while keeping the coordinator, database, dataset, images, and IAM intact:

```bash
./infra/teardown.sh --pause
```

This scales `retcon-detector` and `retcon-dispatcher` to `0` instances and pauses `retcon-coordinator-resume`. Re-run `./infra/deploy.sh` to resume.

### Teardown

Removes only resources created by `infra/deploy.sh` (scheduler job, worker pools, coordinator service, Artifact Registry repo, build source bucket, and the three service accounts). Prompts for confirmation unless `--yes` is passed; leaves the Spanner database, BigQuery dataset, and Spanner instance intact unless explicitly opted in:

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
- **Cloud Scheduler (1 job), Artifact Registry, GCS build bucket (7-day lifecycle), BigQuery**: negligible (within or near free-tier limits for PoC volumes).
