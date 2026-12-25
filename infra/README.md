# Infrastructure

Infrastructure scripts and deployment configuration for Cloud Spanner, BigQuery audit archives, and Cloud Run services.

Never commit real GCP project IDs, instance names, credentials, or internal URLs. Keep local settings in a git-ignored `.env` file.

## Environment Variables

```bash
export RETCON_SPANNER_PROJECT="<your-gcp-project>"
export RETCON_SPANNER_INSTANCE="<your-spanner-instance>"
export RETCON_REGION="europe-west1"
```

## Cloud Spanner Test Instance (M0.0)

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

## Future Infrastructure

- **M4.2**: BigQuery audit dataset (`change_records` table and `recovery_events` view).
- **M5.2 / Deployment**: Cloud Run deployment configs for `coordinator`, `dispatcher`, and `detector` (D12).
