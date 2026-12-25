#!/usr/bin/env bash
set -euo pipefail

: "${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
: "${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE to your Spanner instance ID}"
RETCON_REGION="${RETCON_REGION:-europe-west1}"

gcloud services enable spanner.googleapis.com aiplatform.googleapis.com \
  --project="${RETCON_SPANNER_PROJECT}" \
  --quiet

if gcloud spanner instances describe "${RETCON_SPANNER_INSTANCE}" \
  --project="${RETCON_SPANNER_PROJECT}" \
  --quiet >/dev/null 2>&1; then
  echo "Spanner instance '${RETCON_SPANNER_INSTANCE}' already exists in project '${RETCON_SPANNER_PROJECT}'."
  exit 0
fi

gcloud spanner instances create "${RETCON_SPANNER_INSTANCE}" \
  --config="regional-${RETCON_REGION}" \
  --edition=ENTERPRISE \
  --processing-units=200 \
  --default-backup-schedule-type=NONE \
  --description="Retcon" \
  --project="${RETCON_SPANNER_PROJECT}" \
  --quiet
