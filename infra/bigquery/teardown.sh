#!/usr/bin/env bash
set -euo pipefail

PROJECT="${RETCON_SPANNER_PROJECT:-${GOOGLE_CLOUD_PROJECT:-}}"
DATASET="${RETCON_BIGQUERY_DATASET:-}"

if [[ -z "${PROJECT}" ]]; then
  echo "Error: set RETCON_SPANNER_PROJECT or GOOGLE_CLOUD_PROJECT" >&2
  exit 1
fi
if [[ -z "${DATASET}" ]]; then
  echo "Error: set RETCON_BIGQUERY_DATASET" >&2
  exit 1
fi

echo "Deleting BigQuery dataset ${PROJECT}:${DATASET}..."
bq --project_id="${PROJECT}" rm -r -f -d "${PROJECT}:${DATASET}"
echo "Deleted ${PROJECT}:${DATASET}."
