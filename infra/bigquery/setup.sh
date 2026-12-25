#!/usr/bin/env bash
set -euo pipefail

PROJECT="${RETCON_SPANNER_PROJECT:-${GOOGLE_CLOUD_PROJECT:-}}"
REGION="${RETCON_REGION:-}"
DATASET="${RETCON_BIGQUERY_DATASET:-retcon_audit}"

if [[ -z "${PROJECT}" ]]; then
  echo "Error: set RETCON_SPANNER_PROJECT or GOOGLE_CLOUD_PROJECT" >&2
  exit 1
fi
if [[ -z "${REGION}" ]]; then
  echo "Error: set RETCON_REGION" >&2
  exit 1
fi
if [[ -z "${DATASET}" ]]; then
  echo "Error: set RETCON_BIGQUERY_DATASET" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Creating BigQuery dataset ${PROJECT}:${DATASET} in ${REGION} (if needed)..."
bq --project_id="${PROJECT}" --location="${REGION}" mk --dataset --exists_ok "${PROJECT}:${DATASET}" >/dev/null 2>&1 || \
  bq --project_id="${PROJECT}" --location="${REGION}" mk --dataset "${PROJECT}:${DATASET}"

echo "Applying BigQuery audit schema to ${PROJECT}.${DATASET}..."
sed "s|\${DATASET}|${PROJECT}.${DATASET}|g" "${SCRIPT_DIR}/schema.sql" | \
  bq --project_id="${PROJECT}" --location="${REGION}" query --use_legacy_sql=false

echo "Done: ${PROJECT}.${DATASET}.change_records and ${PROJECT}.${DATASET}.recovery_events are ready."
