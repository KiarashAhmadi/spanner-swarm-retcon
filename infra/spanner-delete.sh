#!/usr/bin/env bash
set -euo pipefail

: "${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
: "${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE to your Spanner instance ID}"

gcloud spanner instances delete "${RETCON_SPANNER_INSTANCE}" \
  --project="${RETCON_SPANNER_PROJECT}" \
  --quiet
