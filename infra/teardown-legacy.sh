#!/usr/bin/env bash
set -euo pipefail

# One-time teardown for stacks deployed by the pre-Terraform gcloud infra/deploy.sh.
# Removes Cloud Scheduler, Cloud Run worker pools and services, Artifact Registry repo,
# build source bucket, and the four legacy service accounts. Never drops Spanner databases
# unless --delete-database is explicitly passed, and never deletes the Spanner instance.

usage() {
  cat <<'EOF'
Usage: ./infra/teardown-legacy.sh [OPTIONS]

Options:
  --pause            Scale legacy detector and dispatcher worker pools to 0 instances
                     and pause the legacy Cloud Scheduler job.
  --yes, -y          Skip interactive confirmation prompt for full teardown.
  --delete-database  Also drop the Spanner database ($RETCON_DATABASE; requires
                     RETCON_SPANNER_INSTANCE and RETCON_DATABASE).
  -h, --help         Show this help message.
EOF
}

PAUSE_ONLY=false
ASSUME_YES=false
DELETE_DATABASE=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pause)
      PAUSE_ONLY=true
      shift
      ;;
    --yes|-y)
      ASSUME_YES=true
      shift
      ;;
    --delete-database)
      DELETE_DATABASE=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

RUNTIME_SA="retcon-runtime@${PROJECT}.iam.gserviceaccount.com"
BUILD_SA="retcon-build@${PROJECT}.iam.gserviceaccount.com"
SCHEDULER_SA="retcon-scheduler@${PROJECT}.iam.gserviceaccount.com"
DASHBOARD_SA="retcon-dashboard@${PROJECT}.iam.gserviceaccount.com"

COORDINATOR_SVC="retcon-coordinator"
DASHBOARD_SVC="retcon-dashboard"
DETECTOR_POOL="retcon-detector"
DISPATCHER_POOL="retcon-dispatcher"
SCHEDULER_JOB="retcon-coordinator-resume"

if [[ "${PAUSE_ONLY}" == true ]]; then
  echo "Pausing legacy Retcon worker pools and Cloud Scheduler job in ${REGION}..."
  for pool in "${DETECTOR_POOL}" "${DISPATCHER_POOL}"; do
    if gcloud run worker-pools describe "${pool}" \
      --region="${REGION}" \
      --project="${PROJECT}" \
      --quiet >/dev/null 2>&1; then
      gcloud run worker-pools update "${pool}" \
        --region="${REGION}" \
        --instances=0 \
        --project="${PROJECT}" \
        --quiet
    else
      echo "Worker pool '${pool}' not found; skipping."
    fi
  done

  if gcloud scheduler jobs describe "${SCHEDULER_JOB}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    JOB_STATE="$(gcloud scheduler jobs describe "${SCHEDULER_JOB}" \
      --location="${REGION}" \
      --project="${PROJECT}" \
      --format='value(state)')"
    if [[ "${JOB_STATE}" != "PAUSED" ]]; then
      gcloud scheduler jobs pause "${SCHEDULER_JOB}" \
        --location="${REGION}" \
        --project="${PROJECT}" \
        --quiet
    fi
  else
    echo "Scheduler job '${SCHEDULER_JOB}' not found; skipping."
  fi

  echo "Paused legacy stack."
  exit 0
fi

echo "About to tear down legacy (pre-Terraform) Retcon resources in project '${PROJECT}' (${REGION}):"
echo "  - Cloud Scheduler job:    ${SCHEDULER_JOB}"
echo "  - Cloud Run worker pools: ${DETECTOR_POOL}, ${DISPATCHER_POOL}"
echo "  - Cloud Run services:     ${COORDINATOR_SVC}, ${DASHBOARD_SVC}"
echo "  - Artifact Registry repo: ${AR_REPO}"
echo "  - Cloud Build bucket:     gs://${BUILD_BUCKET}"
echo "  - Service accounts:       ${RUNTIME_SA}, ${BUILD_SA}, ${SCHEDULER_SA}, ${DASHBOARD_SA}"
if [[ "${DELETE_DATABASE}" == true ]]; then
  INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE when passing --delete-database}"
  DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE when passing --delete-database}"
  echo "  - Spanner database:       ${INSTANCE}/${DATABASE} (--delete-database)"
fi
echo "Note: Spanner instance and databases (unless --delete-database) will NOT be deleted."

if [[ "${ASSUME_YES}" != true ]]; then
  read -r -p "Type 'yes' to confirm legacy teardown: " reply
  if [[ "${reply}" != "yes" ]]; then
    echo "Teardown aborted."
    exit 1
  fi
fi

echo "[1/7] Deleting Cloud Scheduler job '${SCHEDULER_JOB}'..."
if gcloud scheduler jobs describe "${SCHEDULER_JOB}" \
  --location="${REGION}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  gcloud scheduler jobs delete "${SCHEDULER_JOB}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --quiet
fi

echo "[2/7] Deleting Cloud Run worker pools '${DETECTOR_POOL}' and '${DISPATCHER_POOL}'..."
for pool in "${DETECTOR_POOL}" "${DISPATCHER_POOL}"; do
  if gcloud run worker-pools describe "${pool}" \
    --region="${REGION}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    gcloud run worker-pools delete "${pool}" \
      --region="${REGION}" \
      --project="${PROJECT}" \
      --quiet
  fi
done

echo "[3/7] Deleting Cloud Run services '${DASHBOARD_SVC}' and '${COORDINATOR_SVC}'..."
for svc in "${DASHBOARD_SVC}" "${COORDINATOR_SVC}"; do
  if gcloud run services describe "${svc}" \
    --region="${REGION}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    gcloud run services delete "${svc}" \
      --region="${REGION}" \
      --project="${PROJECT}" \
      --quiet
  fi
done

echo "[4/7] Deleting Artifact Registry repository '${AR_REPO}'..."
if gcloud artifacts repositories describe "${AR_REPO}" \
  --location="${REGION}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  gcloud artifacts repositories delete "${AR_REPO}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --quiet
fi

echo "[5/7] Deleting Cloud Build source bucket 'gs://${BUILD_BUCKET}'..."
if gcloud storage buckets describe "gs://${BUILD_BUCKET}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  gcloud storage rm --recursive "gs://${BUILD_BUCKET}" \
    --project="${PROJECT}" \
    --quiet
fi

echo "[6/7] Removing project IAM binding and legacy service accounts..."
gcloud projects remove-iam-policy-binding "${PROJECT}" \
  --member="serviceAccount:${BUILD_SA}" \
  --role="roles/logging.logWriter" \
  --condition=None \
  --quiet >/dev/null 2>&1 || true

for sa in "${RUNTIME_SA}" "${BUILD_SA}" "${SCHEDULER_SA}" "${DASHBOARD_SA}"; do
  if gcloud iam service-accounts describe "${sa}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    gcloud iam service-accounts delete "${sa}" \
      --project="${PROJECT}" \
      --quiet
  fi
done

echo "[7/7] Processing optional Spanner database deletion..."
if [[ "${DELETE_DATABASE}" == true ]]; then
  if gcloud spanner databases describe "${DATABASE}" \
    --instance="${INSTANCE}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    (
      cd "${REPO_ROOT}/controlplane"
      RETCON_SPANNER_PROJECT="${PROJECT}" \
      RETCON_SPANNER_INSTANCE="${INSTANCE}" \
      RETCON_DATABASE="${DATABASE}" \
        go run ./cmd/migrate drop
    )
  fi
else
  echo "Leaving Spanner databases intact (pass --delete-database to drop)."
fi

echo "Legacy teardown complete."
