#!/usr/bin/env bash
set -euo pipefail

# Idempotent deployment script for the Retcon control plane on Google Cloud:
# - Artifact Registry repo + regional Cloud Build source bucket
# - Dedicated least-privilege service accounts (runtime, build, scheduler, dashboard)
# - Spanner database (created core-only if absent; never dropped or recreated)
# - BigQuery audit dataset + schema
# - Cloud Build images from controlplane/ and dashboard/
# - Cloud Run coordinator service, IAP-protected dashboard service, and worker pools
# - Cloud Scheduler minute-ly /v1/resume job

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE to your Spanner instance ID}"
REGION="${RETCON_REGION:-europe-west1}"
DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE to your target Spanner database ID}"
BQ_DATASET="${RETCON_BIGQUERY_DATASET:-retcon_audit}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"

INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
if [[ -z "${INVOKER_EMAIL}" ]]; then
  echo "Error: set RETCON_INVOKER_EMAIL or authenticate gcloud with an active account." >&2
  exit 1
fi
RETCON_DASHBOARD_USERS="${RETCON_DASHBOARD_USERS:-${INVOKER_EMAIL}}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

RUNTIME_SA_NAME="retcon-runtime"
BUILD_SA_NAME="retcon-build"
SCHEDULER_SA_NAME="retcon-scheduler"
DASHBOARD_SA_NAME="retcon-dashboard"

RUNTIME_SA="${RUNTIME_SA_NAME}@${PROJECT}.iam.gserviceaccount.com"
BUILD_SA="${BUILD_SA_NAME}@${PROJECT}.iam.gserviceaccount.com"
SCHEDULER_SA="${SCHEDULER_SA_NAME}@${PROJECT}.iam.gserviceaccount.com"
DASHBOARD_SA="${DASHBOARD_SA_NAME}@${PROJECT}.iam.gserviceaccount.com"

COORDINATOR_SVC="retcon-coordinator"
DASHBOARD_SVC="retcon-dashboard"
DETECTOR_POOL="retcon-detector"
DISPATCHER_POOL="retcon-dispatcher"
SCHEDULER_JOB="retcon-coordinator-resume"

LIFECYCLE_FILE="$(mktemp)"
cleanup() {
  rm -f "${LIFECYCLE_FILE}"
}
trap cleanup EXIT

retry_iam() {
  local attempt
  for attempt in 1 2 3 4 5 6; do
    if "$@"; then
      return 0
    fi
    if [[ "${attempt}" -eq 6 ]]; then
      return 1
    fi
    echo "IAM command failed (attempt ${attempt}/6, likely SA propagation delay); retrying in 5s..." >&2
    sleep 5
  done
}

ensure_service_account() {
  local name="$1"
  local display_name="$2"
  local email="${name}@${PROJECT}.iam.gserviceaccount.com"
  if ! gcloud iam service-accounts describe "${email}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    gcloud iam service-accounts create "${name}" \
      --display-name="${display_name}" \
      --project="${PROJECT}" \
      --quiet
  fi
}

invoker_member() {
  local email="$1"
  if [[ "${email}" == *.gserviceaccount.com ]]; then
    echo "serviceAccount:${email}"
  else
    echo "user:${email}"
  fi
}

dashboard_member() {
  local entry="$1"
  case "${entry}" in
    user:*|group:*|serviceAccount:*|domain:*)
      echo "${entry}"
      ;;
    *)
      invoker_member "${entry}"
      ;;
  esac
}

DASHBOARD_MEMBERS=()
IFS=',' read -r -a RAW_DASHBOARD_USERS <<< "${RETCON_DASHBOARD_USERS}"
for raw_user in "${RAW_DASHBOARD_USERS[@]}"; do
  trimmed_user="${raw_user#"${raw_user%%[![:space:]]*}"}"
  trimmed_user="${trimmed_user%"${trimmed_user##*[![:space:]]}"}"
  if [[ -n "${trimmed_user}" ]]; then
    DASHBOARD_MEMBERS+=("$(dashboard_member "${trimmed_user}")")
  fi
done
if [[ "${#DASHBOARD_MEMBERS[@]}" -eq 0 ]]; then
  echo "Error: RETCON_DASHBOARD_USERS produced no valid principals." >&2
  exit 1
fi

echo "[1/12] Enabling Cloud Run, Cloud Build, Artifact Registry, Cloud Scheduler, IAP, and Cloud Resource Manager APIs..."
gcloud services enable \
  run.googleapis.com \
  cloudbuild.googleapis.com \
  artifactregistry.googleapis.com \
  cloudscheduler.googleapis.com \
  iap.googleapis.com \
  cloudresourcemanager.googleapis.com \
  --project="${PROJECT}" \
  --quiet

echo "[2/12] Ensuring Artifact Registry repo '${AR_REPO}' and Cloud Build source bucket 'gs://${BUILD_BUCKET}'..."
if ! gcloud artifacts repositories describe "${AR_REPO}" \
  --location="${REGION}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  gcloud artifacts repositories create "${AR_REPO}" \
    --repository-format=docker \
    --location="${REGION}" \
    --description="Retcon control plane container images" \
    --project="${PROJECT}" \
    --quiet
fi

if ! gcloud storage buckets describe "gs://${BUILD_BUCKET}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUILD_BUCKET}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --project="${PROJECT}" \
    --quiet
fi

cat > "${LIFECYCLE_FILE}" <<'EOF'
{
  "rule": [
    {
      "action": { "type": "Delete" },
      "condition": { "age": 7 }
    }
  ]
}
EOF

gcloud storage buckets update "gs://${BUILD_BUCKET}" \
  --uniform-bucket-level-access \
  --lifecycle-file="${LIFECYCLE_FILE}" \
  --project="${PROJECT}" \
  --quiet

echo "[3/12] Ensuring service accounts (${RUNTIME_SA_NAME}, ${BUILD_SA_NAME}, ${SCHEDULER_SA_NAME}, ${DASHBOARD_SA_NAME}) and IAP service agent..."
ensure_service_account "${RUNTIME_SA_NAME}" "Retcon Control Plane Runtime"
ensure_service_account "${BUILD_SA_NAME}" "Retcon Cloud Build"
ensure_service_account "${SCHEDULER_SA_NAME}" "Retcon Coordinator Scheduler"
ensure_service_account "${DASHBOARD_SA_NAME}" "Retcon Dashboard Proxy"
if ! IAP_ID_OUT="$(gcloud beta services identity create \
  --service=iap.googleapis.com \
  --project="${PROJECT}" \
  --quiet 2>&1)"; then
  if ! printf '%s\n' "${IAP_ID_OUT}" | grep -qiE 'ALREADY_EXISTS|already exists'; then
    echo "${IAP_ID_OUT}" >&2
    exit 1
  fi
fi

echo "[4/12] Ensuring Spanner database '${DATABASE}' on instance '${INSTANCE}'..."
if gcloud spanner databases describe "${DATABASE}" \
  --instance="${INSTANCE}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  echo "Spanner database '${DATABASE}' already exists; leaving untouched (run 'retcon attach' if Retcon is not yet attached)."
else
  (
    cd "${REPO_ROOT}/controlplane"
    RETCON_SPANNER_PROJECT="${PROJECT}" \
    RETCON_SPANNER_INSTANCE="${INSTANCE}" \
    RETCON_DATABASE="${DATABASE}" \
      go run ./cmd/migrate create
  )
fi

echo "[5/12] Ensuring BigQuery audit dataset '${BQ_DATASET}' and dataset-only IAM for runtime SA..."
RETCON_SPANNER_PROJECT="${PROJECT}" \
RETCON_REGION="${REGION}" \
RETCON_BIGQUERY_DATASET="${BQ_DATASET}" \
  "${SCRIPT_DIR}/bigquery/setup.sh"

retry_iam bq --project_id="${PROJECT}" --location="${REGION}" query --use_legacy_sql=false \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT}.${BQ_DATASET}\` TO \"serviceAccount:${RUNTIME_SA}\""

echo "[6/12] Granting least-privilege Spanner and Cloud Build IAM bindings..."
retry_iam gcloud spanner databases add-iam-policy-binding "${DATABASE}" \
  --instance="${INSTANCE}" \
  --member="serviceAccount:${RUNTIME_SA}" \
  --role="roles/spanner.databaseUser" \
  --project="${PROJECT}" \
  --quiet >/dev/null

retry_iam gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
  --location="${REGION}" \
  --member="serviceAccount:${BUILD_SA}" \
  --role="roles/artifactregistry.writer" \
  --project="${PROJECT}" \
  --quiet >/dev/null

retry_iam gcloud storage buckets add-iam-policy-binding "gs://${BUILD_BUCKET}" \
  --member="serviceAccount:${BUILD_SA}" \
  --role="roles/storage.objectViewer" \
  --project="${PROJECT}" \
  --quiet >/dev/null

retry_iam gcloud projects add-iam-policy-binding "${PROJECT}" \
  --member="serviceAccount:${BUILD_SA}" \
  --role="roles/logging.logWriter" \
  --condition=None \
  --quiet >/dev/null

echo "[7/12] Building and pushing controlplane image via Cloud Build in ${REGION}..."
GIT_SHA="$(git -C "${REPO_ROOT}" rev-parse --short HEAD)"
IMAGE_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}/controlplane"
IMAGE_SHA="${IMAGE_BASE}:${GIT_SHA}"
IMAGE_LATEST="${IMAGE_BASE}:latest"

gcloud builds submit "${REPO_ROOT}/controlplane" \
  --region="${REGION}" \
  --config="${REPO_ROOT}/controlplane/cloudbuild.yaml" \
  --gcs-source-staging-dir="gs://${BUILD_BUCKET}/source" \
  --service-account="projects/${PROJECT}/serviceAccounts/${BUILD_SA}" \
  --substitutions="_IMAGE=${IMAGE_SHA},_IMAGE_LATEST=${IMAGE_LATEST}" \
  --project="${PROJECT}" \
  --quiet

echo "[8/12] Building and pushing dashboard image via Cloud Build in ${REGION}..."
DASHBOARD_IMAGE_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}/dashboard"
DASHBOARD_IMAGE_SHA="${DASHBOARD_IMAGE_BASE}:${GIT_SHA}"
DASHBOARD_IMAGE_LATEST="${DASHBOARD_IMAGE_BASE}:latest"

gcloud builds submit "${REPO_ROOT}/dashboard" \
  --region="${REGION}" \
  --config="${REPO_ROOT}/dashboard/cloudbuild.yaml" \
  --gcs-source-staging-dir="gs://${BUILD_BUCKET}/source" \
  --service-account="projects/${PROJECT}/serviceAccounts/${BUILD_SA}" \
  --substitutions="_IMAGE=${DASHBOARD_IMAGE_SHA},_IMAGE_LATEST=${DASHBOARD_IMAGE_LATEST}" \
  --project="${PROJECT}" \
  --quiet

echo "[9/12] Deploying Cloud Run service '${COORDINATOR_SVC}'..."
gcloud run deploy "${COORDINATOR_SVC}" \
  --image="${IMAGE_SHA}" \
  --command=/usr/local/bin/coordinator \
  --region="${REGION}" \
  --no-allow-unauthenticated \
  --min-instances=0 \
  --max-instances=2 \
  --port=8080 \
  --startup-probe="httpGet.path=/health,httpGet.port=8080,initialDelaySeconds=2,periodSeconds=5,timeoutSeconds=3,failureThreshold=6" \
  --liveness-probe="httpGet.path=/health,httpGet.port=8080,periodSeconds=30,timeoutSeconds=5,failureThreshold=3" \
  --service-account="${RUNTIME_SA}" \
  --set-env-vars="RETCON_SPANNER_PROJECT=${PROJECT},RETCON_SPANNER_INSTANCE=${INSTANCE},RETCON_DATABASE=${DATABASE}" \
  --project="${PROJECT}" \
  --quiet

COORDINATOR_URL="$(gcloud run services describe "${COORDINATOR_SVC}" \
  --region="${REGION}" \
  --project="${PROJECT}" \
  --format='value(status.url)')"

retry_iam gcloud run services add-iam-policy-binding "${COORDINATOR_SVC}" \
  --region="${REGION}" \
  --member="serviceAccount:${SCHEDULER_SA}" \
  --role="roles/run.invoker" \
  --project="${PROJECT}" \
  --quiet >/dev/null

retry_iam gcloud run services add-iam-policy-binding "${COORDINATOR_SVC}" \
  --region="${REGION}" \
  --member="$(invoker_member "${INVOKER_EMAIL}")" \
  --role="roles/run.invoker" \
  --project="${PROJECT}" \
  --quiet >/dev/null

retry_iam gcloud run services add-iam-policy-binding "${COORDINATOR_SVC}" \
  --region="${REGION}" \
  --member="serviceAccount:${DASHBOARD_SA}" \
  --role="roles/run.invoker" \
  --project="${PROJECT}" \
  --quiet >/dev/null

echo "[10/12] Deploying IAP-protected Cloud Run service '${DASHBOARD_SVC}'..."
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT}" \
  --format='value(projectNumber)')"
if [[ -z "${PROJECT_NUMBER}" ]]; then
  echo "Error: failed to resolve project number for '${PROJECT}'." >&2
  exit 1
fi
IAP_AUDIENCE="/projects/${PROJECT_NUMBER}/locations/${REGION}/services/${DASHBOARD_SVC}"
IAP_SERVICE_AGENT="service-${PROJECT_NUMBER}@gcp-sa-iap.iam.gserviceaccount.com"

gcloud run deploy "${DASHBOARD_SVC}" \
  --image="${DASHBOARD_IMAGE_SHA}" \
  --region="${REGION}" \
  --no-allow-unauthenticated \
  --iap \
  --min-instances=0 \
  --max-instances=2 \
  --cpu=1 \
  --memory=256Mi \
  --port=8080 \
  --startup-probe="httpGet.path=/health,httpGet.port=8080,initialDelaySeconds=2,periodSeconds=5,timeoutSeconds=3,failureThreshold=6" \
  --liveness-probe="httpGet.path=/health,httpGet.port=8080,periodSeconds=30,timeoutSeconds=5,failureThreshold=3" \
  --service-account="${DASHBOARD_SA}" \
  --set-env-vars="RETCON_COORDINATOR_URL=${COORDINATOR_URL},RETCON_IAP_AUDIENCE=${IAP_AUDIENCE},RETCON_COORDINATOR_AUTH=oidc,RETCON_STATIC_DIR=/srv/web" \
  --project="${PROJECT}" \
  --quiet

DASHBOARD_URL="$(gcloud run services describe "${DASHBOARD_SVC}" \
  --region="${REGION}" \
  --project="${PROJECT}" \
  --format='value(status.url)')"

retry_iam gcloud run services add-iam-policy-binding "${DASHBOARD_SVC}" \
  --region="${REGION}" \
  --member="serviceAccount:${IAP_SERVICE_AGENT}" \
  --role="roles/run.invoker" \
  --project="${PROJECT}" \
  --quiet >/dev/null

for member in "${DASHBOARD_MEMBERS[@]}"; do
  retry_iam gcloud iap web add-iam-policy-binding \
    --resource-type=cloud-run \
    --service="${DASHBOARD_SVC}" \
    --region="${REGION}" \
    --member="${member}" \
    --role="roles/iap.httpsResourceAccessor" \
    --project="${PROJECT}" \
    --quiet >/dev/null
done

echo "[11/12] Deploying Cloud Run worker pools '${DETECTOR_POOL}' and '${DISPATCHER_POOL}'..."
gcloud run worker-pools deploy "${DETECTOR_POOL}" \
  --image="${IMAGE_SHA}" \
  --command=/usr/local/bin/detector \
  --args="-archive-dataset=${BQ_DATASET},-archive-location=${REGION},-ensure-archive-schema=false" \
  --region="${REGION}" \
  --instances=1 \
  --cpu=1 \
  --memory=512Mi \
  --service-account="${RUNTIME_SA}" \
  --set-env-vars="RETCON_SPANNER_PROJECT=${PROJECT},RETCON_SPANNER_INSTANCE=${INSTANCE},RETCON_DATABASE=${DATABASE},RETCON_BIGQUERY_DATASET=${BQ_DATASET},RETCON_REGION=${REGION}" \
  --project="${PROJECT}" \
  --quiet

gcloud run worker-pools deploy "${DISPATCHER_POOL}" \
  --image="${IMAGE_SHA}" \
  --command=/usr/local/bin/dispatcher \
  --args="-sink=log" \
  --region="${REGION}" \
  --instances=1 \
  --cpu=1 \
  --memory=512Mi \
  --service-account="${RUNTIME_SA}" \
  --set-env-vars="RETCON_SPANNER_PROJECT=${PROJECT},RETCON_SPANNER_INSTANCE=${INSTANCE},RETCON_DATABASE=${DATABASE}" \
  --project="${PROJECT}" \
  --quiet

echo "[12/12] Ensuring Cloud Scheduler job '${SCHEDULER_JOB}'..."
RESUME_URI="${COORDINATOR_URL}/v1/resume"
if gcloud scheduler jobs describe "${SCHEDULER_JOB}" \
  --location="${REGION}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  gcloud scheduler jobs update http "${SCHEDULER_JOB}" \
    --location="${REGION}" \
    --schedule="* * * * *" \
    --uri="${RESUME_URI}" \
    --http-method=POST \
    --oidc-service-account-email="${SCHEDULER_SA}" \
    --oidc-token-audience="${COORDINATOR_URL}" \
    --project="${PROJECT}" \
    --quiet
  JOB_STATE="$(gcloud scheduler jobs describe "${SCHEDULER_JOB}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --format='value(state)')"
  if [[ "${JOB_STATE}" == "PAUSED" ]]; then
    gcloud scheduler jobs resume "${SCHEDULER_JOB}" \
      --location="${REGION}" \
      --project="${PROJECT}" \
      --quiet
  fi
else
  gcloud scheduler jobs create http "${SCHEDULER_JOB}" \
    --location="${REGION}" \
    --schedule="* * * * *" \
    --uri="${RESUME_URI}" \
    --http-method=POST \
    --oidc-service-account-email="${SCHEDULER_SA}" \
    --oidc-token-audience="${COORDINATOR_URL}" \
    --project="${PROJECT}" \
    --quiet
fi

echo ""
echo "Deployment complete."
echo "  Control plane:    ${IMAGE_SHA}"
echo "  Dashboard image:  ${DASHBOARD_IMAGE_SHA}"
echo "  Coordinator URL:  ${COORDINATOR_URL}"
echo "  Dashboard URL:    ${DASHBOARD_URL} (IAP-protected)"
echo "  Worker pools:     ${DETECTOR_POOL}, ${DISPATCHER_POOL} (1 instance each)"
echo "  Scheduler job:    ${SCHEDULER_JOB} -> POST ${RESUME_URI}"
echo "  Spanner DB:       ${INSTANCE}/${DATABASE}"
echo "  BigQuery dataset: ${BQ_DATASET}"
