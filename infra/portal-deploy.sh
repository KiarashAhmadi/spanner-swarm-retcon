#!/usr/bin/env bash
set -euo pipefail

# Idempotent deployment wrapper for the isolated Cloud Support Portal stack (M10, D33).
# Never modifies infra/terraform/live/runtime or existing non-portal Spanner databases.
#
# Steps:
#   1. Ensure versioned GCS Terraform state bucket, IAP service identity, and live/build root
#   2. Build and push all 5 digest-pinned images (controlplane, dashboard, mcp, portal-backend, portal-web)
#   3. Create/verify the isolated Spanner database via retcon-portal-bootstrap (fails closed on foreign DBs)
#   4. Apply infra/terraform/live/support-portal (GCS backend prefix: retcon/support-portal)
#   5. Apply infra/support-portal.example.yaml via `retcon apply --apply`
#   6. Refresh portal-mcp (so new named queries load) and seed catalog data
#   7. Enable intake (and resume Cloud Tasks queue) once seeding succeeds, then print URLs

usage() {
  cat <<'EOF'
Usage: ./infra/portal-deploy.sh [OPTIONS]

Options:
  --skip-build      Skip building container images (uses RETCON_*_IMAGE env vars, or existing TF outputs in --plan-only).
  --skip-bootstrap  Skip DB creation/verification and seeding (steps 3 and 6 seed).
  --plan-only        Run terraform plan on live/support-portal without applying or building images.
  --allow-deletions  Allow terraform apply to destroy or replace existing resources.
  --enable-intake    Ensure intake_enabled=true after apply (default: enabled after bootstrap/seed succeeds).
  -h, --help        Show this help message.

Environment:
  RETCON_SPANNER_PROJECT     GCP project ID (required)
  RETCON_SPANNER_INSTANCE    Cloud Spanner Enterprise instance ID (required)
  RETCON_PORTAL_DATABASE     Isolated portal Spanner database ID (default: support-portal)
  RETCON_PORTAL_PREFIX       Terraform name_prefix (default: portal)
  RETCON_REGION              GCP region (default: europe-west1)
  RETCON_TFSTATE_BUCKET      GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_AR_REPO             Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET        Cloud Build source bucket (default: <project>-retcon-build-sources)
  RETCON_INVOKER_EMAIL       Default principal for IAP/coordinator/supervisor (default: active gcloud account)
  PORTAL_STAFF_USERS         Comma-separated IAP principals for portal-web (default: RETCON_INVOKER_EMAIL)
  PORTAL_SUPERVISOR_EMAILS   Comma-separated supervisor emails for portal-web (default: RETCON_INVOKER_EMAIL)
  PORTAL_OPERATOR_USERS      Comma-separated IAP principals for portal-dashboard (default: PORTAL_STAFF_USERS)
  PORTAL_ENABLE_IAP          Enable Cloud Run native IAP (default: true)
  PORTAL_SCHEDULES_PAUSED    Pause Cloud Scheduler jobs (default: false)
  RETCON_ALLOW_DELETIONS     Allow terraform apply to destroy or replace resources (default: false)
  RETCON_CONTROLPLANE_IMAGE  Required with --skip-build (unless --plan-only with existing state)
  RETCON_DASHBOARD_IMAGE     Required with --skip-build (unless --plan-only with existing state)
  RETCON_MCP_IMAGE           Required with --skip-build (unless --plan-only with existing state)
  PORTAL_BACKEND_IMAGE       Required with --skip-build (unless --plan-only with existing state)
  PORTAL_WEB_IMAGE           Required with --skip-build (unless --plan-only with existing state)
EOF
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SKIP_BUILD=false
SKIP_BOOTSTRAP=false
PLAN_ONLY=false
ALLOW_DELETIONS="${RETCON_ALLOW_DELETIONS:-false}"
ENABLE_INTAKE_FLAG=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-build)
      SKIP_BUILD=true
      shift
      ;;
    --skip-bootstrap)
      SKIP_BOOTSTRAP=true
      shift
      ;;
    --plan-only)
      PLAN_ONLY=true
      shift
      ;;
    --allow-deletions)
      ALLOW_DELETIONS=true
      shift
      ;;
    --enable-intake)
      ENABLE_INTAKE_FLAG=true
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
INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE to your Cloud Spanner instance ID}"
DATABASE="${RETCON_PORTAL_DATABASE:-support-portal}"
NAME_PREFIX="${RETCON_PORTAL_PREFIX:-portal}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
ENABLE_IAP="${PORTAL_ENABLE_IAP:-true}"
if [[ -n "${PORTAL_WORKER_INSTANCES+x}" ]]; then
  echo "Error: PORTAL_WORKER_INSTANCES is no longer supported; the drift detector worker pool was removed in M12 (D36). Unset it." >&2
  exit 1
fi
SCHEDULES_PAUSED="${PORTAL_SCHEDULES_PAUSED:-false}"

INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
if [[ -z "${INVOKER_EMAIL}" ]]; then
  echo "Error: set RETCON_INVOKER_EMAIL or authenticate gcloud with an active account." >&2
  exit 1
fi

STAFF_USERS="${PORTAL_STAFF_USERS:-${INVOKER_EMAIL}}"
SUPERVISOR_EMAILS="${PORTAL_SUPERVISOR_EMAILS:-${INVOKER_EMAIL}}"
OPERATOR_USERS="${PORTAL_OPERATOR_USERS:-${STAFF_USERS}}"

json_principals_from_csv() {
  python3 - "$1" <<'PY'
import json, sys

out = []
for item in sys.argv[1].split(","):
    s = item.strip()
    if not s:
        continue
    if s.startswith(("user:", "group:", "serviceAccount:", "domain:")):
        out.append(s)
    elif s.endswith(".gserviceaccount.com"):
        out.append(f"serviceAccount:{s}")
    else:
        out.append(f"user:{s}")
print(json.dumps(out))
PY
}

json_emails_from_csv() {
  python3 - "$1" <<'PY'
import json, sys

out = []
for item in sys.argv[1].split(","):
    s = item.strip()
    if not s:
        continue
    for prefix in ("user:", "serviceAccount:"):
        if s.startswith(prefix):
            s = s[len(prefix):]
    out.append(s.lower())
print(json.dumps(out))
PY
}

STAFF_JSON="$(json_principals_from_csv "${STAFF_USERS}")"
OPERATOR_JSON="$(json_principals_from_csv "${OPERATOR_USERS}")"
SUPERVISOR_JSON="$(json_emails_from_csv "${SUPERVISOR_EMAILS}")"
EXTRA_INVOKERS_JSON="$(json_principals_from_csv "${INVOKER_EMAIL}")"

BUILD_DIR="${SCRIPT_DIR}/terraform/live/build"
PORTAL_DIR="${SCRIPT_DIR}/terraform/live/support-portal"

TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

init_portal() {
  terraform -chdir="${PORTAL_DIR}" init -reconfigure -input=false \
    -backend-config="bucket=${TFSTATE_BUCKET}" \
    -backend-config="prefix=retcon/support-portal"
}

apply_portal() {
  local plan_file plan_json deletions
  plan_file="$(mktemp "${TMP_DIR}/portal.tfplan.XXXXXX")"
  plan_json="$(mktemp "${TMP_DIR}/portal.tfplan.json.XXXXXX")"
  terraform -chdir="${PORTAL_DIR}" plan -out="${plan_file}" -input=false
  terraform -chdir="${PORTAL_DIR}" show -json "${plan_file}" > "${plan_json}"
  deletions="$(python3 - "${plan_json}" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as fh:
    plan = json.load(fh)
for rc in plan.get("resource_changes") or []:
    actions = (rc.get("change") or {}).get("actions") or []
    if "delete" in actions:
        addr = rc.get("address") or ""
        if addr:
            print(addr)
PY
)"
  rm -f "${plan_json}"
  if [[ -n "${deletions}" && "${ALLOW_DELETIONS}" != true ]]; then
    echo "Error: Terraform plan for infra/terraform/live/support-portal includes resource deletion(s):" >&2
    while IFS= read -r addr; do
      [[ -n "${addr}" ]] && echo "  - ${addr}" >&2
    done <<< "${deletions}"
    echo "Review the plan above and re-run with --allow-deletions (or RETCON_ALLOW_DELETIONS=true) to proceed." >&2
    rm -f "${plan_file}"
    exit 1
  fi
  terraform -chdir="${PORTAL_DIR}" apply -auto-approve -input=false "${plan_file}"
  rm -f "${plan_file}"
}

export TF_VAR_project_id="${PROJECT}"
export TF_VAR_region="${REGION}"
export TF_VAR_spanner_instance="${INSTANCE}"
export TF_VAR_spanner_database="${DATABASE}"
export TF_VAR_name_prefix="${NAME_PREFIX}"
export TF_VAR_enable_iap="${ENABLE_IAP}"
export TF_VAR_staff_iap_members="${STAFF_JSON}"
export TF_VAR_supervisor_emails="${SUPERVISOR_JSON}"
export TF_VAR_operator_iap_members="${OPERATOR_JSON}"
export TF_VAR_extra_invokers="${EXTRA_INVOKERS_JSON}"
export TF_VAR_schedules_paused="${SCHEDULES_PAUSED}"

if [[ "${PLAN_ONLY}" == true ]]; then
  echo "[plan-only] Running terraform plan for infra/terraform/live/support-portal (no build or apply)."
  if [[ "${SKIP_BUILD}" != true ]]; then
    echo "Warning: --plan-only skips image builds; pass --skip-build with explicit RETCON_*_IMAGE/PORTAL_*_IMAGE vars for an exact diff." >&2
  fi
  if ! gcloud storage buckets describe "gs://${TFSTATE_BUCKET}" --project="${PROJECT}" --quiet >/dev/null 2>&1; then
    echo "Error: Terraform state bucket 'gs://${TFSTATE_BUCKET}' does not exist yet." >&2
    exit 1
  fi
  init_portal
  OUT_JSON="$(terraform -chdir="${PORTAL_DIR}" output -json 2>/dev/null || echo '{}')"
  read_out() {
    python3 - "${OUT_JSON}" "$1" <<'PY'
import json, sys
val = json.loads(sys.argv[1]).get(sys.argv[2], {}).get("value")
print("" if val is None else val)
PY
  }
  export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-$(read_out controlplane_image)}"
  export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-$(read_out dashboard_image)}"
  export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-$(read_out mcp_image)}"
  export TF_VAR_portal_backend_image="${PORTAL_BACKEND_IMAGE:-$(read_out portal_backend_image)}"
  export TF_VAR_portal_web_image="${PORTAL_WEB_IMAGE:-$(read_out portal_web_image)}"
  export TF_VAR_controlplane_image="${TF_VAR_controlplane_image:-placeholder}"
  export TF_VAR_dashboard_image="${TF_VAR_dashboard_image:-placeholder}"
  export TF_VAR_mcp_image="${TF_VAR_mcp_image:-placeholder}"
  export TF_VAR_portal_backend_image="${TF_VAR_portal_backend_image:-placeholder}"
  export TF_VAR_portal_web_image="${TF_VAR_portal_web_image:-placeholder}"
  export TF_VAR_intake_enabled="$( [[ "${ENABLE_INTAKE_FLAG}" == true ]] && echo true || echo false )"
  terraform -chdir="${PORTAL_DIR}" plan -input=false
  exit 0
fi

echo "[1/7] Ensuring Terraform state bucket 'gs://${TFSTATE_BUCKET}', IAP identity, and build root..."
if ! gcloud storage buckets describe "gs://${TFSTATE_BUCKET}" --project="${PROJECT}" --quiet >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${TFSTATE_BUCKET}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --public-access-prevention \
    --project="${PROJECT}" \
    --quiet
fi
gcloud storage buckets update "gs://${TFSTATE_BUCKET}" \
  --versioning \
  --uniform-bucket-level-access \
  --public-access-prevention \
  --project="${PROJECT}" \
  --quiet

if ! IAP_ID_OUT="$(gcloud beta services identity create \
  --service=iap.googleapis.com \
  --project="${PROJECT}" \
  --quiet 2>&1)"; then
  if ! printf '%s\n' "${IAP_ID_OUT}" | grep -qiE 'ALREADY_EXISTS|already exists'; then
    echo "${IAP_ID_OUT}" >&2
    exit 1
  fi
fi

if ! gcloud artifacts repositories describe "${AR_REPO}" \
  --location="${REGION}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
  echo "Artifact Registry repo '${AR_REPO}' not found; applying infra/terraform/live/build..."
  (
    export TF_VAR_repository_id="${AR_REPO}"
    export TF_VAR_source_bucket_name="${BUILD_BUCKET}"
    terraform -chdir="${BUILD_DIR}" init -reconfigure -input=false \
      -backend-config="bucket=${TFSTATE_BUCKET}" \
      -backend-config="prefix=retcon/build"
    terraform -chdir="${BUILD_DIR}" apply -auto-approve -input=false
  )
fi

echo "[2/7] Resolving container image digests..."
if [[ "${SKIP_BUILD}" == true ]]; then
  CONTROLPLANE_IMAGE="${RETCON_CONTROLPLANE_IMAGE:?Set RETCON_CONTROLPLANE_IMAGE when using --skip-build}"
  DASHBOARD_IMAGE="${RETCON_DASHBOARD_IMAGE:?Set RETCON_DASHBOARD_IMAGE when using --skip-build}"
  MCP_IMAGE="${RETCON_MCP_IMAGE:?Set RETCON_MCP_IMAGE when using --skip-build}"
  PORTAL_BACKEND_IMG="${PORTAL_BACKEND_IMAGE:?Set PORTAL_BACKEND_IMAGE when using --skip-build}"
  PORTAL_WEB_IMG="${PORTAL_WEB_IMAGE:?Set PORTAL_WEB_IMAGE when using --skip-build}"
else
  BUILD_ENV="$(
    RETCON_SPANNER_PROJECT="${PROJECT}" \
    RETCON_REGION="${REGION}" \
    RETCON_AR_REPO="${AR_REPO}" \
    RETCON_BUILD_BUCKET="${BUILD_BUCKET}" \
      "${SCRIPT_DIR}/build-images.sh" --with-portal --env
  )"
  parse_env() {
    printf '%s\n' "${BUILD_ENV}" | awk -F= -v k="$1" '$1==k{print substr($0, index($0,"=")+1)}'
  }
  CONTROLPLANE_IMAGE="$(parse_env CONTROLPLANE_IMAGE)"
  DASHBOARD_IMAGE="$(parse_env DASHBOARD_IMAGE)"
  MCP_IMAGE="$(parse_env MCP_IMAGE)"
  PORTAL_BACKEND_IMG="$(parse_env PORTAL_BACKEND_IMAGE)"
  PORTAL_WEB_IMG="$(parse_env PORTAL_WEB_IMAGE)"
fi

export TF_VAR_controlplane_image="${CONTROLPLANE_IMAGE}"
export TF_VAR_dashboard_image="${DASHBOARD_IMAGE}"
export TF_VAR_mcp_image="${MCP_IMAGE}"
export TF_VAR_portal_backend_image="${PORTAL_BACKEND_IMG}"
export TF_VAR_portal_web_image="${PORTAL_WEB_IMG}"

FIRST_BOOTSTRAP=false
echo "[3/7] Checking/bootstrapping isolated Spanner database '${INSTANCE}/${DATABASE}'..."
if [[ "${SKIP_BOOTSTRAP}" == true ]]; then
  echo "Skipping bootstrap (--skip-bootstrap)."
else
  if gcloud spanner databases describe "${DATABASE}" \
    --instance="${INSTANCE}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    echo "Database '${INSTANCE}/${DATABASE}' already exists; verifying ownership via retcon-portal-bootstrap --seed-only..."
    (
      cd "${REPO_ROOT}/demo"
      RETCON_SPANNER_PROJECT="${PROJECT}" \
      RETCON_SPANNER_INSTANCE="${INSTANCE}" \
      RETCON_DATABASE="${DATABASE}" \
      PORTAL_MAX_SLOTS="${PORTAL_MAX_SLOTS:-${TF_VAR_max_concurrent_dispatches:-20}}" \
        uv run retcon-portal-bootstrap --seed-only
    )
  else
    FIRST_BOOTSTRAP=true
    (
      cd "${REPO_ROOT}/demo"
      RETCON_SPANNER_PROJECT="${PROJECT}" \
      RETCON_SPANNER_INSTANCE="${INSTANCE}" \
      RETCON_DATABASE="${DATABASE}" \
      PORTAL_MAX_SLOTS="${PORTAL_MAX_SLOTS:-${TF_VAR_max_concurrent_dispatches:-20}}" \
        uv run retcon-portal-bootstrap
    )
  fi
fi

echo "[4/7] Applying Terraform root (infra/terraform/live/support-portal)..."
INITIAL_INTAKE="false"
if [[ "${FIRST_BOOTSTRAP}" == false && "${ENABLE_INTAKE_FLAG}" == true && "${SKIP_BOOTSTRAP}" == true ]]; then
  INITIAL_INTAKE="true"
fi
export TF_VAR_intake_enabled="${INITIAL_INTAKE}"

init_portal
if [[ -z "${TF_VAR_work_queue_name:-}" ]]; then
  EXISTING_QUEUE="$(terraform -chdir="${PORTAL_DIR}" output -raw queue_name 2>/dev/null || true)"
  if [[ -n "${EXISTING_QUEUE}" && "${EXISTING_QUEUE}" != "${NAME_PREFIX}-work" ]]; then
    export TF_VAR_work_queue_name="${EXISTING_QUEUE}"
  fi
fi
apply_portal

QUEUE_NAME="$(terraform -chdir="${PORTAL_DIR}" output -raw queue_name)"

echo "[5/7] Applying infra/support-portal.example.yaml via 'retcon apply --apply'..."
(
  cd "${REPO_ROOT}/controlplane"
  RETCON_SPANNER_PROJECT="${PROJECT}" \
  RETCON_SPANNER_INSTANCE="${INSTANCE}" \
  RETCON_PORTAL_DATABASE="${DATABASE}" \
    go run ./cmd/retcon apply -f "${SCRIPT_DIR}/support-portal.example.yaml" --apply
)

echo "[6/7] Refreshing '${NAME_PREFIX}-mcp' and seeding catalog data..."
gcloud run services update "${NAME_PREFIX}-mcp" \
  --region="${REGION}" \
  --project="${PROJECT}" \
  --update-env-vars="RETCON_MCP_REFRESHED_AT=$(date +%s)" \
  --quiet >/dev/null

if [[ "${SKIP_BOOTSTRAP}" != true ]]; then
  (
    cd "${REPO_ROOT}/demo"
    RETCON_SPANNER_PROJECT="${PROJECT}" \
    RETCON_SPANNER_INSTANCE="${INSTANCE}" \
    RETCON_DATABASE="${DATABASE}" \
    PORTAL_MAX_SLOTS="${PORTAL_MAX_SLOTS:-${TF_VAR_max_concurrent_dispatches:-20}}" \
      uv run retcon-portal-bootstrap --seed-only --seed --enable-intake
  )
fi

echo "[7/7] Finalizing intake state and resuming Cloud Tasks queue..."
FINAL_INTAKE="true"
if [[ "${SKIP_BOOTSTRAP}" == true && "${ENABLE_INTAKE_FLAG}" != true ]]; then
  FINAL_INTAKE="false"
fi

if [[ "${FINAL_INTAKE}" == true && "${INITIAL_INTAKE}" != true ]]; then
  export TF_VAR_intake_enabled="true"
  apply_portal
fi

if [[ "${SCHEDULES_PAUSED}" != true ]]; then
  gcloud tasks queues resume "${QUEUE_NAME}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1 || true
fi

PORTAL_WEB_URL="$(terraform -chdir="${PORTAL_DIR}" output -raw portal_web_url)"
DASHBOARD_URL="$(terraform -chdir="${PORTAL_DIR}" output -raw dashboard_url)"

echo ""
echo "Cloud Support Portal deployment complete:"
echo "  portal_web_url: ${PORTAL_WEB_URL}"
echo "  dashboard_url:  ${DASHBOARD_URL}"
echo "  intake_enabled: ${FINAL_INTAKE}"
