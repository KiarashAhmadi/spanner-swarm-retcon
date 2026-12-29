#!/usr/bin/env bash
set -euo pipefail

# Idempotent Terraform wrapper for deploying the Retcon control plane on Google Cloud (D27).
# Steps:
#   1. Ensure versioned GCS bucket for Terraform remote state
#   2. Apply infra/terraform/live/build (Artifact Registry, Cloud Build SA, source bucket)
#   3. Build and push digest-pinned images via infra/build-images.sh
#   4. Apply infra/terraform/live/runtime (coordinator, IAP dashboard, MCP, per-DB worker pools & guards)
#
# Never creates, drops, or runs DDL against any Cloud Spanner database (use `retcon attach` / `retcon apply`).

usage() {
  cat <<'EOF'
Usage: ./infra/deploy.sh [OPTIONS]

Options:
  --config <path>    Path to retcon.yaml (defaults to ./retcon.yaml if present).
  --smoke-fixtures   Enable test-only smoke fixtures (quarantine-events pull subscription and retcon-smoke-agent SA).
  --skip-build       Skip building images (requires RETCON_CONTROLPLANE_IMAGE, RETCON_DASHBOARD_IMAGE, and RETCON_MCP_IMAGE).
  --plan-only        Run terraform plan for live/runtime instead of apply.
  --allow-deletions  Allow terraform apply to destroy or replace existing resources.
  -h, --help         Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_SPANNER_INSTANCE  Spanner instance ID (required unless using retcon.yaml with explicit instances)
  RETCON_DATABASE          Spanner database ID (required when no retcon.yaml is used)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_TFSTATE_BUCKET    GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_AR_REPO           Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET      Cloud Build source bucket (default: <project>-retcon-build-sources)
  RETCON_INVOKER_EMAIL     Principal granted run.invoker on coordinator/guard/MCP (default: gcloud account)
  RETCON_DASHBOARD_USERS   Comma-separated IAP principals (default: RETCON_INVOKER_EMAIL)
  RETCON_MCP_DATABASE_ID   Logical database ID for retcon-mcp (default: first entry in registry)
  RETCON_MCP_AGENT_BINDINGS Optional JSON object mapping serviceAccount:<email> or user:<email>
                           to {"agents":[...],"kinds":["AGENT"]} for retcon-mcp (default: {})
  RETCON_SMOKE_FIXTURES    Enable smoke fixtures (default: false)
  RETCON_WORKER_INSTANCES  Manual instance count for detector worker pools (default: 1)
  RETCON_SCHEDULES_PAUSED  Pause Cloud Scheduler jobs (default: false)
  RETCON_ALLOW_DELETIONS   Allow terraform apply to destroy or replace resources (default: false)
EOF
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

CONFIG_PATH="${RETCON_CONFIG:-}"
SMOKE_FIXTURES="${RETCON_SMOKE_FIXTURES:-false}"
SKIP_BUILD="${RETCON_SKIP_BUILD:-false}"
PLAN_ONLY=false
ALLOW_DELETIONS="${RETCON_ALLOW_DELETIONS:-false}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)
      CONFIG_PATH="$2"
      shift 2
      ;;
    --smoke-fixtures)
      SMOKE_FIXTURES=true
      shift
      ;;
    --skip-build)
      SKIP_BUILD=true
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
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
# retcon-mcp is the only path agents have to Spanner (D29), so it is always deployed.
if [[ "${RETCON_ENABLE_MCP:-true}" != true ]]; then
  echo "Error: RETCON_ENABLE_MCP is no longer supported; retcon-mcp is always deployed. Unset it." >&2
  exit 1
fi
MCP_DATABASE_ID="${RETCON_MCP_DATABASE_ID:-}"
MCP_AGENT_BINDINGS="${RETCON_MCP_AGENT_BINDINGS:-}"
if [[ -z "${MCP_AGENT_BINDINGS//[[:space:]]/}" ]]; then
  MCP_AGENT_BINDINGS="{}"
fi
if ! python3 - "${MCP_AGENT_BINDINGS}" <<'PY'
import json, sys

try:
    parsed = json.loads(sys.argv[1])
except json.JSONDecodeError as exc:
    print(f"Error: RETCON_MCP_AGENT_BINDINGS is not valid JSON: {exc}", file=sys.stderr)
    sys.exit(1)
if not isinstance(parsed, dict):
    print("Error: RETCON_MCP_AGENT_BINDINGS must be a JSON object.", file=sys.stderr)
    sys.exit(1)
PY
then
  exit 1
fi
WORKER_INSTANCES="${RETCON_WORKER_INSTANCES:-1}"
SCHEDULES_PAUSED="${RETCON_SCHEDULES_PAUSED:-false}"

INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
if [[ -z "${INVOKER_EMAIL}" ]]; then
  echo "Error: set RETCON_INVOKER_EMAIL or authenticate gcloud with an active account." >&2
  exit 1
fi
RETCON_DASHBOARD_USERS="${RETCON_DASHBOARD_USERS:-${INVOKER_EMAIL}}"

if [[ -z "${CONFIG_PATH}" && -f "${REPO_ROOT}/retcon.yaml" ]]; then
  CONFIG_PATH="${REPO_ROOT}/retcon.yaml"
fi

format_principal() {
  local entry="$1"
  case "${entry}" in
    user:*|group:*|serviceAccount:*|domain:*)
      echo "${entry}"
      ;;
    *.gserviceaccount.com)
      echo "serviceAccount:${entry}"
      ;;
    *)
      echo "user:${entry}"
      ;;
  esac
}

json_array_from_csv() {
  local csv="$1"
  python3 - "$csv" <<'PY'
import json, sys

raw = sys.argv[1]
out = []
for item in raw.split(","):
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

COORDINATOR_INVOKERS_JSON="$(json_array_from_csv "${INVOKER_EMAIL}")"
DASHBOARD_MEMBERS_JSON="$(json_array_from_csv "${RETCON_DASHBOARD_USERS}")"
if [[ "${DASHBOARD_MEMBERS_JSON}" == "[]" ]]; then
  echo "Error: RETCON_DASHBOARD_USERS produced no valid principals." >&2
  exit 1
fi

echo "[1/5] Ensuring Terraform state bucket 'gs://${TFSTATE_BUCKET}' and IAP service identity..."
if ! gcloud storage buckets describe "gs://${TFSTATE_BUCKET}" \
  --project="${PROJECT}" \
  --quiet >/dev/null 2>&1; then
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

echo "[2/5] Applying Terraform build root (infra/terraform/live/build)..."
BUILD_DIR="${SCRIPT_DIR}/terraform/live/build"
export TF_VAR_project_id="${PROJECT}"
export TF_VAR_region="${REGION}"
export TF_VAR_repository_id="${AR_REPO}"
export TF_VAR_source_bucket_name="${BUILD_BUCKET}"

terraform -chdir="${BUILD_DIR}" init -reconfigure -input=false \
  -backend-config="bucket=${TFSTATE_BUCKET}" \
  -backend-config="prefix=retcon/build"
terraform -chdir="${BUILD_DIR}" apply -auto-approve -input=false

echo "[3/5] Resolving container image digests..."
if [[ "${SKIP_BUILD}" == true ]]; then
  CONTROLPLANE_IMAGE="${RETCON_CONTROLPLANE_IMAGE:?Set RETCON_CONTROLPLANE_IMAGE when using --skip-build}"
  DASHBOARD_IMAGE="${RETCON_DASHBOARD_IMAGE:?Set RETCON_DASHBOARD_IMAGE when using --skip-build}"
  MCP_IMAGE="${RETCON_MCP_IMAGE:?Set RETCON_MCP_IMAGE when using --skip-build}"
else
  BUILD_ENV="$(
    RETCON_SPANNER_PROJECT="${PROJECT}" \
    RETCON_REGION="${REGION}" \
    RETCON_AR_REPO="${AR_REPO}" \
    RETCON_BUILD_BUCKET="${BUILD_BUCKET}" \
      "${SCRIPT_DIR}/build-images.sh" --env
  )"
  CONTROLPLANE_IMAGE="$(printf '%s\n' "${BUILD_ENV}" | awk -F= '$1=="CONTROLPLANE_IMAGE"{print substr($0, index($0,"=")+1)}')"
  DASHBOARD_IMAGE="$(printf '%s\n' "${BUILD_ENV}" | awk -F= '$1=="DASHBOARD_IMAGE"{print substr($0, index($0,"=")+1)}')"
  MCP_IMAGE="$(printf '%s\n' "${BUILD_ENV}" | awk -F= '$1=="MCP_IMAGE"{print substr($0, index($0,"=")+1)}')"
fi

echo "[4/5] Resolving database registry for Terraform runtime root..."
if [[ -n "${CONFIG_PATH}" ]]; then
  echo "Using database registry from ${CONFIG_PATH} via 'retcon registry'..."
  DATABASES_JSON="$(cd "${REPO_ROOT}/controlplane" && go run ./cmd/retcon registry -f "${CONFIG_PATH}")"
else
  INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE or provide --config retcon.yaml}"
  DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE or provide --config retcon.yaml}"
  DATABASES_JSON="$(python3 - "${PROJECT}" "${INSTANCE}" "${DATABASE}" <<'PY'
import json, sys
project, instance, database = sys.argv[1:4]
print(json.dumps([{"id": database, "project": project, "instance": instance, "database": database}]))
PY
)"
fi

echo "[5/5] Running Terraform runtime root (infra/terraform/live/runtime)..."
RUNTIME_DIR="${SCRIPT_DIR}/terraform/live/runtime"
export TF_VAR_controlplane_image="${CONTROLPLANE_IMAGE}"
export TF_VAR_dashboard_image="${DASHBOARD_IMAGE}"
export TF_VAR_mcp_image="${MCP_IMAGE}"
export TF_VAR_mcp_database_id="${MCP_DATABASE_ID}"
export TF_VAR_mcp_agent_bindings="${MCP_AGENT_BINDINGS}"
export TF_VAR_databases="${DATABASES_JSON}"
export TF_VAR_coordinator_invokers="${COORDINATOR_INVOKERS_JSON}"
export TF_VAR_dashboard_iap_members="${DASHBOARD_MEMBERS_JSON}"
export TF_VAR_worker_instances="${WORKER_INSTANCES}"
export TF_VAR_schedules_paused="${SCHEDULES_PAUSED}"
export TF_VAR_smoke_fixtures="${SMOKE_FIXTURES}"

terraform -chdir="${RUNTIME_DIR}" init -reconfigure -input=false \
  -backend-config="bucket=${TFSTATE_BUCKET}" \
  -backend-config="prefix=retcon/runtime"

if [[ "${PLAN_ONLY}" == true ]]; then
  terraform -chdir="${RUNTIME_DIR}" plan -input=false
  exit 0
fi

PLAN_FILE="$(mktemp)"
PLAN_JSON="$(mktemp)"
cleanup_plan() {
  rm -f "${PLAN_FILE}" "${PLAN_JSON}"
}
trap cleanup_plan EXIT

terraform -chdir="${RUNTIME_DIR}" plan -out="${PLAN_FILE}" -input=false
terraform -chdir="${RUNTIME_DIR}" show -json "${PLAN_FILE}" > "${PLAN_JSON}"
DELETIONS="$(python3 - "${PLAN_JSON}" <<'PY'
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
if [[ -n "${DELETIONS}" && "${ALLOW_DELETIONS}" != true ]]; then
  echo "Error: Terraform plan for infra/terraform/live/runtime includes resource deletion(s):" >&2
  while IFS= read -r addr; do
    [[ -n "${addr}" ]] && echo "  - ${addr}" >&2
  done <<< "${DELETIONS}"
  echo "Review the plan above and re-run with --allow-deletions (or RETCON_ALLOW_DELETIONS=true) to proceed." >&2
  rm -f "${PLAN_FILE}"
  exit 1
fi

terraform -chdir="${RUNTIME_DIR}" apply -auto-approve -input=false "${PLAN_FILE}"
rm -f "${PLAN_FILE}"

echo ""
echo "Deployment complete. Terraform outputs:"
terraform -chdir="${RUNTIME_DIR}" output
