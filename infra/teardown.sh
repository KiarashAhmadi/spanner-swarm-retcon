#!/usr/bin/env bash
set -euo pipefail

# Pause or tear down Retcon cloud resources managed by Terraform (D27).
# Never deletes the Cloud Spanner instance (use infra/spanner-delete.sh explicitly for that)
# and never drops Spanner databases unless --delete-database is passed.

usage() {
  cat <<'EOF'
Usage: ./infra/teardown.sh [OPTIONS]

Options:
  --pause            Apply worker_instances=0 and schedules_paused=true to live/runtime
                     (zero ongoing worker-pool billing; re-run deploy.sh to resume).
  --yes, -y          Skip interactive confirmation prompt for full teardown.
  --config <path>    Path to retcon.yaml (defaults to ./retcon.yaml if present).
  --delete-database  Also drop the Spanner database ($RETCON_DATABASE; requires
                     RETCON_SPANNER_INSTANCE and RETCON_DATABASE).
  -h, --help         Show this help message.
EOF
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

PAUSE_ONLY=false
ASSUME_YES=false
DELETE_DATABASE=false
CONFIG_PATH="${RETCON_CONFIG:-}"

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
    --config)
      CONFIG_PATH="$2"
      shift 2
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
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"

if [[ -z "${CONFIG_PATH}" && -f "${REPO_ROOT}/retcon.yaml" ]]; then
  CONFIG_PATH="${REPO_ROOT}/retcon.yaml"
fi

BUILD_DIR="${SCRIPT_DIR}/terraform/live/build"
RUNTIME_DIR="${SCRIPT_DIR}/terraform/live/runtime"

resolve_databases_json() {
  if [[ -n "${CONFIG_PATH}" ]]; then
    (cd "${REPO_ROOT}/controlplane" && go run ./cmd/retcon registry -f "${CONFIG_PATH}")
    return 0
  fi
  if [[ -n "${RETCON_SPANNER_INSTANCE:-}" && -n "${RETCON_DATABASE:-}" ]]; then
    python3 - "${PROJECT}" "${RETCON_SPANNER_INSTANCE}" "${RETCON_DATABASE}" <<'PY'
import json, sys
project, instance, database = sys.argv[1:4]
print(json.dumps([{"id": database, "project": project, "instance": instance, "database": database}]))
PY
    return 0
  fi
  # Fallback from current Terraform state outputs if available.
  terraform -chdir="${RUNTIME_DIR}" output -raw registry_json 2>/dev/null || echo '[{"id":"placeholder","instance":"placeholder","database":"placeholder"}]'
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

init_runtime() {
  terraform -chdir="${RUNTIME_DIR}" init -reconfigure -input=false \
    -backend-config="bucket=${TFSTATE_BUCKET}" \
    -backend-config="prefix=retcon/runtime"
}

init_build() {
  terraform -chdir="${BUILD_DIR}" init -reconfigure -input=false \
    -backend-config="bucket=${TFSTATE_BUCKET}" \
    -backend-config="prefix=retcon/build"
}

export TF_VAR_project_id="${PROJECT}"
export TF_VAR_region="${REGION}"
export TF_VAR_repository_id="${AR_REPO}"
export TF_VAR_source_bucket_name="${BUILD_BUCKET}"

if [[ "${PAUSE_ONLY}" == true ]]; then
  echo "Pausing Retcon worker pools (worker_instances=0) and Cloud Scheduler jobs (schedules_paused=true)..."
  init_runtime

  OUT_JSON="$(terraform -chdir="${RUNTIME_DIR}" output -json)"
  read_output() {
    python3 - "$OUT_JSON" "$1" <<'PY'
import json, sys
data = json.loads(sys.argv[1])
key = sys.argv[2]
val = data.get(key, {}).get("value")
print("" if val is None else val)
PY
  }

  export TF_VAR_controlplane_image="$(read_output controlplane_image)"
  export TF_VAR_dashboard_image="$(read_output dashboard_image)"
  export TF_VAR_mcp_image="$(read_output mcp_image)"
  export TF_VAR_smoke_sink_image="$(read_output smoke_sink_image)"
  if [[ -z "${TF_VAR_controlplane_image}" || -z "${TF_VAR_dashboard_image}" ]]; then
    echo "Error: could not read deployed image digests from Terraform state outputs." >&2
    exit 1
  fi
  export TF_VAR_enable_mcp="$( [[ -n "${TF_VAR_mcp_image}" ]] && echo true || echo false )"
  export TF_VAR_smoke_fixtures="$( [[ -n "$(read_output smoke_secret_name)" ]] && echo true || echo false )"
  export TF_VAR_databases="$(resolve_databases_json)"

  INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
  if [[ -n "${INVOKER_EMAIL}" ]]; then
    export TF_VAR_coordinator_invokers="$(json_array_from_csv "${INVOKER_EMAIL}")"
    export TF_VAR_dashboard_iap_members="$(json_array_from_csv "${RETCON_DASHBOARD_USERS:-${INVOKER_EMAIL}}")"
  fi

  export TF_VAR_worker_instances=0
  export TF_VAR_schedules_paused=true

  terraform -chdir="${RUNTIME_DIR}" apply -auto-approve -input=false
  echo "Paused: all worker pools scaled to 0 instances and schedules paused."
  echo "Re-run ./infra/deploy.sh to resume."
  exit 0
fi

echo "About to destroy Terraform-managed Retcon resources in project '${PROJECT}' (${REGION}):"
echo "  - Runtime root: infra/terraform/live/runtime (services, worker pools, jobs, schedules, Pub/Sub, IAM, smoke fixtures)"
echo "  - Build root:   infra/terraform/live/build (Artifact Registry repo, build bucket, build SA)"
echo "  - State bucket: gs://${TFSTATE_BUCKET} (kept intact)"
if [[ "${DELETE_DATABASE}" == true ]]; then
  INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE when passing --delete-database}"
  DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE when passing --delete-database}"
  echo "  - Spanner database: ${INSTANCE}/${DATABASE} (--delete-database)"
fi
echo "Note: Cloud Spanner instance will NOT be deleted (use ./infra/spanner-delete.sh explicitly)."

if [[ "${ASSUME_YES}" != true ]]; then
  read -r -p "Type 'yes' to confirm teardown: " reply
  if [[ "${reply}" != "yes" ]]; then
    echo "Teardown aborted."
    exit 1
  fi
fi

echo "[1/3] Destroying Terraform runtime root (infra/terraform/live/runtime)..."
init_runtime
export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-placeholder}"
export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-placeholder}"
export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-placeholder}"
export TF_VAR_databases="$(resolve_databases_json)"
terraform -chdir="${RUNTIME_DIR}" destroy -auto-approve -input=false

echo "[2/3] Destroying Terraform build root (infra/terraform/live/build)..."
init_build
terraform -chdir="${BUILD_DIR}" destroy -auto-approve -input=false

echo "[3/3] Processing optional Spanner database deletion..."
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

echo "Teardown complete."
