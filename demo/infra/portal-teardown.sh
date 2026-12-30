#!/usr/bin/env bash
set -euo pipefail

# Pause or destroy the isolated Cloud Support Portal stack (demo/infra/terraform/live/support-portal).
# Never touches infra/terraform/live/runtime, infra/terraform/live/build, or the Spanner instance.
# Never drops the Spanner database unless --drop-database is explicitly passed with --destroy.

usage() {
  cat <<'EOF'
Usage: ./demo/infra/portal-teardown.sh (--pause | --destroy) [OPTIONS]

Actions (exactly one required):
  --pause          Pause Cloud Scheduler jobs, set intake_enabled=false,
                   and pause the Cloud Tasks queue.
  --destroy        Destroy all Terraform-managed resources in demo/infra/terraform/live/support-portal.

Options:
  --drop-database  With --destroy only: also drop the owned Spanner database after verifying
                   portal.Meta owner='support-portal'.
  --yes, -y        Skip interactive confirmation prompt for --destroy.
  -h, --help       Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_SPANNER_INSTANCE  Spanner instance ID (optional if stored in Terraform outputs)
  RETCON_PORTAL_DATABASE   Spanner database ID (default: Terraform output or support-portal)
  RETCON_PORTAL_PREFIX     Terraform name_prefix (default: portal)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_TFSTATE_BUCKET    GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_TFSTATE_PREFIX    GCS backend prefix (default: retcon/support-portal; non-default requires
                           non-default RETCON_PORTAL_PREFIX and RETCON_PORTAL_DATABASE and uses
                           a root-scoped TF_DATA_DIR)
  RETCON_DEPLOY_STATE_DIR  Override local deploy-state directory (default: <repo>/.retcon/deploy-state)
EOF
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
source "${REPO_ROOT}/infra/deploy-common.sh"

ACTION=""
DROP_DATABASE=false
ASSUME_YES=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pause)
      if [[ -n "${ACTION}" ]]; then
        echo "Error: specify only one of --pause or --destroy." >&2
        exit 2
      fi
      ACTION="pause"
      shift
      ;;
    --destroy)
      if [[ -n "${ACTION}" ]]; then
        echo "Error: specify only one of --pause or --destroy." >&2
        exit 2
      fi
      ACTION="destroy"
      shift
      ;;
    --drop-database)
      DROP_DATABASE=true
      shift
      ;;
    --yes|-y)
      ASSUME_YES=true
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

if [[ -z "${ACTION}" ]]; then
  echo "Error: either --pause or --destroy is required." >&2
  usage >&2
  exit 2
fi

if [[ "${ACTION}" == "pause" && "${DROP_DATABASE}" == true ]]; then
  echo "Error: --drop-database may only be used with --destroy." >&2
  exit 2
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
NAME_PREFIX="${RETCON_PORTAL_PREFIX:-portal}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
DEFAULT_PORTAL_PREFIX="retcon/support-portal"
PORTAL_PREFIX="${RETCON_TFSTATE_PREFIX-${DEFAULT_PORTAL_PREFIX}}"
PORTAL_DIR="${SCRIPT_DIR}/terraform/live/support-portal"

deploy_validate_state_prefix "${PORTAL_PREFIX}" "RETCON_TFSTATE_PREFIX" "retcon/runtime"
ISOLATED_STATE=false
if [[ "${PORTAL_PREFIX}" != "${DEFAULT_PORTAL_PREFIX}" ]]; then
  ISOLATED_STATE=true
  if [[ ! "${NAME_PREFIX}" =~ ^[a-z][a-z0-9-]{1,14}$ || "${NAME_PREFIX}" == "portal" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') requires an explicit non-default RETCON_PORTAL_PREFIX matching ^[a-z][a-z0-9-]{1,14}$ (got '${NAME_PREFIX}')." >&2
    exit 2
  fi
  if [[ -n "${RETCON_PORTAL_DATABASE:-}" && "${RETCON_PORTAL_DATABASE}" == "support-portal" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') must not target default database 'support-portal'." >&2
    exit 2
  fi
  PORTAL_TF_DATA_DIR="$(deploy_tf_data_dir "$(deploy_state_dir)" "support-portal" "${PORTAL_PREFIX}" "${TFSTATE_BUCKET}")"
  export TF_DATA_DIR="${PORTAL_TF_DATA_DIR}"
fi

export CLOUDSDK_CORE_PROJECT="${PROJECT}"

init_portal() {
  if [[ -n "${TF_DATA_DIR:-}" ]]; then
    mkdir -p "${TF_DATA_DIR}"
  fi
  terraform -chdir="${PORTAL_DIR}" init -reconfigure -input=false \
    -backend-config="bucket=${TFSTATE_BUCKET}" \
    -backend-config="prefix=${PORTAL_PREFIX}"
}

read_output() {
  local out_json="$1"
  local key="$2"
  python3 - "${out_json}" "${key}" <<'PY'
import json, sys
val = json.loads(sys.argv[1]).get(sys.argv[2], {}).get("value")
print("" if val is None else val)
PY
}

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

init_portal
OUT_JSON="$(terraform -chdir="${PORTAL_DIR}" output -json 2>/dev/null || echo '{}')"

INSTANCE="${RETCON_SPANNER_INSTANCE:-$(read_output "${OUT_JSON}" spanner_instance)}"
DATABASE="${RETCON_PORTAL_DATABASE:-$(read_output "${OUT_JSON}" spanner_database)}"
DATABASE="${DATABASE:-support-portal}"
if [[ "${ISOLATED_STATE}" == true && "${DATABASE}" == "support-portal" ]]; then
  echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') resolved to default database 'support-portal'; set RETCON_PORTAL_DATABASE explicitly." >&2
  exit 2
fi
QUEUE_NAME="$(read_output "${OUT_JSON}" queue_name)"
QUEUE_NAME="${QUEUE_NAME:-${NAME_PREFIX}-work}"

export TF_VAR_project_id="${PROJECT}"
export TF_VAR_region="${REGION}"
export TF_VAR_name_prefix="${NAME_PREFIX}"
export TF_VAR_spanner_database="${DATABASE}"

if [[ "${ACTION}" == "pause" ]]; then
  if [[ -z "${INSTANCE}" ]]; then
    echo "Error: set RETCON_SPANNER_INSTANCE (not found in Terraform outputs)." >&2
    exit 1
  fi
  export TF_VAR_spanner_instance="${INSTANCE}"
  if [[ -z "${TF_VAR_work_queue_name:-}" && -n "${QUEUE_NAME:-}" && "${QUEUE_NAME}" != "${NAME_PREFIX}-work" ]]; then
    export TF_VAR_work_queue_name="${QUEUE_NAME}"
  fi

  export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-$(read_output "${OUT_JSON}" controlplane_image)}"
  export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-$(read_output "${OUT_JSON}" dashboard_image)}"
  export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-$(read_output "${OUT_JSON}" mcp_image)}"
  export TF_VAR_portal_backend_image="${PORTAL_BACKEND_IMAGE:-$(read_output "${OUT_JSON}" portal_backend_image)}"
  export TF_VAR_portal_web_image="${PORTAL_WEB_IMAGE:-$(read_output "${OUT_JSON}" portal_web_image)}"

  if [[ -z "${TF_VAR_controlplane_image}" || -z "${TF_VAR_dashboard_image}" || -z "${TF_VAR_mcp_image}" || -z "${TF_VAR_portal_backend_image}" || -z "${TF_VAR_portal_web_image}" ]]; then
    echo "Error: could not read all 5 deployed image digests from Terraform outputs." >&2
    exit 1
  fi

  INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
  if [[ -n "${PORTAL_STAFF_USERS:-${INVOKER_EMAIL}}" ]]; then
    export TF_VAR_staff_iap_members="$(json_principals_from_csv "${PORTAL_STAFF_USERS:-${INVOKER_EMAIL}}")"
  fi
  if [[ -n "${PORTAL_OPERATOR_USERS:-}" ]]; then
    export TF_VAR_operator_iap_members="$(json_principals_from_csv "${PORTAL_OPERATOR_USERS}")"
  fi
  if [[ -n "${PORTAL_SUPERVISOR_EMAILS:-${INVOKER_EMAIL}}" ]]; then
    export TF_VAR_supervisor_emails="$(json_emails_from_csv "${PORTAL_SUPERVISOR_EMAILS:-${INVOKER_EMAIL}}")"
  fi
  if [[ -n "${INVOKER_EMAIL}" ]]; then
    export TF_VAR_extra_invokers="$(json_principals_from_csv "${INVOKER_EMAIL}")"
  fi
  if [[ -n "${PORTAL_ENABLE_IAP:-}" ]]; then
    export TF_VAR_enable_iap="${PORTAL_ENABLE_IAP}"
  fi
  if [[ -n "${PORTAL_SEED_INVOKERS+x}" ]]; then
    export TF_VAR_seed_invokers="$(json_principals_from_csv "${PORTAL_SEED_INVOKERS}")"
  fi
  if [[ -n "${PORTAL_ALLOW_WEB_IMPERSONATION:-}" ]]; then
    deploy_validate_bool "${PORTAL_ALLOW_WEB_IMPERSONATION}" "PORTAL_ALLOW_WEB_IMPERSONATION"
    export TF_VAR_allow_web_impersonation="${PORTAL_ALLOW_WEB_IMPERSONATION}"
  fi

  # Preserve the deployed Terraform-managed MCP catalog revision so pausing/resuming
  # never resets RETCON_MCP_CATALOG_REVISION or triggers an unrelated MCP restart.
  MCP_CATALOG_REVISION="$(read_output "${OUT_JSON}" mcp_catalog_revision)"
  export TF_VAR_mcp_catalog_revision="${MCP_CATALOG_REVISION}"

  export TF_VAR_schedules_paused=true
  export TF_VAR_intake_enabled=false

  echo "Pausing Cloud Support Portal (schedules_paused=true, intake_enabled=false)..."
  terraform -chdir="${PORTAL_DIR}" apply -auto-approve -input=false

  echo "Pausing Cloud Tasks queue '${QUEUE_NAME}'..."
  gcloud tasks queues pause "${QUEUE_NAME}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --quiet

  echo "Paused. Re-run ./demo/infra/portal-deploy.sh to resume."
  exit 0
fi

# --destroy
echo "About to destroy isolated Cloud Support Portal resources in project '${PROJECT}' (${REGION}):"
echo "  - Terraform root: demo/infra/terraform/live/support-portal (prefix '${NAME_PREFIX}')"
echo "  - Untouched:      infra/terraform/live/runtime, infra/terraform/live/build, gs://${TFSTATE_BUCKET}"
if [[ "${DROP_DATABASE}" == true ]]; then
  if [[ -z "${INSTANCE}" ]]; then
    echo "Error: set RETCON_SPANNER_INSTANCE when passing --drop-database." >&2
    exit 1
  fi
  echo "  - Spanner DB:     ${INSTANCE}/${DATABASE} (--drop-database, verified owner=support-portal)"
else
  echo "  - Spanner DB:     kept intact (pass --drop-database to drop)"
fi

if [[ "${ASSUME_YES}" != true ]]; then
  read -r -p "Type 'yes' to confirm portal destroy: " reply
  if [[ "${reply}" != "yes" ]]; then
    echo "Destroy aborted."
    exit 1
  fi
fi

export TF_VAR_spanner_instance="${INSTANCE:-placeholder}"
export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-placeholder}"
export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-placeholder}"
export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-placeholder}"
export TF_VAR_portal_backend_image="${PORTAL_BACKEND_IMAGE:-placeholder}"
export TF_VAR_portal_web_image="${PORTAL_WEB_IMAGE:-placeholder}"

echo "[1/2] Destroying Terraform root (demo/infra/terraform/live/support-portal)..."
terraform -chdir="${PORTAL_DIR}" destroy -auto-approve -input=false

echo "[2/2] Processing optional Spanner database drop..."
if [[ "${DROP_DATABASE}" == true ]]; then
  if gcloud spanner databases describe "${DATABASE}" \
    --instance="${INSTANCE}" \
    --project="${PROJECT}" \
    --quiet >/dev/null 2>&1; then
    OWNER="$(gcloud spanner databases execute-sql "${DATABASE}" \
      --instance="${INSTANCE}" \
      --project="${PROJECT}" \
      --sql="SELECT Value FROM portal.Meta WHERE Key = 'owner'" \
      --format=json 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); rows=d.get("rows") or []; print((rows[0][0] if rows else "").strip())' || true)"
    if [[ "${OWNER}" != "support-portal" ]]; then
      echo "Error: refusing to drop '${INSTANCE}/${DATABASE}' because portal.Meta owner='${OWNER}' (expected 'support-portal')." >&2
      exit 1
    fi
    (
      cd "${REPO_ROOT}/controlplane"
      RETCON_SPANNER_PROJECT="${PROJECT}" \
      RETCON_SPANNER_INSTANCE="${INSTANCE}" \
      RETCON_DATABASE="${DATABASE}" \
        go run ./cmd/migrate drop
    )
  else
    echo "Database '${INSTANCE}/${DATABASE}' does not exist; nothing to drop."
  fi
else
  echo "Leaving Spanner database intact (pass --drop-database to drop)."
fi

echo "Portal destroy complete."
