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
  --plan-only      Read-only preview of --pause or --destroy without modifying
                   resources, pausing queues, dropping databases, or mutating ownership records.
  --drop-database  With --destroy only: also drop the owned Spanner database after verifying
                   ownership (isolated mode) and portal.Meta owner='support-portal'.
  --yes, -y        Skip interactive confirmation prompt for --destroy.
  -h, --help       Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_SPANNER_INSTANCE  Spanner instance ID (required for isolated mode; optional otherwise if stored in Terraform outputs)
  RETCON_PORTAL_DATABASE   Spanner database ID (required non-default for isolated mode; default: Terraform output or support-portal)
  RETCON_PORTAL_PREFIX     Terraform name_prefix (default: portal; non-default required for isolated state)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_TFSTATE_BUCKET    GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_TFSTATE_PREFIX    GCS backend prefix (default: retcon/support-portal; non-default requires
                           non-default RETCON_PORTAL_PREFIX, explicit RETCON_SPANNER_INSTANCE and
                           RETCON_PORTAL_DATABASE, uses a root-scoped TF_DATA_DIR, requires a
                           matching ownership record, and uses saved plans)
  RETCON_DEPLOY_STATE_DIR  Override local deploy-state directory (default: <repo>/.retcon/deploy-state)
  RETCON_OWNERSHIP_FILE    Override private ownership record path for isolated state (resolved relative to caller cwd)
EOF
}

CALLER_PWD="$(pwd)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
source "${REPO_ROOT}/infra/deploy-common.sh"

portal_extras_json() {
  python3 - "$1" <<'PY'
import json, sys
q = sys.argv[1]
print(json.dumps({"queue_name": q} if q else {}, sort_keys=True, separators=(",", ":")))
PY
}

read_output_file() {
  python3 - "$1" "$2" <<'PY'
import json, sys
val = json.load(open(sys.argv[1], encoding="utf-8")).get(sys.argv[2], {}).get("value")
print("" if val is None else val)
PY
}

ACTION=""
DROP_DATABASE=false
ASSUME_YES=false
PLAN_ONLY=false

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
    --plan-only)
      PLAN_ONLY=true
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

# Capture caller-supplied overrides before exporting wrapper-managed TF_VAR_* vars.
CALLER_TF_PROJECT_SET=$([[ -n "${TF_VAR_project_id+x}" ]] && echo true || echo false)
CALLER_TF_PROJECT="${TF_VAR_project_id:-}"
CALLER_TF_REGION_SET=$([[ -n "${TF_VAR_region+x}" ]] && echo true || echo false)
CALLER_TF_REGION="${TF_VAR_region:-}"
CALLER_TF_PREFIX_SET=$([[ -n "${TF_VAR_name_prefix+x}" ]] && echo true || echo false)
CALLER_TF_PREFIX="${TF_VAR_name_prefix:-}"
CALLER_TF_INSTANCE_SET=$([[ -n "${TF_VAR_spanner_instance+x}" ]] && echo true || echo false)
CALLER_TF_INSTANCE="${TF_VAR_spanner_instance:-}"
CALLER_TF_DATABASE_SET=$([[ -n "${TF_VAR_spanner_database+x}" ]] && echo true || echo false)
CALLER_TF_DATABASE="${TF_VAR_spanner_database:-}"
CALLER_TF_QUEUE_SET=$([[ -n "${TF_VAR_work_queue_name+x}" ]] && echo true || echo false)
CALLER_TF_QUEUE="${TF_VAR_work_queue_name:-}"

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
NAME_PREFIX="${RETCON_PORTAL_PREFIX:-portal}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
DEFAULT_PORTAL_PREFIX="retcon/support-portal"
PORTAL_PREFIX="${RETCON_TFSTATE_PREFIX-${DEFAULT_PORTAL_PREFIX}}"
STATE_DIR="$(deploy_resolve_path "${CALLER_PWD}" "$(deploy_state_dir)")"
OWNERSHIP_FILE=""
if [[ -n "${RETCON_OWNERSHIP_FILE:-}" ]]; then
  OWNERSHIP_FILE="$(deploy_resolve_path "${CALLER_PWD}" "${RETCON_OWNERSHIP_FILE}")"
fi
PORTAL_DIR="${SCRIPT_DIR}/terraform/live/support-portal"

deploy_validate_state_prefix "${PORTAL_PREFIX}" "RETCON_TFSTATE_PREFIX" "retcon/runtime"
ISOLATED_STATE=false
if [[ "${PORTAL_PREFIX}" != "${DEFAULT_PORTAL_PREFIX}" ]]; then
  ISOLATED_STATE=true
  deploy_validate_state_prefix "${PORTAL_PREFIX}" "RETCON_TFSTATE_PREFIX" "${DEFAULT_PORTAL_PREFIX}"
  if [[ ! "${NAME_PREFIX}" =~ ^[a-z][a-z0-9-]{1,14}$ || "${NAME_PREFIX}" == "portal" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') requires an explicit non-default RETCON_PORTAL_PREFIX matching ^[a-z][a-z0-9-]{1,14}$ (got '${NAME_PREFIX}')." >&2
    exit 2
  fi
  if [[ -z "${RETCON_SPANNER_INSTANCE:-}" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') requires an explicit RETCON_SPANNER_INSTANCE." >&2
    exit 2
  fi
  if [[ -z "${RETCON_PORTAL_DATABASE:-}" || ! "${RETCON_PORTAL_DATABASE}" =~ ^[a-z][a-z0-9-]{0,28}[a-z0-9]$ || "${RETCON_PORTAL_DATABASE}" == "support-portal" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') requires an explicit non-default RETCON_PORTAL_DATABASE matching ^[a-z][a-z0-9-]{0,28}[a-z0-9]$ (got '${RETCON_PORTAL_DATABASE:-}')." >&2
    exit 2
  fi
  deploy_check_tf_var_conflict "project_id" "${CALLER_TF_PROJECT_SET}" "${CALLER_TF_PROJECT}" "${PROJECT}"
  deploy_check_tf_var_conflict "region" "${CALLER_TF_REGION_SET}" "${CALLER_TF_REGION}" "${REGION}"
  deploy_check_tf_var_conflict "name_prefix" "${CALLER_TF_PREFIX_SET}" "${CALLER_TF_PREFIX}" "${NAME_PREFIX}"
  deploy_check_tf_var_conflict "spanner_instance" "${CALLER_TF_INSTANCE_SET}" "${CALLER_TF_INSTANCE}" "${RETCON_SPANNER_INSTANCE}"
  deploy_check_tf_var_conflict "spanner_database" "${CALLER_TF_DATABASE_SET}" "${CALLER_TF_DATABASE}" "${RETCON_PORTAL_DATABASE}"
  PORTAL_TF_DATA_DIR="$(deploy_tf_data_dir "${STATE_DIR}" "support-portal" "${PORTAL_PREFIX}" "${TFSTATE_BUCKET}")"
  export TF_DATA_DIR="${PORTAL_TF_DATA_DIR}"
fi

export CLOUDSDK_CORE_PROJECT="${PROJECT}"

deploy_init_tmp
trap deploy_cleanup EXIT

ALLOW_MISSING_ARGS=()
[[ "${PLAN_ONLY}" == true ]] && ALLOW_MISSING_ARGS=(--allow-missing)

OWNERSHIP_EXISTS=false
OWNERSHIP_STATUS=""
OWNERSHIP_PATH=""
OWNERSHIP_LOC_ARGS=()
OWNERSHIP_BASE_ARGS=()
PRE_OWNERSHIP_EXTRAS_JSON="{}"
PRE_OWNERSHIP_PARTIAL_ARGS=()
TARGET_DB_ARGS=()
if [[ "${ISOLATED_STATE}" == true ]]; then
  PORTAL_DATABASES_JSON="$(python3 - "${PROJECT}" "${RETCON_SPANNER_INSTANCE}" "${RETCON_PORTAL_DATABASE}" <<'PY'
import json, sys
print(json.dumps([{"id": sys.argv[3], "project": sys.argv[1], "instance": sys.argv[2], "database": sys.argv[3]}], sort_keys=True, separators=(",", ":")))
PY
)"
  OWNERSHIP_LOC_ARGS=(
    --stack support-portal
    --bucket "${TFSTATE_BUCKET}"
    --state-prefix "${PORTAL_PREFIX}"
    --state-dir "${STATE_DIR}"
  )
  [[ -n "${OWNERSHIP_FILE}" ]] && OWNERSHIP_LOC_ARGS+=(--ownership-file "${OWNERSHIP_FILE}")
  OWNERSHIP_BASE_ARGS=(
    "${OWNERSHIP_LOC_ARGS[@]}"
    --project "${PROJECT}"
    --instance "${RETCON_SPANNER_INSTANCE}"
    --region "${REGION}"
    --root "demo/infra/terraform/live/support-portal"
    --name-prefix "${NAME_PREFIX}"
    --databases-json "${PORTAL_DATABASES_JSON}"
    --forbid-prefix "retcon/build"
    --forbid-prefix "retcon/runtime"
    --forbid-prefix "${DEFAULT_PORTAL_PREFIX}"
    --forbid-name-prefix "portal"
    --forbid-database "support-portal"
  )
  if [[ "${CALLER_TF_QUEUE_SET}" == true ]]; then
    PRE_OWNERSHIP_EXTRAS_JSON="$(portal_extras_json "${CALLER_TF_QUEUE:-${NAME_PREFIX}-work}")"
  else
    PRE_OWNERSHIP_PARTIAL_ARGS=(--allow-partial-extras)
  fi
  if [[ "${DROP_DATABASE}" == true ]]; then
    TARGET_DB_ARGS=(--target-database "${PROJECT}/${RETCON_SPANNER_INSTANCE}/${RETCON_PORTAL_DATABASE}")
  fi
  EXPECT_STATUS="active"
  [[ "${ACTION}" == "destroy" ]] && EXPECT_STATUS="active,destroying"
  deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
    --extras-json "${PRE_OWNERSHIP_EXTRAS_JSON}" "${PRE_OWNERSHIP_PARTIAL_ARGS[@]}" \
    --expect-status "${EXPECT_STATUS}" "${TARGET_DB_ARGS[@]}" "${ALLOW_MISSING_ARGS[@]}" --kv
fi

init_portal() {
  deploy_tf_init "${PORTAL_DIR}" "${TFSTATE_BUCKET}" "${PORTAL_PREFIX}"
}

init_portal
OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-td-out.XXXXXX")"
deploy_tf_read_outputs_file "${PORTAL_DIR}" "${OUT_FILE}"

OUT_INSTANCE="$(read_output_file "${OUT_FILE}" spanner_instance)"
OUT_DATABASE="$(read_output_file "${OUT_FILE}" spanner_database)"
EXISTING_QUEUE="$(read_output_file "${OUT_FILE}" queue_name)"

INSTANCE="${RETCON_SPANNER_INSTANCE:-${OUT_INSTANCE}}"
DATABASE="${RETCON_PORTAL_DATABASE:-${OUT_DATABASE}}"
DATABASE="${DATABASE:-support-portal}"
if [[ "${ISOLATED_STATE}" == true && "${DATABASE}" == "support-portal" ]]; then
  echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') resolved to default database 'support-portal'; set RETCON_PORTAL_DATABASE explicitly." >&2
  exit 2
fi
if [[ "${ISOLATED_STATE}" == true ]]; then
  if [[ "${CALLER_TF_QUEUE_SET}" == true && -n "${EXISTING_QUEUE}" ]]; then
    deploy_check_tf_var_conflict "work_queue_name" true "${CALLER_TF_QUEUE:-${NAME_PREFIX}-work}" "${EXISTING_QUEUE}"
  fi
  EXPECT_STATUS="active"
  [[ "${ACTION}" == "destroy" ]] && EXPECT_STATUS="active,destroying"
  if [[ "${CALLER_TF_QUEUE_SET}" == true || -n "${EXISTING_QUEUE}" ]]; then
    POST_QUEUE="${CALLER_TF_QUEUE:-${EXISTING_QUEUE:-${NAME_PREFIX}-work}}"
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "$(portal_extras_json "${POST_QUEUE}")" \
      --expect-status "${EXPECT_STATUS}" --outputs-file "${OUT_FILE}" \
      "${TARGET_DB_ARGS[@]}" "${ALLOW_MISSING_ARGS[@]}" --kv
  elif [[ "${ACTION}" == "destroy" ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "{}" --allow-partial-extras \
      --expect-status "${EXPECT_STATUS}" --outputs-file "${OUT_FILE}" \
      "${TARGET_DB_ARGS[@]}" "${ALLOW_MISSING_ARGS[@]}" --kv
  else
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "$(portal_extras_json "${NAME_PREFIX}-work")" \
      --expect-status "${EXPECT_STATUS}" --outputs-file "${OUT_FILE}" \
      "${TARGET_DB_ARGS[@]}" "${ALLOW_MISSING_ARGS[@]}" --kv
  fi
fi

QUEUE_NAME="${EXISTING_QUEUE:-${NAME_PREFIX}-work}"
if [[ "${CALLER_TF_QUEUE_SET}" == true && -n "${CALLER_TF_QUEUE}" ]]; then
  QUEUE_NAME="${CALLER_TF_QUEUE}"
fi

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

  export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-$(read_output_file "${OUT_FILE}" controlplane_image)}"
  export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-$(read_output_file "${OUT_FILE}" dashboard_image)}"
  export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-$(read_output_file "${OUT_FILE}" mcp_image)}"
  export TF_VAR_portal_backend_image="${PORTAL_BACKEND_IMAGE:-$(read_output_file "${OUT_FILE}" portal_backend_image)}"
  export TF_VAR_portal_web_image="${PORTAL_WEB_IMAGE:-$(read_output_file "${OUT_FILE}" portal_web_image)}"

  if [[ -z "${TF_VAR_controlplane_image}" || -z "${TF_VAR_dashboard_image}" || -z "${TF_VAR_mcp_image}" || -z "${TF_VAR_portal_backend_image}" || -z "${TF_VAR_portal_web_image}" ]]; then
    echo "Error: could not read all 5 deployed image digests from Terraform outputs." >&2
    exit 1
  fi

  INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
  [[ "${INVOKER_EMAIL}" == "(unset)" ]] && INVOKER_EMAIL=""
  if [[ -n "${PORTAL_STAFF_USERS:-${INVOKER_EMAIL}}" ]]; then
    export TF_VAR_staff_iap_members="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${PORTAL_STAFF_USERS:-${INVOKER_EMAIL}}")"
  fi
  if [[ -n "${PORTAL_OPERATOR_USERS:-}" ]]; then
    export TF_VAR_operator_iap_members="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${PORTAL_OPERATOR_USERS}")"
  fi
  if [[ -n "${PORTAL_SUPERVISOR_EMAILS:-${INVOKER_EMAIL}}" ]]; then
    export TF_VAR_supervisor_emails="$(python3 "${DEPLOY_PLAN_PY}" emails-from-csv "${PORTAL_SUPERVISOR_EMAILS:-${INVOKER_EMAIL}}")"
  fi
  if [[ -n "${INVOKER_EMAIL}" ]]; then
    export TF_VAR_extra_invokers="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${INVOKER_EMAIL}")"
  fi
  if [[ -n "${PORTAL_ENABLE_IAP:-}" ]]; then
    export TF_VAR_enable_iap="${PORTAL_ENABLE_IAP}"
  fi
  if [[ -n "${PORTAL_SEED_INVOKERS+x}" ]]; then
    export TF_VAR_seed_invokers="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${PORTAL_SEED_INVOKERS}")"
  fi
  if [[ -n "${PORTAL_ALLOW_WEB_IMPERSONATION:-}" ]]; then
    deploy_validate_bool "${PORTAL_ALLOW_WEB_IMPERSONATION}" "PORTAL_ALLOW_WEB_IMPERSONATION"
    export TF_VAR_allow_web_impersonation="${PORTAL_ALLOW_WEB_IMPERSONATION}"
  fi

  # Preserve the deployed Terraform-managed MCP catalog revision so pausing/resuming
  # never resets RETCON_MCP_CATALOG_REVISION or triggers an unrelated MCP restart.
  MCP_CATALOG_REVISION="$(read_output_file "${OUT_FILE}" mcp_catalog_revision)"
  export TF_VAR_mcp_catalog_revision="${MCP_CATALOG_REVISION}"

  export TF_VAR_schedules_paused=true
  export TF_VAR_intake_enabled=false

  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_tf_plan_capture "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal"
    if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
      OWN_PLAN_ERR=""
      if ! OWN_PLAN_ERR="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
        --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode pause \
        --allow-update-type google_cloud_scheduler_job \
        --allow-update-address google_cloud_run_v2_service.controller \
        "${ALLOW_MISSING_ARGS[@]}" 2>&1 >/dev/null)"; then
        rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
        echo "Error: saved pause plan for demo/infra/terraform/live/support-portal failed ownership verification:" >&2
        printf '%s\n' "${OWN_PLAN_ERR}" >&2
        exit 1
      fi
    fi
    if [[ "${PLAN_ONLY}" == true ]]; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      if [[ "${OWNERSHIP_EXISTS}" == true ]]; then
        echo "  ownership: verified (status=${OWNERSHIP_STATUS}, path=${OWNERSHIP_PATH})"
      else
        echo "  ownership: none (preview only; a matching ownership record is required to pause)"
      fi
      if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
        echo "Preview (demo/infra/terraform/live/support-portal --pause): pause changes planned (not applied; queue '${QUEUE_NAME}' not paused)."
      else
        echo "Preview (demo/infra/terraform/live/support-portal --pause): no infrastructure changes (queue '${QUEUE_NAME}' not paused)."
      fi
      exit 0
    fi
    echo "Pausing Cloud Support Portal (schedules_paused=true, intake_enabled=false)..."
    if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
      deploy_tf_apply_saved "${PORTAL_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
    else
      echo "No Terraform changes for demo/infra/terraform/live/support-portal pause; skipping apply."
    fi
  elif [[ "${PLAN_ONLY}" == true ]]; then
    deploy_tf_plan_preview "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal"
    echo "Preview: Cloud Tasks queue '${QUEUE_NAME}' would be paused (not paused)."
    exit 0
  else
    echo "Pausing Cloud Support Portal (schedules_paused=true, intake_enabled=false)..."
    terraform -chdir="${PORTAL_DIR}" apply -auto-approve -input=false
  fi

  echo "Pausing Cloud Tasks queue '${QUEUE_NAME}'..."
  gcloud tasks queues pause "${QUEUE_NAME}" \
    --location="${REGION}" \
    --project="${PROJECT}" \
    --quiet

  echo "Paused. Re-run ./demo/infra/portal-deploy.sh to resume."
  exit 0
fi

# --destroy
if [[ "${DROP_DATABASE}" == true && -z "${INSTANCE}" ]]; then
  echo "Error: set RETCON_SPANNER_INSTANCE when passing --drop-database." >&2
  exit 1
fi

export TF_VAR_spanner_instance="${INSTANCE:-placeholder}"
export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-$(read_output_file "${OUT_FILE}" controlplane_image)}"
export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-$(read_output_file "${OUT_FILE}" dashboard_image)}"
export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-$(read_output_file "${OUT_FILE}" mcp_image)}"
export TF_VAR_portal_backend_image="${PORTAL_BACKEND_IMAGE:-$(read_output_file "${OUT_FILE}" portal_backend_image)}"
export TF_VAR_portal_web_image="${PORTAL_WEB_IMAGE:-$(read_output_file "${OUT_FILE}" portal_web_image)}"
: "${TF_VAR_controlplane_image:=placeholder}"
: "${TF_VAR_dashboard_image:=placeholder}"
: "${TF_VAR_mcp_image:=placeholder}"
: "${TF_VAR_portal_backend_image:=placeholder}"
: "${TF_VAR_portal_web_image:=placeholder}"
if [[ -z "${TF_VAR_work_queue_name:-}" && -n "${EXISTING_QUEUE:-}" && "${EXISTING_QUEUE}" != "${NAME_PREFIX}-work" ]]; then
  export TF_VAR_work_queue_name="${EXISTING_QUEUE}"
fi

if [[ "${ISOLATED_STATE}" == true ]]; then
  deploy_tf_plan_capture "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal" -destroy
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
    OWN_PLAN_ERR=""
    if ! OWN_PLAN_ERR="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
      --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode destroy "${ALLOW_MISSING_ARGS[@]}" 2>&1 >/dev/null)"; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      echo "Error: saved destroy plan for demo/infra/terraform/live/support-portal failed ownership verification:" >&2
      printf '%s\n' "${OWN_PLAN_ERR}" >&2
      exit 1
    fi
  fi
  if [[ "${PLAN_ONLY}" == true ]]; then
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    if [[ "${OWNERSHIP_EXISTS}" == true ]]; then
      echo "  ownership: verified (status=${OWNERSHIP_STATUS}, path=${OWNERSHIP_PATH})"
    else
      echo "  ownership: none (preview only; a matching ownership record is required to destroy)"
    fi
    if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
      echo "Preview (demo/infra/terraform/live/support-portal --destroy): destroy plan validated (not applied)."
    else
      echo "Preview (demo/infra/terraform/live/support-portal --destroy): no infrastructure changes."
    fi
    if [[ "${DROP_DATABASE}" == true ]]; then
      echo "Preview: Spanner database '${INSTANCE}/${DATABASE}' would be dropped after owner verification (not dropped)."
    fi
    exit 0
  fi
elif [[ "${PLAN_ONLY}" == true ]]; then
  deploy_tf_plan_preview "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal" -destroy
  if [[ "${DROP_DATABASE}" == true ]]; then
    echo "Preview: Spanner database '${INSTANCE}/${DATABASE}' would be dropped after owner verification (not dropped)."
  fi
  exit 0
fi

echo "About to destroy isolated Cloud Support Portal resources in project '${PROJECT}' (${REGION}):"
echo "  - Terraform root: demo/infra/terraform/live/support-portal (prefix '${NAME_PREFIX}', state '${PORTAL_PREFIX}')"
echo "  - Untouched:      infra/terraform/live/runtime, infra/terraform/live/build, gs://${TFSTATE_BUCKET}"
if [[ "${DROP_DATABASE}" == true ]]; then
  echo "  - Spanner DB:     ${INSTANCE}/${DATABASE} (--drop-database, verified owner=support-portal)"
else
  echo "  - Spanner DB:     kept intact (pass --drop-database to drop)"
fi

if [[ "${ASSUME_YES}" != true ]]; then
  read -r -p "Type 'yes' to confirm portal destroy: " reply
  if [[ "${reply}" != "yes" ]]; then
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    echo "Destroy aborted."
    exit 1
  fi
fi

if [[ "${ISOLATED_STATE}" == true ]]; then
  echo "[1/2] Applying saved destroy plan for demo/infra/terraform/live/support-portal..."
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
    if [[ "${OWNERSHIP_STATUS}" == "active" ]]; then
      deploy_load_py ownership transition "${OWNERSHIP_LOC_ARGS[@]}" --to destroying --kv
    fi
    deploy_tf_apply_saved "${PORTAL_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
  else
    echo "No Terraform changes for demo/infra/terraform/live/support-portal destroy; skipping apply."
  fi
else
  echo "[1/2] Destroying Terraform root (demo/infra/terraform/live/support-portal)..."
  terraform -chdir="${PORTAL_DIR}" destroy -auto-approve -input=false
fi

echo "[2/2] Processing optional Spanner database drop..."
if [[ "${DROP_DATABASE}" == true ]]; then
  if [[ "${ISOLATED_STATE}" == true && "${DATABASE}" == "support-portal" ]]; then
    echo "Error: refusing to drop default database 'support-portal' in isolated mode." >&2
    exit 2
  fi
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
    if [[ "${ISOLATED_STATE}" == true && "${OWNERSHIP_STATUS}" == "active" ]]; then
      deploy_load_py ownership transition "${OWNERSHIP_LOC_ARGS[@]}" --to destroying --kv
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

if [[ "${ISOLATED_STATE}" == true ]]; then
  echo "Note: ownership record kept at ${OWNERSHIP_PATH} (status=${OWNERSHIP_STATUS}) until released via 'python3 infra/deploy_plan.py ownership release'."
fi
echo "Portal destroy complete."
