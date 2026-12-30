#!/usr/bin/env bash
set -euo pipefail

# Pause or tear down Retcon cloud resources managed by Terraform (D27).
# Never deletes the Cloud Spanner instance (use infra/spanner-delete.sh explicitly for that)
# and never drops Spanner databases unless --delete-database is passed.

usage() {
  cat <<'EOF'
Usage: ./infra/teardown.sh [OPTIONS]

Options:
  --pause            Apply schedules_paused=true to live/runtime
                     (re-run deploy.sh to resume).
  --runtime-only     Destroy only live/runtime, leaving shared live/build intact
                     (required when RETCON_TFSTATE_PREFIX is non-default).
  --plan-only        Read-only preview of pause or destroy without modifying cloud
                     resources, dropping databases, or mutating ownership records.
  --yes, -y          Skip interactive confirmation prompt for full teardown.
  --config <path>    Path to retcon.yaml (resolved relative to caller cwd; defaults
                     to ./retcon.yaml if present when using the default state prefix).
  --delete-database  Also drop the Spanner database ($RETCON_DATABASE; requires
                     RETCON_SPANNER_INSTANCE and RETCON_DATABASE).
  -h, --help         Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_NAME_PREFIX       Terraform resource prefix (default: retcon; non-default required for isolated state)
  RETCON_TFSTATE_BUCKET    GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_TFSTATE_PREFIX    GCS backend prefix (default: retcon/runtime; non-default uses root-scoped
                           TF_DATA_DIR, requires a matching ownership record, and uses saved plans)
  RETCON_DEPLOY_STATE_DIR  Override local deploy-state directory (default: <repo>/.retcon/deploy-state)
  RETCON_OWNERSHIP_FILE    Override private ownership record path for isolated state (resolved relative to caller cwd)
  RETCON_MCP_DATABASE_ID   Logical database ID for primary retcon-mcp (default: first entry in registry)
  RETCON_MCP_DATABASE_ID_B Secondary smoke DB ID (used with --pause on a smoke-fixture stack)
EOF
}

CALLER_PWD="$(pwd)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
source "${SCRIPT_DIR}/deploy-common.sh"

# Capture caller-supplied TF_VAR_* before exporting wrapper-managed values.
CALLER_TF_PROJECT_SET=$([[ -n "${TF_VAR_project_id+x}" ]] && echo true || echo false)
CALLER_TF_PROJECT="${TF_VAR_project_id:-}"
CALLER_TF_REGION_SET=$([[ -n "${TF_VAR_region+x}" ]] && echo true || echo false)
CALLER_TF_REGION="${TF_VAR_region:-}"
CALLER_TF_NAME_PREFIX_SET=$([[ -n "${TF_VAR_name_prefix+x}" ]] && echo true || echo false)
CALLER_TF_NAME_PREFIX="${TF_VAR_name_prefix:-}"
CALLER_TF_DATABASES_SET=$([[ -n "${TF_VAR_databases+x}" ]] && echo true || echo false)
CALLER_TF_DATABASES="${TF_VAR_databases:-}"
CALLER_TF_DEFAULT_DB="${TF_VAR_default_database_id:-}"
CALLER_TF_MCP_DB_SET=$([[ -n "${TF_VAR_mcp_database_id+x}" ]] && echo true || echo false)
CALLER_TF_MCP_DB="${TF_VAR_mcp_database_id:-}"
CALLER_TF_MCP_DB_B_SET=$([[ -n "${TF_VAR_mcp_database_id_b+x}" ]] && echo true || echo false)
CALLER_TF_MCP_DB_B="${TF_VAR_mcp_database_id_b:-}"
CALLER_TF_SMOKE_SET=$([[ -n "${TF_VAR_smoke_fixtures+x}" ]] && echo true || echo false)
CALLER_TF_SMOKE="${TF_VAR_smoke_fixtures:-}"
CALLER_TF_PAUSED_SET=$([[ -n "${TF_VAR_schedules_paused+x}" ]] && echo true || echo false)
CALLER_TF_PAUSED="${TF_VAR_schedules_paused:-}"

PAUSE_ONLY=false
RUNTIME_ONLY=false
PLAN_ONLY=false
ASSUME_YES=false
DELETE_DATABASE=false
CONFIG_PATH="${RETCON_CONFIG:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pause)
      PAUSE_ONLY=true
      shift
      ;;
    --runtime-only)
      RUNTIME_ONLY=true
      shift
      ;;
    --plan-only)
      PLAN_ONLY=true
      shift
      ;;
    --yes|-y)
      ASSUME_YES=true
      shift
      ;;
    --config)
      if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Error: --config requires a non-empty file path." >&2; exit 2
      fi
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

if [[ "${PAUSE_ONLY}" == true && "${DELETE_DATABASE}" == true ]]; then
  echo "Error: --delete-database cannot be combined with --pause." >&2; exit 2
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
NAME_PREFIX="${RETCON_NAME_PREFIX:-retcon}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
DEFAULT_RUNTIME_PREFIX="retcon/runtime"
RUNTIME_PREFIX="${RETCON_TFSTATE_PREFIX-${DEFAULT_RUNTIME_PREFIX}}"
STATE_DIR="$(deploy_state_dir)"
MCP_DATABASE_ID="${RETCON_MCP_DATABASE_ID:-}"
MCP_DATABASE_ID_B="${RETCON_MCP_DATABASE_ID_B:-}"
RETCON_SMOKE_SET=$([[ -n "${RETCON_SMOKE_FIXTURES+x}" ]] && echo true || echo false)
RETCON_SMOKE_VAL="${RETCON_SMOKE_FIXTURES:-}"
if [[ "${RETCON_SMOKE_SET}" == true ]]; then
  deploy_validate_bool "${RETCON_SMOKE_VAL}" "RETCON_SMOKE_FIXTURES"
fi

if [[ ! "${NAME_PREFIX}" =~ ^[a-z][a-z0-9-]{0,14}$ ]]; then
  echo "Error: RETCON_NAME_PREFIX must match ^[a-z][a-z0-9-]{0,14}$ (got '${NAME_PREFIX}')." >&2; exit 2
fi
deploy_validate_state_prefix "${RUNTIME_PREFIX}" "RETCON_TFSTATE_PREFIX"

ISOLATED_STATE=false
if [[ "${RUNTIME_PREFIX}" != "${DEFAULT_RUNTIME_PREFIX}" ]]; then
  ISOLATED_STATE=true
  if [[ "${NAME_PREFIX}" == "retcon" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${RUNTIME_PREFIX}') requires an explicit non-default RETCON_NAME_PREFIX." >&2
    exit 2
  fi
  if [[ "${PAUSE_ONLY}" != true && "${RUNTIME_ONLY}" != true ]]; then
    echo "Error: isolated teardown requires --runtime-only so shared live/build is never destroyed." >&2
    exit 2
  fi
  RUNTIME_TF_DATA_DIR="$(deploy_tf_data_dir "${STATE_DIR}" "runtime" "${RUNTIME_PREFIX}" "${TFSTATE_BUCKET}")"
  export TF_DATA_DIR="${RUNTIME_TF_DATA_DIR}"
fi

export CLOUDSDK_CORE_PROJECT="${PROJECT}"

if [[ -n "${CONFIG_PATH}" ]]; then
  CONFIG_PATH="$(deploy_resolve_path "${CALLER_PWD}" "${CONFIG_PATH}")"
  if [[ ! -f "${CONFIG_PATH}" ]]; then
    echo "Error: config file not found: ${CONFIG_PATH}" >&2; exit 1
  fi
elif [[ "${ISOLATED_STATE}" != true && -f "${REPO_ROOT}/retcon.yaml" ]]; then
  CONFIG_PATH="${REPO_ROOT}/retcon.yaml"
fi

OWNERSHIP_FILE=""
if [[ -n "${RETCON_OWNERSHIP_FILE:-}" ]]; then
  OWNERSHIP_FILE="$(deploy_resolve_path "${CALLER_PWD}" "${RETCON_OWNERSHIP_FILE}")"
fi

INSTANCE=""
DATABASE=""
if [[ "${DELETE_DATABASE}" == true ]]; then
  INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE when passing --delete-database}"
  DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE when passing --delete-database}"
fi

deploy_init_tmp
trap deploy_cleanup EXIT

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
  # Fallback from current Terraform state outputs if available (non-isolated only).
  terraform -chdir="${RUNTIME_DIR}" output -raw registry_json 2>/dev/null || echo '[{"id":"placeholder","instance":"placeholder","database":"placeholder"}]'
}

init_runtime() {
  deploy_tf_init "${RUNTIME_DIR}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
}

init_build() {
  deploy_tf_init "${BUILD_DIR}" "${TFSTATE_BUCKET}" "retcon/build"
}

export TF_VAR_project_id="${PROJECT}"
export TF_VAR_region="${REGION}"
export TF_VAR_name_prefix="${NAME_PREFIX}"
export TF_VAR_repository_id="${AR_REPO}"
export TF_VAR_source_bucket_name="${BUILD_BUCKET}"

OWNERSHIP_LOC_ARGS=()
OWNERSHIP_BASE_ARGS=()
ALLOW_MISSING_ARGS=()
[[ "${PLAN_ONLY}" == true ]] && ALLOW_MISSING_ARGS=(--allow-missing)
DATABASES_JSON=""
DATABASES_CANON=""

if [[ "${ISOLATED_STATE}" == true ]]; then
  if [[ -n "${CONFIG_PATH}" ]]; then
    REG_FILE="$(mktemp "${DEPLOY_TMP_DIR}/registry.XXXXXX")"
    if ! (cd "${REPO_ROOT}/controlplane" && go run ./cmd/retcon registry -f "${CONFIG_PATH}" > "${REG_FILE}"); then
      echo "Error: failed to resolve database registry from ${CONFIG_PATH}." >&2; exit 1
    fi
    DATABASES_JSON="$(cat "${REG_FILE}")"
    DATABASES_CANON="$(python3 "${DEPLOY_PLAN_PY}" validate-json array "retcon registry output" "${DATABASES_JSON}")"
    python3 - "${DATABASES_CANON}" "${RETCON_SPANNER_INSTANCE:-}" "${RETCON_DATABASE:-}" <<'PY'
import json, sys
dbs = json.loads(sys.argv[1])
env_inst, env_db = sys.argv[2], sys.argv[3]
if env_inst and env_inst not in {d.get("instance") for d in dbs}:
    print(f"Error: RETCON_SPANNER_INSTANCE ({env_inst!r}) does not match any database in --config.", file=sys.stderr)
    sys.exit(2)
if env_db:
    ok = any(d.get("database") == env_db and (not env_inst or d.get("instance") == env_inst) for d in dbs)
    if not ok:
        print(f"Error: RETCON_DATABASE ({env_db!r}) does not match any database entry in --config.", file=sys.stderr)
        sys.exit(2)
PY
  elif [[ -n "${RETCON_SPANNER_INSTANCE:-}" && -n "${RETCON_DATABASE:-}" ]]; then
    DATABASES_JSON="$(python3 -c 'import json,sys; print(json.dumps([{"id":sys.argv[3],"project":sys.argv[1],"instance":sys.argv[2],"database":sys.argv[3]}]))' "${PROJECT}" "${RETCON_SPANNER_INSTANCE}" "${RETCON_DATABASE}")"
    DATABASES_CANON="${DATABASES_JSON}"
  else
    echo "Error: isolated teardown requires --config <retcon.yaml> or both RETCON_SPANNER_INSTANCE and RETCON_DATABASE." >&2
    exit 2
  fi

  deploy_check_tf_var_conflict "project_id" "${CALLER_TF_PROJECT_SET}" "${CALLER_TF_PROJECT}" "${PROJECT}"
  deploy_check_tf_var_conflict "region" "${CALLER_TF_REGION_SET}" "${CALLER_TF_REGION}" "${REGION}"
  deploy_check_tf_var_conflict "name_prefix" "${CALLER_TF_NAME_PREFIX_SET}" "${CALLER_TF_NAME_PREFIX}" "${NAME_PREFIX}"
  if [[ "${CALLER_TF_DATABASES_SET}" == true ]]; then
    python3 "${DEPLOY_PLAN_PY}" compare-databases --project "${PROJECT}" "${CALLER_TF_DATABASES}" "${DATABASES_CANON}"
  fi
  deploy_check_tf_var_conflict "mcp_database_id" "${CALLER_TF_MCP_DB_SET}" "${CALLER_TF_MCP_DB}" "${MCP_DATABASE_ID}"
  deploy_check_tf_var_conflict "mcp_database_id_b" "${CALLER_TF_MCP_DB_B_SET}" "${CALLER_TF_MCP_DB_B}" "${MCP_DATABASE_ID_B}"
  if [[ "${CALLER_TF_SMOKE_SET}" == true && "${RETCON_SMOKE_SET}" == true ]]; then
    deploy_check_tf_var_conflict "smoke_fixtures" true "${CALLER_TF_SMOKE}" "${RETCON_SMOKE_VAL}"
  fi
  if [[ "${PAUSE_ONLY}" == true ]]; then
    deploy_check_tf_var_conflict "schedules_paused" "${CALLER_TF_PAUSED_SET}" "${CALLER_TF_PAUSED}" "true"
  fi

  OWNERSHIP_LOC_ARGS=(
    --stack runtime
    --bucket "${TFSTATE_BUCKET}"
    --state-prefix "${RUNTIME_PREFIX}"
    --state-dir "${STATE_DIR}"
  )
  [[ -n "${OWNERSHIP_FILE}" ]] && OWNERSHIP_LOC_ARGS+=(--ownership-file "${OWNERSHIP_FILE}")
  OWNERSHIP_BASE_ARGS=(
    "${OWNERSHIP_LOC_ARGS[@]}"
    --project "${PROJECT}"
    --instance "${RETCON_SPANNER_INSTANCE:-}"
    --region "${REGION}"
    --root "infra/terraform/live/runtime"
    --name-prefix "${NAME_PREFIX}"
    --databases-json "${DATABASES_CANON}"
    --forbid-prefix "retcon/build"
    --forbid-prefix "${DEFAULT_RUNTIME_PREFIX}"
    --forbid-name-prefix "retcon"
  )
fi

build_partial_extras_json() {
  python3 - "${DATABASES_CANON}" "${CALLER_TF_DEFAULT_DB}" "${MCP_DATABASE_ID}" "${MCP_DATABASE_ID_B}" \
    "${RETCON_SMOKE_SET}" "${RETCON_SMOKE_VAL}" "${CALLER_TF_SMOKE_SET}" "${CALLER_TF_SMOKE}" <<'PY'
import json, sys
dbs = json.loads(sys.argv[1])
ids = [d.get("id", "") for d in dbs]
default_db = sys.argv[2] or (ids[0] if ids else "")
if sys.argv[2] and default_db not in ids:
    print(f"Error: TF_VAR_default_database_id ({default_db!r}) is not in resolved registry IDs {ids!r}.", file=sys.stderr)
    sys.exit(2)
extras = {"default_database_id": default_db}
if sys.argv[3]:
    extras["mcp_database_id"] = sys.argv[3]
if sys.argv[4]:
    extras["mcp_database_id_b"] = sys.argv[4]
if sys.argv[5] == "true":
    extras["smoke_fixtures"] = sys.argv[6] == "true"
elif sys.argv[7] == "true":
    if sys.argv[8] not in ("true", "false"):
        print(f"Error: TF_VAR_smoke_fixtures must be 'true' or 'false', got {sys.argv[8]!r}.", file=sys.stderr)
        sys.exit(2)
    extras["smoke_fixtures"] = sys.argv[8] == "true"
print(json.dumps(extras, sort_keys=True, separators=(",", ":")))
PY
}

if [[ "${PAUSE_ONLY}" == true ]]; then
  if [[ "${ISOLATED_STATE}" == true ]]; then
    PARTIAL_EXTRAS_JSON="$(build_partial_extras_json)"
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "${PARTIAL_EXTRAS_JSON}" \
      --expect-status active --allow-partial-extras "${ALLOW_MISSING_ARGS[@]}" --kv
  fi

  echo "Pausing Retcon Cloud Scheduler jobs (schedules_paused=true)..."
  init_runtime

  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
  deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"
  deploy_load_py read-outputs "${OUT_FILE}" "controlplane_image,dashboard_image,mcp_image,smoke_agent_email"

  export TF_VAR_controlplane_image="${OUT_CONTROLPLANE_IMAGE}"
  export TF_VAR_dashboard_image="${OUT_DASHBOARD_IMAGE}"
  export TF_VAR_mcp_image="${OUT_MCP_IMAGE}"
  if [[ -z "${TF_VAR_controlplane_image}" || -z "${TF_VAR_dashboard_image}" || -z "${TF_VAR_mcp_image}" ]]; then
    echo "Error: could not read deployed image digests (controlplane, dashboard, mcp) from Terraform state outputs. Re-run ./infra/deploy.sh first." >&2
    exit 1
  fi
  SMOKE_FIXTURES="$( [[ -n "${OUT_SMOKE_AGENT_EMAIL}" ]] && echo true || echo false )"
  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_check_tf_var_conflict "smoke_fixtures" "${CALLER_TF_SMOKE_SET}" "${CALLER_TF_SMOKE}" "${SMOKE_FIXTURES}"
    if [[ "${RETCON_SMOKE_SET}" == true && "${RETCON_SMOKE_VAL}" != "${SMOKE_FIXTURES}" ]]; then
      echo "Error: conflicting RETCON_SMOKE_FIXTURES ('${RETCON_SMOKE_VAL}') does not match live state ('${SMOKE_FIXTURES}')." >&2
      exit 2
    fi
    PAUSE_EXTRAS_JSON="$(python3 - "${DATABASES_CANON}" "${CALLER_TF_DEFAULT_DB}" "${MCP_DATABASE_ID}" "${MCP_DATABASE_ID_B}" "${SMOKE_FIXTURES}" <<'PY'
import json, sys
dbs = json.loads(sys.argv[1])
ids = [d.get("id", "") for d in dbs]
default_db = sys.argv[2] or (ids[0] if ids else "")
smoke = sys.argv[5] == "true"
print(json.dumps({
    "default_database_id": default_db,
    "mcp_database_id": sys.argv[3] or default_db,
    "mcp_database_id_b": sys.argv[4] if smoke else "",
    "smoke_fixtures": smoke,
}, sort_keys=True, separators=(",", ":")))
PY
)"
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "${PAUSE_EXTRAS_JSON}" \
      --expect-status active --outputs-file "${OUT_FILE}" "${ALLOW_MISSING_ARGS[@]}" --kv
  fi

  export TF_VAR_smoke_fixtures="${SMOKE_FIXTURES}"
  export TF_VAR_mcp_database_id="${MCP_DATABASE_ID}"
  if [[ "${SMOKE_FIXTURES}" == true ]]; then
    export TF_VAR_mcp_database_id_b="${MCP_DATABASE_ID_B}"
  else
    export TF_VAR_mcp_database_id_b=""
  fi
  if [[ "${ISOLATED_STATE}" == true ]]; then
    export TF_VAR_databases="${DATABASES_JSON}"
  else
    export TF_VAR_databases="$(resolve_databases_json)"
  fi

  INVOKER_EMAIL="${RETCON_INVOKER_EMAIL:-$(gcloud config get-value account 2>/dev/null || true)}"
  [[ "${INVOKER_EMAIL}" == "(unset)" ]] && INVOKER_EMAIL=""
  if [[ -n "${INVOKER_EMAIL}" ]]; then
    export TF_VAR_coordinator_invokers="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${INVOKER_EMAIL}")"
    export TF_VAR_dashboard_iap_members="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${RETCON_DASHBOARD_USERS:-${INVOKER_EMAIL}}")"
  fi

  export TF_VAR_schedules_paused=true

  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_tf_plan_capture "${RUNTIME_DIR}" "infra/terraform/live/runtime"
    if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" != true ]]; then
      echo "No Terraform changes for infra/terraform/live/runtime pause; skipping apply."
      exit 0
    fi
    OWN_PLAN_ERR=""
    if ! OWN_PLAN_ERR="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
      --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode pause \
      --allow-update-type google_cloud_scheduler_job "${ALLOW_MISSING_ARGS[@]}" 2>&1 >/dev/null)"; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      echo "Error: saved pause plan for infra/terraform/live/runtime failed ownership verification:" >&2
      printf '%s\n' "${OWN_PLAN_ERR}" >&2
      exit 1
    fi
    if [[ "${PLAN_ONLY}" == true ]]; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      echo "Preview (infra/terraform/live/runtime --pause): pause changes planned (not applied)."
      exit 0
    fi
    deploy_tf_apply_saved "${RUNTIME_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
  elif [[ "${PLAN_ONLY}" == true ]]; then
    deploy_tf_plan_preview "${RUNTIME_DIR}" "infra/terraform/live/runtime"
    exit 0
  else
    terraform -chdir="${RUNTIME_DIR}" apply -auto-approve -input=false
  fi
  echo "Paused: Cloud Scheduler jobs paused."
  echo "Re-run ./infra/deploy.sh to resume."
  exit 0
fi

# Destroy flow
if [[ "${ISOLATED_STATE}" == true ]]; then
  DESTROY_EXTRAS_JSON="$(build_partial_extras_json)"
  TARGET_DB_ARGS=()
  if [[ "${DELETE_DATABASE}" == true ]]; then
    TARGET_DB_ARGS=(--target-database "${PROJECT}/${INSTANCE}/${DATABASE}")
  fi
  deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
    --extras-json "${DESTROY_EXTRAS_JSON}" \
    --expect-status active,destroying --allow-partial-extras \
    "${TARGET_DB_ARGS[@]}" "${ALLOW_MISSING_ARGS[@]}" --kv

  init_runtime
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
  deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"
  if [[ "${OWNERSHIP_EXISTS}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "${DESTROY_EXTRAS_JSON}" \
      --expect-status active,destroying --allow-partial-extras \
      --outputs-file "${OUT_FILE}" "${TARGET_DB_ARGS[@]}" --kv
  fi

  deploy_load_py read-outputs "${OUT_FILE}" "controlplane_image,dashboard_image,mcp_image"
  export TF_VAR_controlplane_image="${OUT_CONTROLPLANE_IMAGE:-${RETCON_CONTROLPLANE_IMAGE:-placeholder}}"
  export TF_VAR_dashboard_image="${OUT_DASHBOARD_IMAGE:-${RETCON_DASHBOARD_IMAGE:-placeholder}}"
  export TF_VAR_mcp_image="${OUT_MCP_IMAGE:-${RETCON_MCP_IMAGE:-placeholder}}"
  export TF_VAR_smoke_fixtures="false"
  export TF_VAR_mcp_database_id="${MCP_DATABASE_ID}"
  export TF_VAR_mcp_database_id_b=""
  export TF_VAR_databases="${DATABASES_JSON}"

  deploy_tf_plan_capture "${RUNTIME_DIR}" "infra/terraform/live/runtime" -destroy
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
    OWN_PLAN_ERR=""
    if ! OWN_PLAN_ERR="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
      --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode destroy "${ALLOW_MISSING_ARGS[@]}" 2>&1 >/dev/null)"; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      echo "Error: saved destroy plan for infra/terraform/live/runtime failed ownership verification:" >&2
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
      echo "Preview (infra/terraform/live/runtime --destroy): destroy plan validated (not applied)."
    else
      echo "Preview (infra/terraform/live/runtime --destroy): no infrastructure changes."
    fi
    if [[ "${DELETE_DATABASE}" == true ]]; then
      echo "Preview: skipping Spanner database drop for ${INSTANCE}/${DATABASE} (--plan-only)."
    fi
    exit 0
  fi

  echo "About to destroy isolated Terraform-managed Retcon resources in project '${PROJECT}' (${REGION}):"
  echo "  - Runtime root: infra/terraform/live/runtime (prefix '${NAME_PREFIX}', state '${RUNTIME_PREFIX}')"
  echo "  - Build root:   kept intact (--runtime-only)"
  echo "  - State bucket: gs://${TFSTATE_BUCKET} (kept intact)"
  echo "  - Ownership:    ${OWNERSHIP_PATH} (status=${OWNERSHIP_STATUS})"
  if [[ "${DELETE_DATABASE}" == true ]]; then
    echo "  - Spanner database: ${INSTANCE}/${DATABASE} (--delete-database)"
  fi
  echo "Note: Cloud Spanner instance will NOT be deleted (use ./infra/spanner-delete.sh explicitly)."

  if [[ "${ASSUME_YES}" != true ]]; then
    read -r -p "Type 'yes' to confirm teardown: " reply
    if [[ "${reply}" != "yes" ]]; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      echo "Teardown aborted."
      exit 1
    fi
  fi

  echo "[1/3] Applying saved destroy plan for infra/terraform/live/runtime..."
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
    if [[ "${OWNERSHIP_STATUS}" == "active" ]]; then
      deploy_load_py ownership transition "${OWNERSHIP_LOC_ARGS[@]}" --to destroying --kv
    fi
    deploy_tf_apply_saved "${RUNTIME_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
  else
    [[ -n "${DEPLOY_LAST_PLAN_JSON}" ]] && rm -f "${DEPLOY_LAST_PLAN_JSON}"
    echo "No Terraform changes for infra/terraform/live/runtime destroy; skipping apply."
    if [[ "${OWNERSHIP_STATUS}" == "active" && "${DELETE_DATABASE}" == true ]]; then
      deploy_load_py ownership transition "${OWNERSHIP_LOC_ARGS[@]}" --to destroying --kv
    fi
  fi

  echo "[2/3] Skipping Terraform build root (--runtime-only)."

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

  echo "Note: ownership record kept at ${OWNERSHIP_PATH} (status=${OWNERSHIP_STATUS}) until released via 'python3 infra/deploy_plan.py ownership release'."
  echo "Teardown complete."
  exit 0
fi

# Non-isolated default prefix destroy flow
if [[ "${PLAN_ONLY}" == true ]]; then
  echo "[plan-only] Read-only destroy preview (no resources destroyed, no databases dropped)."
  init_runtime
  export TF_VAR_controlplane_image="${RETCON_CONTROLPLANE_IMAGE:-placeholder}"
  export TF_VAR_dashboard_image="${RETCON_DASHBOARD_IMAGE:-placeholder}"
  export TF_VAR_mcp_image="${RETCON_MCP_IMAGE:-placeholder}"
  export TF_VAR_smoke_fixtures="false"
  export TF_VAR_mcp_database_id_b=""
  export TF_VAR_databases="$(resolve_databases_json)"
  deploy_tf_plan_preview "${RUNTIME_DIR}" "infra/terraform/live/runtime" -destroy
  if [[ "${RUNTIME_ONLY}" != true ]]; then
    (
      unset TF_DATA_DIR
      init_build
      deploy_tf_plan_preview "${BUILD_DIR}" "infra/terraform/live/build" -destroy
    )
  fi
  exit 0
fi

echo "About to destroy Terraform-managed Retcon resources in project '${PROJECT}' (${REGION}):"
echo "  - Runtime root: infra/terraform/live/runtime (prefix '${NAME_PREFIX}', state '${RUNTIME_PREFIX}')"
if [[ "${RUNTIME_ONLY}" == true ]]; then
  echo "  - Build root:   kept intact (--runtime-only)"
else
  echo "  - Build root:   infra/terraform/live/build (Artifact Registry repo, build bucket, build SA)"
fi
echo "  - State bucket: gs://${TFSTATE_BUCKET} (kept intact)"
if [[ "${DELETE_DATABASE}" == true ]]; then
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
export TF_VAR_smoke_fixtures="false"
export TF_VAR_mcp_database_id_b=""
export TF_VAR_databases="$(resolve_databases_json)"
terraform -chdir="${RUNTIME_DIR}" destroy -auto-approve -input=false

if [[ "${RUNTIME_ONLY}" == true ]]; then
  echo "[2/3] Skipping Terraform build root (--runtime-only)."
else
  echo "[2/3] Destroying Terraform build root (infra/terraform/live/build)..."
  (
    unset TF_DATA_DIR
    init_build
    terraform -chdir="${BUILD_DIR}" destroy -auto-approve -input=false
  )
fi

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
