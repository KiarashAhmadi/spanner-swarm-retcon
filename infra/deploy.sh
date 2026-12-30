#!/usr/bin/env bash
set -euo pipefail

# Idempotent Terraform wrapper for deploying the Retcon control plane on Google Cloud (D27).
# Supports full (default), read-only --plan-only preview, and opt-in --incremental image-only updates.
# Never creates, drops, or runs DDL against any Cloud Spanner database (use `retcon attach` / `retcon apply`).

usage() {
  cat <<'EOF'
Usage: ./infra/deploy.sh [OPTIONS]

Options:
  --config <path>      Path to retcon.yaml (resolved relative to caller cwd; defaults to ./retcon.yaml if present).
  --smoke-fixtures     Enable test-only smoke fixtures (Spanner-less smoke-agent and
                       smoke-bf SAs plus secondary mcp-b endpoint; requires RETCON_MCP_DATABASE_ID_B).
  --skip-build         Skip building images (requires RETCON_CONTROLPLANE_IMAGE, RETCON_DASHBOARD_IMAGE, and RETCON_MCP_IMAGE).
  --incremental        Opt-in repeat image-only update against a verified baseline (conflicts with --skip-build, --allow-deletions, --plan-only, --reserve-ownership).
  --plan-only          Read-only preview of live/runtime using real digests without provisioning, building, or applying.
  --reserve-ownership  Reserve a new isolated ownership record after proving the GCS state prefix is empty (isolated mode only; conflicts with --plan-only and --incremental).
  --allow-deletions    Allow terraform apply to destroy or replace existing resources (applies to live/build and live/runtime).
  --concurrency <n>    Max parallel Cloud Build submissions (default: RETCON_BUILD_CONCURRENCY or 2).
  -h, --help           Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_SPANNER_INSTANCE  Spanner instance ID (required unless using retcon.yaml with explicit instances)
  RETCON_DATABASE          Spanner database ID (required when no retcon.yaml is used)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_NAME_PREFIX       Terraform resource prefix, <=15 chars matching ^[a-z][a-z0-9-]{0,14}$ (default: retcon)
  RETCON_TFSTATE_BUCKET    GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_TFSTATE_PREFIX    GCS backend prefix (default: retcon/runtime; non-default requires
                           non-default RETCON_NAME_PREFIX, uses root-scoped TF_DATA_DIR, does not
                           auto-load ./retcon.yaml, and leaves shared build/bucket/IAP untouched)
  RETCON_AR_REPO           Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET      Cloud Build source bucket (default: <project>-retcon-build-sources)
  RETCON_BUILD_CONCURRENCY Max parallel Cloud Build jobs (default: 2)
  RETCON_DEPLOY_STATE_DIR  Override local deploy-state directory (default: <repo>/.retcon/deploy-state)
  RETCON_OWNERSHIP_FILE    Override private ownership record path for isolated state (resolved relative to caller cwd)
  RETCON_INVOKER_EMAIL     Principal granted run.invoker on coordinator/guard/MCP (default: gcloud account)
  RETCON_DASHBOARD_USERS   Comma-separated IAP principals (default: RETCON_INVOKER_EMAIL)
  RETCON_MCP_DATABASE_ID   Logical database ID for retcon-mcp (default: first entry in registry)
  RETCON_MCP_DATABASE_ID_B Distinct logical database ID for secondary smoke retcon-mcp-b
                           (required with --smoke-fixtures; must be unset otherwise)
  RETCON_MCP_AGENT_BINDINGS Optional JSON object mapping serviceAccount:<email> or user:<email>
                           to {"agents":[...],"kinds":["AGENT"]} for retcon-mcp (default: {})
  RETCON_SMOKE_FIXTURES    Enable smoke fixtures (default: false)
  RETCON_SCHEDULES_PAUSED  Pause Cloud Scheduler jobs (default: false; pass true when paused during --incremental)
  RETCON_ALLOW_DELETIONS   Allow terraform apply to destroy or replace resources (default: false)
EOF
}

CALLER_PWD="$(pwd)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
source "${SCRIPT_DIR}/deploy-common.sh"

CONFIG_PATH="${RETCON_CONFIG:-}"
SMOKE_FIXTURES="${RETCON_SMOKE_FIXTURES:-false}"
SKIP_BUILD="${RETCON_SKIP_BUILD:-false}"
INCREMENTAL=false
PLAN_ONLY=false
RESERVE_OWNERSHIP=false
ALLOW_DELETIONS="${RETCON_ALLOW_DELETIONS:-false}"
BUILD_CONCURRENCY="${RETCON_BUILD_CONCURRENCY:-2}"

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

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)
      if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Error: --config requires a non-empty file path." >&2; exit 2
      fi
      CONFIG_PATH="$2"; shift 2 ;;
    --smoke-fixtures) SMOKE_FIXTURES=true; shift ;;
    --skip-build) SKIP_BUILD=true; shift ;;
    --incremental) INCREMENTAL=true; shift ;;
    --plan-only) PLAN_ONLY=true; shift ;;
    --reserve-ownership) RESERVE_OWNERSHIP=true; shift ;;
    --allow-deletions) ALLOW_DELETIONS=true; shift ;;
    --concurrency)
      if [[ $# -lt 2 ]]; then
        echo "Error: --concurrency requires a positive integer." >&2; exit 2
      fi
      BUILD_CONCURRENCY="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

deploy_validate_bool "${SMOKE_FIXTURES}" "RETCON_SMOKE_FIXTURES"
deploy_validate_bool "${SKIP_BUILD}" "RETCON_SKIP_BUILD"
deploy_validate_bool "${ALLOW_DELETIONS}" "RETCON_ALLOW_DELETIONS"
deploy_validate_concurrency "${BUILD_CONCURRENCY}" "--concurrency / RETCON_BUILD_CONCURRENCY"

if [[ "${INCREMENTAL}" == true ]]; then
  for flag_check in "SKIP_BUILD:--skip-build" "ALLOW_DELETIONS:--allow-deletions" "PLAN_ONLY:--plan-only" "RESERVE_OWNERSHIP:--reserve-ownership"; do
    var="${flag_check%%:*}"; label="${flag_check#*:}"
    if [[ "${!var}" == true ]]; then
      echo "Error: --incremental cannot be combined with ${label}." >&2; exit 2
    fi
  done
fi
if [[ "${RESERVE_OWNERSHIP}" == true && "${PLAN_ONLY}" == true ]]; then
  echo "Error: --reserve-ownership cannot be combined with --plan-only (preview is strictly read-only)." >&2; exit 2
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
NAME_PREFIX="${RETCON_NAME_PREFIX:-retcon}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
BUILD_SA="${RETCON_BUILD_SA:-retcon-build@${PROJECT}.iam.gserviceaccount.com}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
DEFAULT_RUNTIME_PREFIX="retcon/runtime"
RUNTIME_PREFIX="${RETCON_TFSTATE_PREFIX-${DEFAULT_RUNTIME_PREFIX}}"
STATE_DIR="$(deploy_state_dir)"

if [[ "${RETCON_ENABLE_MCP:-true}" != true ]]; then
  echo "Error: RETCON_ENABLE_MCP is no longer supported; retcon-mcp is always deployed. Unset it." >&2; exit 1
fi
if [[ -n "${RETCON_WORKER_INSTANCES+x}" ]]; then
  echo "Error: RETCON_WORKER_INSTANCES is no longer supported; the drift detector worker pool was removed in M12 (D36). Unset it." >&2; exit 1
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
  RUNTIME_TF_DATA_DIR="$(deploy_tf_data_dir "${STATE_DIR}" "runtime" "${RUNTIME_PREFIX}" "${TFSTATE_BUCKET}")"
  export TF_DATA_DIR="${RUNTIME_TF_DATA_DIR}"
elif [[ "${RESERVE_OWNERSHIP}" == true ]]; then
  echo "Error: --reserve-ownership is only valid for an isolated RETCON_TFSTATE_PREFIX." >&2
  exit 2
fi

export CLOUDSDK_CORE_PROJECT="${PROJECT}"

MCP_DATABASE_ID="${RETCON_MCP_DATABASE_ID:-}"
MCP_DATABASE_ID_B="${RETCON_MCP_DATABASE_ID_B:-}"
if [[ "${SMOKE_FIXTURES}" == true ]]; then
  if [[ -z "${MCP_DATABASE_ID_B}" ]]; then
    echo "Error: --smoke-fixtures requires RETCON_MCP_DATABASE_ID_B (distinct secondary database ID)." >&2; exit 2
  fi
  if [[ -n "${MCP_DATABASE_ID}" && "${MCP_DATABASE_ID_B}" == "${MCP_DATABASE_ID}" ]]; then
    echo "Error: RETCON_MCP_DATABASE_ID_B ('${MCP_DATABASE_ID_B}') must differ from RETCON_MCP_DATABASE_ID." >&2; exit 2
  fi
elif [[ -n "${MCP_DATABASE_ID_B}" ]]; then
  echo "Error: RETCON_MCP_DATABASE_ID_B may only be set when --smoke-fixtures is enabled." >&2; exit 2
fi
MCP_AGENT_BINDINGS="${RETCON_MCP_AGENT_BINDINGS:-}"
[[ -n "${MCP_AGENT_BINDINGS//[[:space:]]/}" ]] || MCP_AGENT_BINDINGS="{}"
MCP_AGENT_BINDINGS_CANON="$(python3 "${DEPLOY_PLAN_PY}" validate-json object RETCON_MCP_AGENT_BINDINGS "${MCP_AGENT_BINDINGS}")"

SCHEDULES_PAUSED="${RETCON_SCHEDULES_PAUSED:-false}"
deploy_validate_bool "${SCHEDULES_PAUSED}" "RETCON_SCHEDULES_PAUSED"

# Resolve --config / RETCON_CONFIG relative to caller cwd before changing directories.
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

deploy_init_tmp
trap deploy_cleanup EXIT

INVOKER_EMAIL="$(deploy_resolve_invoker_email)"
COORDINATOR_INVOKERS_JSON="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${INVOKER_EMAIL}")"
DASHBOARD_MEMBERS_JSON="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${RETCON_DASHBOARD_USERS:-${INVOKER_EMAIL}}")"
if [[ "${DASHBOARD_MEMBERS_JSON}" == "[]" ]]; then
  echo "Error: RETCON_DASHBOARD_USERS produced no valid principals." >&2; exit 1
fi

# Validate and resolve database registry before any cloud mutation or paid work.
if [[ -n "${CONFIG_PATH}" ]]; then
  echo "Resolving database registry from ${CONFIG_PATH} via 'retcon registry'..."
  REG_FILE="$(mktemp "${DEPLOY_TMP_DIR}/registry.XXXXXX")"
  if ! (cd "${REPO_ROOT}/controlplane" && go run ./cmd/retcon registry -f "${CONFIG_PATH}" > "${REG_FILE}"); then
    echo "Error: failed to resolve database registry from ${CONFIG_PATH}." >&2; exit 1
  fi
  DATABASES_JSON="$(cat "${REG_FILE}")"
  DATABASES_CANON="$(python3 "${DEPLOY_PLAN_PY}" validate-json array "retcon registry output" "${DATABASES_JSON}")"
  if [[ "${ISOLATED_STATE}" == true ]]; then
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
  fi
else
  INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE or provide --config retcon.yaml}"
  DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE or provide --config retcon.yaml}"
  DATABASES_JSON="$(python3 -c 'import json,sys; print(json.dumps([{"id":sys.argv[3],"project":sys.argv[1],"instance":sys.argv[2],"database":sys.argv[3]}]))' "${PROJECT}" "${INSTANCE}" "${DATABASE}")"
  DATABASES_CANON="${DATABASES_JSON}"
fi

if [[ "${ISOLATED_STATE}" == true ]]; then
  deploy_check_tf_var_conflict "project_id" "${CALLER_TF_PROJECT_SET}" "${CALLER_TF_PROJECT}" "${PROJECT}"
  deploy_check_tf_var_conflict "region" "${CALLER_TF_REGION_SET}" "${CALLER_TF_REGION}" "${REGION}"
  deploy_check_tf_var_conflict "name_prefix" "${CALLER_TF_NAME_PREFIX_SET}" "${CALLER_TF_NAME_PREFIX}" "${NAME_PREFIX}"
  deploy_check_tf_var_conflict "mcp_database_id" "${CALLER_TF_MCP_DB_SET}" "${CALLER_TF_MCP_DB}" "${MCP_DATABASE_ID}"
  deploy_check_tf_var_conflict "mcp_database_id_b" "${CALLER_TF_MCP_DB_B_SET}" "${CALLER_TF_MCP_DB_B}" "${MCP_DATABASE_ID_B}"
  deploy_check_tf_var_conflict "smoke_fixtures" "${CALLER_TF_SMOKE_SET}" "${CALLER_TF_SMOKE}" "${SMOKE_FIXTURES}"
  if [[ "${CALLER_TF_DATABASES_SET}" == true ]]; then
    python3 "${DEPLOY_PLAN_PY}" compare-databases --project "${PROJECT}" "${CALLER_TF_DATABASES}" "${DATABASES_CANON}"
  fi
fi

if [[ "${SMOKE_FIXTURES}" == true ]]; then
  python3 - "${DATABASES_CANON}" "${MCP_DATABASE_ID}" "${MCP_DATABASE_ID_B}" <<'PY'
import json, sys
dbs = json.loads(sys.argv[1])
ids = [d.get("id") for d in dbs]
primary = sys.argv[2] or (ids[0] if ids else "")
secondary = sys.argv[3]
if secondary not in ids:
    print(f"Error: RETCON_MCP_DATABASE_ID_B ({secondary!r}) is not in resolved registry IDs {ids!r}.", file=sys.stderr)
    sys.exit(2)
if secondary == primary:
    print(f"Error: RETCON_MCP_DATABASE_ID_B ({secondary!r}) must differ from primary MCP database ({primary!r}).", file=sys.stderr)
    sys.exit(2)
PY
fi

if [[ "${PLAN_ONLY}" != true && "${SKIP_BUILD}" == true ]]; then
  deploy_load_py validate-images --stack runtime
fi

BUILD_DIR="${SCRIPT_DIR}/terraform/live/build"
RUNTIME_DIR="${SCRIPT_DIR}/terraform/live/runtime"
SCOPE_ARGS=(
  --stack runtime
  --backend "gs://${TFSTATE_BUCKET}/${RUNTIME_PREFIX}"
  --project "${PROJECT}"
  --region "${REGION}"
  --repository "${AR_REPO}"
  --state-dir "${STATE_DIR}"
  --repo-root "${REPO_ROOT}"
)
CONFIG_EVAL_ARGS=()
[[ -n "${CONFIG_PATH}" ]] && CONFIG_EVAL_ARGS=(--config-file "${CONFIG_PATH}")

OWNERSHIP_LOC_ARGS=()
OWNERSHIP_SCOPE_ARGS=()
if [[ "${ISOLATED_STATE}" == true ]]; then
  RUNTIME_EXTRAS_JSON="$(python3 - "${DATABASES_CANON}" "${CALLER_TF_DEFAULT_DB}" "${MCP_DATABASE_ID}" "${MCP_DATABASE_ID_B}" "${SMOKE_FIXTURES}" <<'PY'
import json, sys
dbs = json.loads(sys.argv[1])
ids = [d.get("id", "") for d in dbs]
default_db = sys.argv[2] or (ids[0] if ids else "")
if sys.argv[2] and default_db not in ids:
    print(f"Error: TF_VAR_default_database_id ({default_db!r}) is not in resolved registry IDs {ids!r}.", file=sys.stderr)
    sys.exit(2)
smoke = sys.argv[5] == "true"
print(json.dumps({
    "default_database_id": default_db,
    "mcp_database_id": sys.argv[3] or default_db,
    "mcp_database_id_b": sys.argv[4] if smoke else "",
    "smoke_fixtures": smoke,
}, sort_keys=True, separators=(",", ":")))
PY
)"
  OWNERSHIP_LOC_ARGS=(
    --stack runtime
    --bucket "${TFSTATE_BUCKET}"
    --state-prefix "${RUNTIME_PREFIX}"
    --state-dir "${STATE_DIR}"
  )
  [[ -n "${OWNERSHIP_FILE}" ]] && OWNERSHIP_LOC_ARGS+=(--ownership-file "${OWNERSHIP_FILE}")
  OWNERSHIP_SCOPE_ARGS=(
    "${OWNERSHIP_LOC_ARGS[@]}"
    --project "${PROJECT}"
    --instance "${RETCON_SPANNER_INSTANCE:-}"
    --region "${REGION}"
    --root "infra/terraform/live/runtime"
    --name-prefix "${NAME_PREFIX}"
    --databases-json "${DATABASES_CANON}"
    --extras-json "${RUNTIME_EXTRAS_JSON}"
    --forbid-prefix "retcon/build"
    --forbid-prefix "${DEFAULT_RUNTIME_PREFIX}"
    --forbid-name-prefix "retcon"
  )
fi

# Capture caller extra TF_VAR_* settings before exporting wrapper-managed TF_VAR_* vars.
SETTINGS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/settings.XXXXXX")"
python3 "${DEPLOY_PLAN_PY}" write-settings --out "${SETTINGS_FILE}" \
  --exclude-tf-var project_id --exclude-tf-var region --exclude-tf-var name_prefix --exclude-tf-var repository_id \
  --exclude-tf-var source_bucket_name --exclude-tf-var controlplane_image --exclude-tf-var dashboard_image \
  --exclude-tf-var mcp_image --exclude-tf-var mcp_database_id --exclude-tf-var mcp_database_id_b --exclude-tf-var mcp_agent_bindings \
  --exclude-tf-var databases --exclude-tf-var coordinator_invokers --exclude-tf-var dashboard_iap_members \
  --exclude-tf-var schedules_paused --exclude-tf-var smoke_fixtures \
  --kv "project=${PROJECT}" --kv "region=${REGION}" --kv "name_prefix=${NAME_PREFIX}" --kv "ar_repo=${AR_REPO}" --kv "build_bucket=${BUILD_BUCKET}" \
  --kv "mcp_database_id=${MCP_DATABASE_ID}" --kv "mcp_database_id_b=${MCP_DATABASE_ID_B}" --kv "mcp_agent_bindings=${MCP_AGENT_BINDINGS_CANON}" \
  --kv "databases=${DATABASES_CANON}" --kv "coordinator_invokers=${COORDINATOR_INVOKERS_JSON}" \
  --kv "dashboard_iap_members=${DASHBOARD_MEMBERS_JSON}" --kv "smoke_fixtures=${SMOKE_FIXTURES}" \
  --kv "schedules_paused=${SCHEDULES_PAUSED}" \
  --kv "has_config=$([[ -n "${CONFIG_PATH}" ]] && echo true || echo false)"

export TF_VAR_project_id="${PROJECT}" TF_VAR_region="${REGION}" TF_VAR_name_prefix="${NAME_PREFIX}" \
  TF_VAR_mcp_database_id="${MCP_DATABASE_ID}" TF_VAR_mcp_database_id_b="${MCP_DATABASE_ID_B}" \
  TF_VAR_mcp_agent_bindings="${MCP_AGENT_BINDINGS}" \
  TF_VAR_databases="${DATABASES_JSON}" TF_VAR_coordinator_invokers="${COORDINATOR_INVOKERS_JSON}" \
  TF_VAR_dashboard_iap_members="${DASHBOARD_MEMBERS_JSON}" TF_VAR_smoke_fixtures="${SMOKE_FIXTURES}" \
  TF_VAR_schedules_paused="${SCHEDULES_PAUSED}"

run_evaluate() {
  python3 "${DEPLOY_INPUTS_PY}" evaluate "${SCOPE_ARGS[@]}" \
    --live-outputs-file "$1" --settings-file "${SETTINGS_FILE}" "${CONFIG_EVAL_ARGS[@]}" > "$2" || return $?
  deploy_load_py inspect-eval "$2"
}

if [[ "${PLAN_ONLY}" == true ]]; then
  echo "[plan-only] Read-only preview for infra/terraform/live/runtime (no provisioning, build, or apply)."
  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" \
      --expect-status reserved,active,destroying --allow-missing --kv
    if [[ "${OWNERSHIP_EXISTS}" == true ]]; then
      echo "  ownership: verified (status=${OWNERSHIP_STATUS}, path=${OWNERSHIP_PATH})"
    else
      echo "  ownership: none (preview only; pass --reserve-ownership or run 'deploy_plan.py ownership reserve' before mutating)"
    fi
  fi
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./infra/deploy.sh"
  deploy_tf_init "${RUNTIME_DIR}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
  deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"
  if [[ "${ISOLATED_STATE}" == true && "${OWNERSHIP_EXISTS}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" \
      --expect-status reserved,active,destroying --outputs-file "${OUT_FILE}" --kv
  fi
  deploy_load_py resolve-preview --stack runtime --outputs-file "${OUT_FILE}"
  deploy_print_preview_images

  EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-eval.XXXXXX")"
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
  deploy_print_eval_summary
  deploy_tf_plan_preview "${RUNTIME_DIR}" "infra/terraform/live/runtime"
  exit 0
fi

if [[ "${INCREMENTAL}" == true ]]; then
  echo "[incremental] Checking eligibility for infra/terraform/live/runtime..."
  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" --expect-status active --kv
  fi
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./infra/deploy.sh"
  deploy_tf_init "${RUNTIME_DIR}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
  deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"
  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" \
      --expect-status active --outputs-file "${OUT_FILE}" --kv
  fi
  deploy_load_py inspect-live --stack runtime --outputs-file "${OUT_FILE}" --require-all

  EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-eval.XXXXXX")"
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
  if [[ "${EVAL_ELIGIBLE}" != true ]]; then
    echo "Error: --incremental rollout is not eligible for infra/terraform/live/runtime:" >&2
    deploy_print_eval_summary >&2
    echo "No builds or infrastructure changes were run. Run a full deployment instead: ./infra/deploy.sh" >&2
    exit 1
  fi

  DIGESTS_FILE="" FINGERPRINTS_FILE=""
  if [[ -n "${EVAL_BUILD_CSV}" ]]; then
    DIGESTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/digests.XXXXXX")"
    FINGERPRINTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/fingerprints.XXXXXX")"
    echo "[incremental] Building changed image(s): ${EVAL_BUILD_CSV} (concurrency=${BUILD_CONCURRENCY})..."
    deploy_run_build "${BUILD_CONCURRENCY}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" --images "${EVAL_BUILD_CSV}"
    deploy_load_py merge-images --current-json "${CURRENT_IMAGES_JSON}" --built-file "${DIGESTS_FILE}"
  else
    echo "[incremental] All runtime images match verified baseline; skipping Cloud Build (0 builds)."
    deploy_load_py merge-images --current-json "${CURRENT_IMAGES_JSON}"
  fi

  deploy_tf_plan_capture "${RUNTIME_DIR}" "infra/terraform/live/runtime"
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" != "true" ]]; then
    if [[ -n "${CHANGED_CSV}" ]]; then
      echo "Error: image digest(s) changed (${CHANGED_CSV}) but terraform plan reported no changes." >&2
      echo "Refusing to update baseline. Run a full deployment to inspect state: ./infra/deploy.sh" >&2
      exit 1
    fi
    if [[ -n "${EVAL_BUILD_CSV}" ]]; then
      deploy_record_write "${EVAL_FILE}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
      echo "Incremental runtime rollout: no-op (rebuilt ${EVAL_BUILD_CSV} produced identical digest(s); 0 applies)."
    else
      echo "Incremental runtime rollout: no-op (0 builds, 0 applies)."
    fi
    exit 0
  fi

  CHECK_ERR=""
  if ! CHECK_ERR="$(python3 "${DEPLOY_PLAN_PY}" check-incremental "${DEPLOY_LAST_PLAN_JSON}" \
    --stack runtime \
    --current-images-json "${CURRENT_IMAGES_JSON}" \
    --expected-images-json "${EXPECTED_IMAGES_JSON}" \
    --changed-images-json "${CHANGED_IMAGES_JSON}" 2>&1 >/dev/null)"; then
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    echo "Error: incremental rollout aborted — saved Terraform plan for infra/terraform/live/runtime contains disallowed or unexpected changes:" >&2
    printf '%s\n' "${CHECK_ERR}" >&2
    echo "No resources were modified. Review the plan above and run a full deployment instead: ./infra/deploy.sh" >&2
    exit 1
  fi
  if [[ "${ISOLATED_STATE}" == true ]]; then
    OWN_PLAN_ERR=""
    if ! OWN_PLAN_ERR="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
      --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode deploy 2>&1 >/dev/null)"; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      echo "Error: incremental rollout aborted — saved Terraform plan for infra/terraform/live/runtime failed ownership verification:" >&2
      printf '%s\n' "${OWN_PLAN_ERR}" >&2
      exit 1
    fi
  fi
  rm -f "${DEPLOY_LAST_PLAN_JSON}"
  DEPLOY_LAST_PLAN_JSON=""

  # Mark baseline pending strictly after plan validation succeeds and right before apply.
  python3 "${DEPLOY_INPUTS_PY}" record-begin "${SCOPE_ARGS[@]}" >/dev/null
  deploy_tf_apply_saved "${RUNTIME_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
  deploy_record_write "${EVAL_FILE}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
  echo ""
  echo "Incremental runtime deployment complete (updated images: ${CHANGED_CSV})."
  exit 0
fi

if [[ "${ISOLATED_STATE}" == true ]]; then
  if [[ "${RESERVE_OWNERSHIP}" != true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" --expect-status reserved,active --kv
  fi
  echo "[1/4] Verifying existing Terraform state bucket 'gs://${TFSTATE_BUCKET}' and shared build infrastructure (isolated run)..."
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./infra/deploy.sh"
  deploy_check_shared_build_infra_exists "${PROJECT}" "${REGION}" "${AR_REPO}" "${BUILD_BUCKET}" "${BUILD_SA}"
  if [[ "${RESERVE_OWNERSHIP}" == true ]]; then
    deploy_check_state_prefix_absent "${PROJECT}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
    deploy_load_py ownership reserve "${OWNERSHIP_SCOPE_ARGS[@]}" --kv
  elif [[ "${OWNERSHIP_STATUS}" == "reserved" ]]; then
    deploy_check_state_prefix_absent "${PROJECT}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
  fi
  echo "[2/4] Skipping shared Terraform build root (isolated run)."
else
  echo "[1/4] Ensuring Terraform state bucket 'gs://${TFSTATE_BUCKET}' and IAP service identity..."
  deploy_ensure_state_bucket_and_iap "${PROJECT}" "${REGION}" "${TFSTATE_BUCKET}"

  echo "[2/4] Guard-applying Terraform build root (infra/terraform/live/build)..."
  deploy_apply_build_root "${BUILD_DIR}" "${PROJECT}" "${REGION}" "${AR_REPO}" "${BUILD_BUCKET}" "${TFSTATE_BUCKET}" "${ALLOW_DELETIONS}"
fi

echo "[3/4] Resolving container image digests..."
DIGESTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/digests.XXXXXX")"
FINGERPRINTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/fingerprints.XXXXXX")"
if [[ "${SKIP_BUILD}" == true ]]; then
  echo "Using caller-supplied immutable image digests (--skip-build)."
else
  deploy_run_build "${BUILD_CONCURRENCY}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}"
  deploy_load_py extract-built --stack runtime --digests-file "${DIGESTS_FILE}"
fi

echo "[4/4] Running Terraform runtime root (infra/terraform/live/runtime)..."
deploy_tf_init "${RUNTIME_DIR}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"

if [[ "${ISOLATED_STATE}" == true ]]; then
  if [[ "${OWNERSHIP_STATUS}" == "reserved" ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" \
      --expect-status reserved --outputs-file "${OUT_FILE}" --kv
    deploy_check_tf_state_empty "${RUNTIME_DIR}" "infra/terraform/live/runtime"
  else
    deploy_load_py ownership verify "${OWNERSHIP_SCOPE_ARGS[@]}" \
      --expect-status active --outputs-file "${OUT_FILE}" --kv
  fi
fi

EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-eval.XXXXXX")"
if [[ "${SKIP_BUILD}" != true ]]; then
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
fi

deploy_tf_plan_guarded "${RUNTIME_DIR}" "infra/terraform/live/runtime" "${ALLOW_DELETIONS}"

if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
  if [[ "${ISOLATED_STATE}" == true ]]; then
    OWN_PLAN_ERR=""
    if ! OWN_PLAN_ERR="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
      --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode deploy 2>&1 >/dev/null)"; then
      rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
      DEPLOY_LAST_PLAN_FILE=""
      DEPLOY_LAST_PLAN_JSON=""
      DEPLOY_LAST_PLAN_HAS_CHANGES=false
      echo "Error: saved Terraform plan for infra/terraform/live/runtime failed ownership verification:" >&2
      printf '%s\n' "${OWN_PLAN_ERR}" >&2
      exit 1
    fi
    if [[ "${OWNERSHIP_STATUS}" == "reserved" ]]; then
      deploy_load_py ownership transition "${OWNERSHIP_LOC_ARGS[@]}" --to active --kv
    fi
  fi
  if [[ "${SKIP_BUILD}" == true ]]; then
    python3 "${DEPLOY_INPUTS_PY}" record-clear "${SCOPE_ARGS[@]}" >/dev/null
  else
    python3 "${DEPLOY_INPUTS_PY}" record-begin "${SCOPE_ARGS[@]}" >/dev/null
  fi
  deploy_tf_apply_saved "${RUNTIME_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
elif [[ "${SKIP_BUILD}" == true ]]; then
  python3 "${DEPLOY_INPUTS_PY}" record-clear "${SCOPE_ARGS[@]}" >/dev/null
fi
[[ -n "${DEPLOY_LAST_PLAN_JSON}" ]] && rm -f "${DEPLOY_LAST_PLAN_JSON}"
DEPLOY_LAST_PLAN_JSON=""

if [[ "${SKIP_BUILD}" == true ]]; then
  echo "Note: cleared/skipped local incremental baseline because --skip-build used external image references."
else
  deploy_record_write "${EVAL_FILE}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
fi

echo ""
echo "Deployment complete. Terraform outputs:"
terraform -chdir="${RUNTIME_DIR}" output
