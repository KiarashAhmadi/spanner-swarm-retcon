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
  --smoke-fixtures     Enable test-only smoke fixtures (Spanner-less retcon-smoke-agent SA).
  --skip-build         Skip building images (requires RETCON_CONTROLPLANE_IMAGE, RETCON_DASHBOARD_IMAGE, and RETCON_MCP_IMAGE).
  --incremental        Opt-in repeat image-only update against a verified baseline (conflicts with --skip-build, --allow-deletions, --plan-only).
  --plan-only          Read-only preview of live/runtime using real digests without provisioning, building, or applying.
  --allow-deletions    Allow terraform apply to destroy or replace existing resources (applies to live/build and live/runtime).
  --concurrency <n>    Max parallel Cloud Build submissions (default: RETCON_BUILD_CONCURRENCY or 2).
  -h, --help           Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_SPANNER_INSTANCE  Spanner instance ID (required unless using retcon.yaml with explicit instances)
  RETCON_DATABASE          Spanner database ID (required when no retcon.yaml is used)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_TFSTATE_BUCKET    GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_AR_REPO           Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET      Cloud Build source bucket (default: <project>-retcon-build-sources)
  RETCON_BUILD_CONCURRENCY Max parallel Cloud Build jobs (default: 2)
  RETCON_DEPLOY_STATE_DIR  Override local deploy-state directory (default: <repo>/.retcon/deploy-state)
  RETCON_INVOKER_EMAIL     Principal granted run.invoker on coordinator/guard/MCP (default: gcloud account)
  RETCON_DASHBOARD_USERS   Comma-separated IAP principals (default: RETCON_INVOKER_EMAIL)
  RETCON_MCP_DATABASE_ID   Logical database ID for retcon-mcp (default: first entry in registry)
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
ALLOW_DELETIONS="${RETCON_ALLOW_DELETIONS:-false}"
BUILD_CONCURRENCY="${RETCON_BUILD_CONCURRENCY:-2}"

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
  for flag_check in "SKIP_BUILD:--skip-build" "ALLOW_DELETIONS:--allow-deletions" "PLAN_ONLY:--plan-only"; do
    var="${flag_check%%:*}"; label="${flag_check#*:}"
    if [[ "${!var}" == true ]]; then
      echo "Error: --incremental cannot be combined with ${label}." >&2; exit 2
    fi
  done
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"

if [[ "${RETCON_ENABLE_MCP:-true}" != true ]]; then
  echo "Error: RETCON_ENABLE_MCP is no longer supported; retcon-mcp is always deployed. Unset it." >&2; exit 1
fi
if [[ -n "${RETCON_WORKER_INSTANCES+x}" ]]; then
  echo "Error: RETCON_WORKER_INSTANCES is no longer supported; the drift detector worker pool was removed in M12 (D36). Unset it." >&2; exit 1
fi

MCP_DATABASE_ID="${RETCON_MCP_DATABASE_ID:-}"
MCP_AGENT_BINDINGS="${RETCON_MCP_AGENT_BINDINGS:-}"
[[ -n "${MCP_AGENT_BINDINGS//[[:space:]]/}" ]] || MCP_AGENT_BINDINGS="{}"
MCP_AGENT_BINDINGS_CANON="$(python3 "${DEPLOY_PLAN_PY}" validate-json object RETCON_MCP_AGENT_BINDINGS "${MCP_AGENT_BINDINGS}")"

SCHEDULES_PAUSED="${RETCON_SCHEDULES_PAUSED:-false}"
deploy_validate_bool "${SCHEDULES_PAUSED}" "RETCON_SCHEDULES_PAUSED"

# Resolve --config / RETCON_CONFIG relative to caller cwd before changing directories.
if [[ -n "${CONFIG_PATH}" ]]; then
  [[ "${CONFIG_PATH}" == /* ]] || CONFIG_PATH="${CALLER_PWD}/${CONFIG_PATH}"
  CONFIG_PATH="$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "${CONFIG_PATH}")"
  if [[ ! -f "${CONFIG_PATH}" ]]; then
    echo "Error: config file not found: ${CONFIG_PATH}" >&2; exit 1
  fi
elif [[ -f "${REPO_ROOT}/retcon.yaml" ]]; then
  CONFIG_PATH="${REPO_ROOT}/retcon.yaml"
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
else
  INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE or provide --config retcon.yaml}"
  DATABASE="${RETCON_DATABASE:?Set RETCON_DATABASE or provide --config retcon.yaml}"
  DATABASES_JSON="$(python3 -c 'import json,sys; print(json.dumps([{"id":sys.argv[3],"project":sys.argv[1],"instance":sys.argv[2],"database":sys.argv[3]}]))' "${PROJECT}" "${INSTANCE}" "${DATABASE}")"
  DATABASES_CANON="${DATABASES_JSON}"
fi

if [[ "${PLAN_ONLY}" != true && "${SKIP_BUILD}" == true ]]; then
  deploy_load_py validate-images --stack runtime
fi

BUILD_DIR="${SCRIPT_DIR}/terraform/live/build"
RUNTIME_DIR="${SCRIPT_DIR}/terraform/live/runtime"
RUNTIME_PREFIX="retcon/runtime"
SCOPE_ARGS=(
  --stack runtime
  --backend "gs://${TFSTATE_BUCKET}/${RUNTIME_PREFIX}"
  --project "${PROJECT}"
  --region "${REGION}"
  --repository "${AR_REPO}"
  --state-dir "$(deploy_state_dir)"
  --repo-root "${REPO_ROOT}"
)
CONFIG_EVAL_ARGS=()
[[ -n "${CONFIG_PATH}" ]] && CONFIG_EVAL_ARGS=(--config-file "${CONFIG_PATH}")

# Capture caller extra TF_VAR_* settings before exporting wrapper-managed TF_VAR_* vars.
SETTINGS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/settings.XXXXXX")"
python3 "${DEPLOY_PLAN_PY}" write-settings --out "${SETTINGS_FILE}" \
  --exclude-tf-var project_id --exclude-tf-var region --exclude-tf-var repository_id \
  --exclude-tf-var source_bucket_name --exclude-tf-var controlplane_image --exclude-tf-var dashboard_image \
  --exclude-tf-var mcp_image --exclude-tf-var mcp_database_id --exclude-tf-var mcp_agent_bindings \
  --exclude-tf-var databases --exclude-tf-var coordinator_invokers --exclude-tf-var dashboard_iap_members \
  --exclude-tf-var schedules_paused --exclude-tf-var smoke_fixtures \
  --kv "project=${PROJECT}" --kv "region=${REGION}" --kv "ar_repo=${AR_REPO}" --kv "build_bucket=${BUILD_BUCKET}" \
  --kv "mcp_database_id=${MCP_DATABASE_ID}" --kv "mcp_agent_bindings=${MCP_AGENT_BINDINGS_CANON}" \
  --kv "databases=${DATABASES_CANON}" --kv "coordinator_invokers=${COORDINATOR_INVOKERS_JSON}" \
  --kv "dashboard_iap_members=${DASHBOARD_MEMBERS_JSON}" --kv "smoke_fixtures=${SMOKE_FIXTURES}" \
  --kv "schedules_paused=${SCHEDULES_PAUSED}" \
  --kv "has_config=$([[ -n "${CONFIG_PATH}" ]] && echo true || echo false)"

export TF_VAR_project_id="${PROJECT}" TF_VAR_region="${REGION}" \
  TF_VAR_mcp_database_id="${MCP_DATABASE_ID}" TF_VAR_mcp_agent_bindings="${MCP_AGENT_BINDINGS}" \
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
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./infra/deploy.sh"
  deploy_tf_init "${RUNTIME_DIR}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
  deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"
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
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./infra/deploy.sh"
  deploy_tf_init "${RUNTIME_DIR}" "${TFSTATE_BUCKET}" "${RUNTIME_PREFIX}"
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-out.XXXXXX")"
  deploy_tf_read_outputs_file "${RUNTIME_DIR}" "${OUT_FILE}"
  deploy_load_py inspect-live --stack runtime --outputs-file "${OUT_FILE}" --require-all

  EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-eval.XXXXXX")"
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
  if [[ "${EVAL_ELIGIBLE}" != true ]]; then
    echo "Error: --incremental rollout is not eligible for infra/terraform/live/runtime:" >&2
    deploy_print_eval_summary >&2
    echo "No builds or infrastructure changes were run. Run a full deployment instead: ./infra/deploy.sh" >&2
    exit 1
  fi

  deploy_execute_incremental "${RUNTIME_DIR}" "infra/terraform/live/runtime" "runtime" \
    "./infra/deploy.sh" "${EVAL_FILE}" "${SETTINGS_FILE}" "" "${SCOPE_ARGS[@]}"
  exit 0
fi

echo "[1/4] Ensuring Terraform state bucket 'gs://${TFSTATE_BUCKET}' and IAP service identity..."
deploy_ensure_state_bucket_and_iap "${PROJECT}" "${REGION}" "${TFSTATE_BUCKET}"

echo "[2/4] Guard-applying Terraform build root (infra/terraform/live/build)..."
deploy_apply_build_root "${BUILD_DIR}" "${PROJECT}" "${REGION}" "${AR_REPO}" "${BUILD_BUCKET}" "${TFSTATE_BUCKET}" "${ALLOW_DELETIONS}"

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

EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/runtime-eval.XXXXXX")"
if [[ "${SKIP_BUILD}" != true ]]; then
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
fi

deploy_tf_plan_guarded "${RUNTIME_DIR}" "infra/terraform/live/runtime" "${ALLOW_DELETIONS}"

if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
  if [[ "${SKIP_BUILD}" == true ]]; then
    python3 "${DEPLOY_INPUTS_PY}" record-clear "${SCOPE_ARGS[@]}" >/dev/null
  else
    python3 "${DEPLOY_INPUTS_PY}" record-begin "${SCOPE_ARGS[@]}" >/dev/null
  fi
  deploy_tf_apply_saved "${RUNTIME_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
elif [[ "${SKIP_BUILD}" == true ]]; then
  python3 "${DEPLOY_INPUTS_PY}" record-clear "${SCOPE_ARGS[@]}" >/dev/null
fi

if [[ "${SKIP_BUILD}" == true ]]; then
  echo "Note: cleared/skipped local incremental baseline because --skip-build used external image references."
else
  deploy_record_write "${EVAL_FILE}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
fi

echo ""
echo "Deployment complete. Terraform outputs:"
terraform -chdir="${RUNTIME_DIR}" output
