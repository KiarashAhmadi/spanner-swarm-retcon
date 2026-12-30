#!/usr/bin/env bash
set -euo pipefail

# Idempotent deployment wrapper for the isolated Cloud Support Portal stack (M10, D33).
# Never modifies infra/terraform/live/runtime or existing non-portal Spanner databases.
# Supports full (default), read-only --plan-only preview, and opt-in --incremental image-only updates.

usage() {
  cat <<'EOF'
Usage: ./demo/infra/portal-deploy.sh [OPTIONS]

Options:
  --skip-build          Skip building container images (uses RETCON_*_IMAGE / PORTAL_*_IMAGE env vars, or existing TF outputs in --plan-only).
  --skip-bootstrap      Skip DB creation/verification and seeding (steps 3 and 6 seed).
  --incremental         Opt-in repeat image-only update against a verified baseline (conflicts with --skip-build, --skip-bootstrap, --enable-intake, --allow-deletions, --plan-only, --reserve-ownership).
  --plan-only           Read-only preview of demo/infra/terraform/live/support-portal using real digests without provisioning, building, bootstrapping, applying, or mutating ownership records.
  --reserve-ownership   Isolated mode only: prove GCS state prefix absence, create the private ownership record (status=reserved), and deploy (conflicts with --plan-only and --incremental).
  --allow-deletions     Allow terraform apply to destroy or replace existing resources (applies to infra/terraform/live/build and demo/infra/terraform/live/support-portal).
  --enable-intake       Ensure intake_enabled=true after apply (default: enabled after bootstrap/seed succeeds).
  --concurrency <n>     Max parallel Cloud Build submissions (default: RETCON_BUILD_CONCURRENCY or 2).
  -h, --help            Show this help message.

Environment:
  RETCON_SPANNER_PROJECT     GCP project ID (required)
  RETCON_SPANNER_INSTANCE    Cloud Spanner Enterprise instance ID (required)
  RETCON_PORTAL_DATABASE     Isolated portal Spanner database ID (default: support-portal)
  RETCON_PORTAL_PREFIX       Terraform name_prefix (default: portal)
  RETCON_REGION              GCP region (default: europe-west1)
  RETCON_TFSTATE_BUCKET          GCS bucket for Terraform state (default: <project>-retcon-tfstate)
  RETCON_TFSTATE_PREFIX          GCS backend prefix (default: retcon/support-portal; non-default requires
                                 non-default RETCON_PORTAL_PREFIX and RETCON_PORTAL_DATABASE, uses a
                                 root-scoped TF_DATA_DIR, requires a matching ownership record, and
                                 leaves shared build/bucket/IAP untouched)
  RETCON_AR_REPO                 Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET            Cloud Build source bucket (default: <project>-retcon-build-sources)
  RETCON_BUILD_CONCURRENCY       Max parallel Cloud Build jobs (default: 2)
  RETCON_DEPLOY_STATE_DIR        Override local deploy-state directory (default: <repo>/.retcon/deploy-state)
  RETCON_OWNERSHIP_FILE          Override private ownership record path for isolated state (resolved relative to caller cwd)
  RETCON_INVOKER_EMAIL           Default principal for IAP/coordinator/supervisor (default: active gcloud account)
  PORTAL_SEED_INVOKERS           Comma-separated user/SA principals allowed to invoke POST /internal/seed
                                 (default: PORTAL_SEED_IMPERSONATE_SA or RETCON_INVOKER_EMAIL; empty fails closed)
  PORTAL_SEED_IMPERSONATE_SA     Optional SA email to impersonate when calling POST /internal/seed
  PORTAL_ALLOW_WEB_IMPERSONATION Grant extra_invokers TokenCreator on <prefix>-web SA for isolated smoke tests (default: false)
  PORTAL_STAFF_USERS             Comma-separated IAP principals for portal-web (default: RETCON_INVOKER_EMAIL)
  PORTAL_SUPERVISOR_EMAILS   Comma-separated supervisor emails for portal-web (default: RETCON_INVOKER_EMAIL)
  PORTAL_OPERATOR_USERS      Comma-separated IAP principals for portal-dashboard (default: PORTAL_STAFF_USERS)
  PORTAL_ENABLE_IAP          Enable Cloud Run native IAP (default: true)
  PORTAL_SCHEDULES_PAUSED    Pause Cloud Scheduler jobs (default: false; omit in --incremental to preserve live state)
  RETCON_ALLOW_DELETIONS     Allow terraform apply to destroy or replace resources (default: false)
  RETCON_CONTROLPLANE_IMAGE  Required with --skip-build (unless --plan-only with existing state)
  RETCON_DASHBOARD_IMAGE     Required with --skip-build (unless --plan-only with existing state)
  RETCON_MCP_IMAGE           Required with --skip-build (unless --plan-only with existing state)
  PORTAL_BACKEND_IMAGE       Required with --skip-build (unless --plan-only with existing state)
  PORTAL_WEB_IMAGE           Required with --skip-build (unless --plan-only with existing state)
EOF
}

CALLER_PWD="$(pwd)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
source "${REPO_ROOT}/infra/deploy-common.sh"

PORTAL_BUILD_SH="${SCRIPT_DIR}/build-images.sh"
PORTAL_INPUTS_PY="${SCRIPT_DIR}/portal_inputs.py"
PORTAL_PLAN_PY="${SCRIPT_DIR}/portal_plan.py"
PORTAL_KV_ALLOW_REGEX='^(LEGACY_MISSING_CSV|EXISTING_QUEUE|EXPECTED_IMAGES_JSON|REFRESH_NEEDED|TARGET_REV|(PREVIEW|CURRENT|LIVE|CHANGED|EVAL|MARKER|OUT|OWNERSHIP)_[A-Z0-9_]+|TF_VAR_[a-z][a-z0-9_]*)$'

portal_load_py() {
  local _plp_tmp _plp_rc=0
  _plp_tmp="$(mktemp "${DEPLOY_TMP_DIR}/portal-kv.XXXXXX")"
  python3 "${PORTAL_PLAN_PY}" "$@" > "${_plp_tmp}" || _plp_rc=$?
  if [[ "${_plp_rc}" -ne 0 ]]; then
    rm -f "${_plp_tmp}"
    return "${_plp_rc}"
  fi
  deploy_read_kv_file "${_plp_tmp}" "${PORTAL_KV_ALLOW_REGEX}" || _plp_rc=$?
  rm -f "${_plp_tmp}"
  return "${_plp_rc}"
}

portal_extras_json() {
  python3 - "$1" <<'PY'
import json, sys
q = sys.argv[1]
print(json.dumps({"queue_name": q} if q else {}, sort_keys=True, separators=(",", ":")))
PY
}

portal_run_build() {
  local concurrency="$1" digests_file="$2" fingerprints_file="$3"
  shift 3
  local env_file
  env_file="$(mktemp "${DEPLOY_TMP_DIR}/portal-build-env.XXXXXX")"
  RETCON_SPANNER_PROJECT="${PROJECT}" \
  RETCON_REGION="${REGION}" \
  RETCON_AR_REPO="${AR_REPO}" \
  RETCON_BUILD_BUCKET="${BUILD_BUCKET}" \
  RETCON_BUILD_SA="${BUILD_SA}" \
    "${PORTAL_BUILD_SH}" \
      "$@" \
      --concurrency "${concurrency}" \
      --env \
      --digests-out "${digests_file}" \
      --fingerprints-out "${fingerprints_file}" > "${env_file}"
}

portal_record_write() {
  local eval_file="$1" digests_file="$2" fingerprints_file="$3" settings_file="$4"
  shift 4
  local extra=()
  if [[ -n "${digests_file}" ]]; then
    extra=(--built-digests-file "${digests_file}" --built-fingerprints-file "${fingerprints_file}")
  fi
  python3 "${PORTAL_INPUTS_PY}" record-write \
    "$@" \
    --evaluate-file "${eval_file}" \
    "${extra[@]}" \
    --settings-file "${settings_file}" >/dev/null
}

SKIP_BUILD=false
SKIP_BOOTSTRAP=false
INCREMENTAL=false
PLAN_ONLY=false
RESERVE_OWNERSHIP=false
ALLOW_DELETIONS="${RETCON_ALLOW_DELETIONS:-false}"
ENABLE_INTAKE_FLAG=false
BUILD_CONCURRENCY="${RETCON_BUILD_CONCURRENCY:-2}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-build) SKIP_BUILD=true; shift ;;
    --skip-bootstrap) SKIP_BOOTSTRAP=true; shift ;;
    --incremental) INCREMENTAL=true; shift ;;
    --plan-only) PLAN_ONLY=true; shift ;;
    --reserve-ownership) RESERVE_OWNERSHIP=true; shift ;;
    --allow-deletions) ALLOW_DELETIONS=true; shift ;;
    --enable-intake) ENABLE_INTAKE_FLAG=true; shift ;;
    --concurrency)
      if [[ $# -lt 2 ]]; then
        echo "Error: --concurrency requires a positive integer." >&2; exit 2
      fi
      BUILD_CONCURRENCY="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

deploy_validate_bool "${ALLOW_DELETIONS}" "RETCON_ALLOW_DELETIONS"
deploy_validate_concurrency "${BUILD_CONCURRENCY}" "--concurrency / RETCON_BUILD_CONCURRENCY"

if [[ "${INCREMENTAL}" == true ]]; then
  for fc in "SKIP_BUILD:--skip-build" "SKIP_BOOTSTRAP:--skip-bootstrap" "ENABLE_INTAKE_FLAG:--enable-intake" "ALLOW_DELETIONS:--allow-deletions" "PLAN_ONLY:--plan-only" "RESERVE_OWNERSHIP:--reserve-ownership"; do
    var="${fc%%:*}"; label="${fc#*:}"
    if [[ "${!var}" == true ]]; then
      echo "Error: --incremental cannot be combined with ${label}." >&2; exit 2
    fi
  done
fi
if [[ "${RESERVE_OWNERSHIP}" == true && "${PLAN_ONLY}" == true ]]; then
  echo "Error: --reserve-ownership cannot be combined with --plan-only." >&2; exit 2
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
CALLER_SCHED_SET=$([[ -n "${PORTAL_SCHEDULES_PAUSED+x}" ]] && echo true || echo false)
CALLER_TF_SCHED_SET=$([[ -n "${TF_VAR_schedules_paused+x}" ]] && echo true || echo false)
CALLER_TF_SCHED="${TF_VAR_schedules_paused:-}"
CALLER_TF_INTAKE_SET=$([[ -n "${TF_VAR_intake_enabled+x}" ]] && echo true || echo false)
CALLER_TF_INTAKE="${TF_VAR_intake_enabled:-}"
CALLER_TF_REV_SET=$([[ -n "${TF_VAR_mcp_catalog_revision+x}" ]] && echo true || echo false)
CALLER_TF_REV="${TF_VAR_mcp_catalog_revision:-}"
CALLER_TF_QUEUE_SET=$([[ -n "${TF_VAR_work_queue_name+x}" ]] && echo true || echo false)
CALLER_TF_QUEUE="${TF_VAR_work_queue_name:-}"

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
INSTANCE="${RETCON_SPANNER_INSTANCE:?Set RETCON_SPANNER_INSTANCE to your Cloud Spanner instance ID}"
DATABASE="${RETCON_PORTAL_DATABASE:-support-portal}"
NAME_PREFIX="${RETCON_PORTAL_PREFIX:-portal}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
BUILD_SA="${RETCON_BUILD_SA:-retcon-build@${PROJECT}.iam.gserviceaccount.com}"
TFSTATE_BUCKET="${RETCON_TFSTATE_BUCKET:-${PROJECT}-retcon-tfstate}"
DEFAULT_PORTAL_PREFIX="retcon/support-portal"
PORTAL_PREFIX="${RETCON_TFSTATE_PREFIX-${DEFAULT_PORTAL_PREFIX}}"
STATE_DIR="$(deploy_resolve_path "${CALLER_PWD}" "$(deploy_state_dir)")"
OWNERSHIP_FILE=""
if [[ -n "${RETCON_OWNERSHIP_FILE:-}" ]]; then
  OWNERSHIP_FILE="$(deploy_resolve_path "${CALLER_PWD}" "${RETCON_OWNERSHIP_FILE}")"
fi
ENABLE_IAP="${PORTAL_ENABLE_IAP:-true}"
ALLOW_WEB_IMPERSONATION="${PORTAL_ALLOW_WEB_IMPERSONATION:-false}"
if [[ -n "${PORTAL_WORKER_INSTANCES+x}" ]]; then
  echo "Error: PORTAL_WORKER_INSTANCES is no longer supported; the drift detector worker pool was removed in M12 (D36). Unset it." >&2; exit 1
fi
SCHEDULES_PAUSED="${PORTAL_SCHEDULES_PAUSED:-false}"
deploy_validate_bool "${ENABLE_IAP}" "PORTAL_ENABLE_IAP"
deploy_validate_bool "${ALLOW_WEB_IMPERSONATION}" "PORTAL_ALLOW_WEB_IMPERSONATION"
deploy_validate_bool "${SCHEDULES_PAUSED}" "PORTAL_SCHEDULES_PAUSED"
deploy_validate_state_prefix "${PORTAL_PREFIX}" "RETCON_TFSTATE_PREFIX" "retcon/runtime"

ISOLATED_STATE=false
if [[ "${PORTAL_PREFIX}" != "${DEFAULT_PORTAL_PREFIX}" ]]; then
  ISOLATED_STATE=true
  deploy_validate_state_prefix "${PORTAL_PREFIX}" "RETCON_TFSTATE_PREFIX" "${DEFAULT_PORTAL_PREFIX}"
  if [[ ! "${NAME_PREFIX}" =~ ^[a-z][a-z0-9-]{1,14}$ || "${NAME_PREFIX}" == "portal" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') requires an explicit non-default RETCON_PORTAL_PREFIX matching ^[a-z][a-z0-9-]{1,14}$ (got '${NAME_PREFIX}')." >&2
    exit 2
  fi
  if [[ ! "${DATABASE}" =~ ^[a-z][a-z0-9-]{0,28}[a-z0-9]$ || "${DATABASE}" == "support-portal" ]]; then
    echo "Error: isolated RETCON_TFSTATE_PREFIX ('${PORTAL_PREFIX}') requires an explicit non-default RETCON_PORTAL_DATABASE matching ^[a-z][a-z0-9-]{0,28}[a-z0-9]$ (got '${DATABASE}')." >&2
    exit 2
  fi
  deploy_check_tf_var_conflict "project_id" "${CALLER_TF_PROJECT_SET}" "${CALLER_TF_PROJECT}" "${PROJECT}"
  deploy_check_tf_var_conflict "region" "${CALLER_TF_REGION_SET}" "${CALLER_TF_REGION}" "${REGION}"
  deploy_check_tf_var_conflict "name_prefix" "${CALLER_TF_PREFIX_SET}" "${CALLER_TF_PREFIX}" "${NAME_PREFIX}"
  deploy_check_tf_var_conflict "spanner_instance" "${CALLER_TF_INSTANCE_SET}" "${CALLER_TF_INSTANCE}" "${INSTANCE}"
  deploy_check_tf_var_conflict "spanner_database" "${CALLER_TF_DATABASE_SET}" "${CALLER_TF_DATABASE}" "${DATABASE}"
  PORTAL_TF_DATA_DIR="$(deploy_tf_data_dir "${STATE_DIR}" "support-portal" "${PORTAL_PREFIX}" "${TFSTATE_BUCKET}")"
  export TF_DATA_DIR="${PORTAL_TF_DATA_DIR}"
elif [[ "${RESERVE_OWNERSHIP}" == true ]]; then
  echo "Error: --reserve-ownership may only be used with a non-default isolated RETCON_TFSTATE_PREFIX." >&2
  exit 2
fi

export CLOUDSDK_CORE_PROJECT="${PROJECT}"

deploy_init_tmp
trap deploy_cleanup EXIT

INVOKER_EMAIL="$(deploy_resolve_invoker_email)"
STAFF_USERS="${PORTAL_STAFF_USERS:-${INVOKER_EMAIL}}"
STAFF_JSON="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${STAFF_USERS}")"
OPERATOR_JSON="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${PORTAL_OPERATOR_USERS:-${STAFF_USERS}}")"
SUPERVISOR_JSON="$(python3 "${DEPLOY_PLAN_PY}" emails-from-csv "${PORTAL_SUPERVISOR_EMAILS:-${INVOKER_EMAIL}}")"
EXTRA_INVOKERS_JSON="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${INVOKER_EMAIL}")"
SEED_IMPERSONATE_SA="${PORTAL_SEED_IMPERSONATE_SA:-}"
SEED_INVOKERS_RAW="${PORTAL_SEED_INVOKERS-${SEED_IMPERSONATE_SA:-${INVOKER_EMAIL}}}"
SEED_INVOKERS_JSON="$(python3 "${DEPLOY_PLAN_PY}" principals-from-csv "${SEED_INVOKERS_RAW}")"

if [[ "${PLAN_ONLY}" != true && "${SKIP_BUILD}" == true ]]; then
  portal_load_py validate-images --stack support-portal
fi

BUILD_DIR="${REPO_ROOT}/infra/terraform/live/build"
PORTAL_DIR="${SCRIPT_DIR}/terraform/live/support-portal"
SCOPE_ARGS=(
  --stack support-portal --backend "gs://${TFSTATE_BUCKET}/${PORTAL_PREFIX}"
  --project "${PROJECT}" --region "${REGION}" --repository "${AR_REPO}"
  --state-dir "${STATE_DIR}" --repo-root "${REPO_ROOT}"
)
MARKER_ARGS=(
  --state-dir "${STATE_DIR}" --backend-bucket "${TFSTATE_BUCKET}" --backend-prefix "${PORTAL_PREFIX}"
  --project "${PROJECT}" --region "${REGION}" --name-prefix "${NAME_PREFIX}"
  --spanner-instance "${INSTANCE}" --spanner-database "${DATABASE}"
)

OWNERSHIP_EXISTS=false
OWNERSHIP_STATUS=""
OWNERSHIP_PATH=""
OWNERSHIP_LOC_ARGS=()
OWNERSHIP_BASE_ARGS=()
PRE_OWNERSHIP_EXTRAS_JSON="{}"
PRE_OWNERSHIP_PARTIAL_ARGS=()
if [[ "${ISOLATED_STATE}" == true ]]; then
  PORTAL_DATABASES_JSON="$(python3 - "${PROJECT}" "${INSTANCE}" "${DATABASE}" <<'PY'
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
    --instance "${INSTANCE}"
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
fi

# Exclude operational vars so pause/resume and custom queue preservation are checked against live TF outputs.
SETTINGS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-settings.XXXXXX")"
python3 "${DEPLOY_PLAN_PY}" write-settings --out "${SETTINGS_FILE}" \
  --exclude-tf-var project_id --exclude-tf-var region --exclude-tf-var spanner_instance \
  --exclude-tf-var spanner_database --exclude-tf-var name_prefix --exclude-tf-var enable_iap \
  --exclude-tf-var staff_iap_members --exclude-tf-var supervisor_emails --exclude-tf-var operator_iap_members \
  --exclude-tf-var extra_invokers --exclude-tf-var seed_invokers --exclude-tf-var allow_web_impersonation \
  --exclude-tf-var schedules_paused --exclude-tf-var intake_enabled \
  --exclude-tf-var mcp_catalog_revision --exclude-tf-var work_queue_name --exclude-tf-var controlplane_image \
  --exclude-tf-var dashboard_image --exclude-tf-var mcp_image --exclude-tf-var portal_backend_image \
  --exclude-tf-var portal_web_image \
  --kv "project=${PROJECT}" --kv "region=${REGION}" --kv "spanner_instance=${INSTANCE}" \
  --kv "spanner_database=${DATABASE}" --kv "name_prefix=${NAME_PREFIX}" --kv "ar_repo=${AR_REPO}" \
  --kv "build_bucket=${BUILD_BUCKET}" --kv "enable_iap=${ENABLE_IAP}" --kv "staff_iap_members=${STAFF_JSON}" \
  --kv "operator_iap_members=${OPERATOR_JSON}" --kv "supervisor_emails=${SUPERVISOR_JSON}" \
  --kv "extra_invokers=${EXTRA_INVOKERS_JSON}" --kv "seed_invokers=${SEED_INVOKERS_JSON}" \
  --kv "allow_web_impersonation=${ALLOW_WEB_IMPERSONATION}" --kv "portal_max_slots=${PORTAL_MAX_SLOTS:-}"

export TF_VAR_project_id="${PROJECT}" TF_VAR_region="${REGION}" \
  TF_VAR_spanner_instance="${INSTANCE}" TF_VAR_spanner_database="${DATABASE}" \
  TF_VAR_name_prefix="${NAME_PREFIX}" TF_VAR_enable_iap="${ENABLE_IAP}" \
  TF_VAR_staff_iap_members="${STAFF_JSON}" TF_VAR_supervisor_emails="${SUPERVISOR_JSON}" \
  TF_VAR_operator_iap_members="${OPERATOR_JSON}" TF_VAR_extra_invokers="${EXTRA_INVOKERS_JSON}" \
  TF_VAR_seed_invokers="${SEED_INVOKERS_JSON}" TF_VAR_allow_web_impersonation="${ALLOW_WEB_IMPERSONATION}"

init_portal() { deploy_tf_init "${PORTAL_DIR}" "${TFSTATE_BUCKET}" "${PORTAL_PREFIX}"; }
portal_check_database_absent() {
  local project="$1" instance="$2" database="$3" out_file err_file rc=0
  out_file="$(mktemp "${DEPLOY_TMP_DIR}/spanner-db-out.XXXXXX")"
  err_file="$(mktemp "${DEPLOY_TMP_DIR}/spanner-db-err.XXXXXX")"
  gcloud spanner databases describe "${database}" \
    --instance="${instance}" \
    --project="${project}" \
    --quiet >"${out_file}" 2>"${err_file}" || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    rm -f "${out_file}" "${err_file}"
    echo "Error: isolated reserved portal stack requires a non-existent database '${instance}/${database}' (refusing to adopt an existing unowned database)." >&2
    return 1
  fi
  if ! grep -q '[^[:space:]]' "${out_file}" && grep -qiE 'not[_ ]found' "${err_file}"; then
    rm -f "${out_file}" "${err_file}"
    return 0
  fi
  echo "Error: unable to verify absence of Spanner database '${instance}/${database}' (gcloud exit ${rc}):" >&2
  cat "${err_file}" >&2
  rm -f "${out_file}" "${err_file}"
  return 1
}
preserve_queue() {
  if [[ -z "${TF_VAR_work_queue_name:-}" && -n "${EXISTING_QUEUE}" && "${EXISTING_QUEUE}" != "${NAME_PREFIX}-work" ]]; then
    export TF_VAR_work_queue_name="${EXISTING_QUEUE}"
  fi
}
ensure_ownership_active() {
  if [[ "${ISOLATED_STATE}" == true && "${OWNERSHIP_STATUS}" == "reserved" ]]; then
    deploy_load_py ownership transition "${OWNERSHIP_LOC_ARGS[@]}" --to active --kv
  fi
}
verify_portal_plan_ownership() {
  local label="$1"
  [[ "${ISOLATED_STATE}" == true ]] || return 0
  local own_err=""
  if ! own_err="$(python3 "${DEPLOY_PLAN_PY}" ownership check-plan "${OWNERSHIP_LOC_ARGS[@]}" \
    --plan-json "${DEPLOY_LAST_PLAN_JSON}" --mode deploy 2>&1 >/dev/null)"; then
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    DEPLOY_LAST_PLAN_FILE=""
    DEPLOY_LAST_PLAN_JSON=""
    DEPLOY_LAST_PLAN_HAS_CHANGES=false
    echo "Error: ${label} for demo/infra/terraform/live/support-portal failed ownership verification:" >&2
    printf '%s\n' "${own_err}" >&2
    return 1
  fi
}
run_evaluate() {
  python3 "${PORTAL_INPUTS_PY}" evaluate "${SCOPE_ARGS[@]}" \
    --live-outputs-file "$1" --settings-file "${SETTINGS_FILE}" > "$2" || return $?
  portal_load_py inspect-eval "$2"
}
run_bootstrap() {
  (
    cd "${REPO_ROOT}/demo"
    RETCON_SPANNER_PROJECT="${PROJECT}" RETCON_SPANNER_INSTANCE="${INSTANCE}" \
      RETCON_DATABASE="${DATABASE}" PORTAL_MAX_SLOTS="${PORTAL_MAX_SLOTS:-${TF_VAR_max_concurrent_dispatches:-20}}" \
      uv run retcon-portal-bootstrap "$@"
  )
}
mint_seed_token() {
  local audience="${1%/}"
  if [[ -n "${SEED_IMPERSONATE_SA}" ]]; then
    gcloud auth print-identity-token \
      --impersonate-service-account="${SEED_IMPERSONATE_SA}" \
      --audiences="${audience}" \
      --include-email
  else
    gcloud auth print-identity-token
  fi
}

if [[ "${PLAN_ONLY}" == true ]]; then
  echo "[plan-only] Read-only preview for demo/infra/terraform/live/support-portal (no provisioning, build, bootstrap, or apply)."
  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "${PRE_OWNERSHIP_EXTRAS_JSON}" "${PRE_OWNERSHIP_PARTIAL_ARGS[@]}" \
      --expect-status reserved,active,destroying --allow-missing --kv
    if [[ "${OWNERSHIP_EXISTS}" == true ]]; then
      echo "  ownership: verified (status=${OWNERSHIP_STATUS}, path=${OWNERSHIP_PATH})"
    else
      echo "  ownership: none (preview only; pass --reserve-ownership or run 'deploy_plan.py ownership reserve' before mutating)"
    fi
  fi
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./demo/infra/portal-deploy.sh"
  init_portal
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-out.XXXXXX")"
  deploy_tf_read_outputs_file "${PORTAL_DIR}" "${OUT_FILE}"
  portal_load_py resolve-preview --stack support-portal --outputs-file "${OUT_FILE}"
  preserve_queue
  if [[ "${ISOLATED_STATE}" == true && "${OWNERSHIP_EXISTS}" == true ]]; then
    if [[ "${CALLER_TF_QUEUE_SET}" == true || -n "${EXISTING_QUEUE}" ]]; then
      PREVIEW_QUEUE="${CALLER_TF_QUEUE:-${EXISTING_QUEUE:-${NAME_PREFIX}-work}}"
      deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
        --extras-json "$(portal_extras_json "${PREVIEW_QUEUE}")" \
        --expect-status reserved,active,destroying --outputs-file "${OUT_FILE}" --kv
    else
      deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
        --extras-json "{}" --allow-partial-extras \
        --expect-status reserved,active,destroying --outputs-file "${OUT_FILE}" --kv
    fi
  fi
  deploy_print_preview_images

  EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-eval.XXXXXX")"
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
  deploy_print_eval_summary
  if [[ -n "${LEGACY_MISSING_CSV}" ]]; then
    echo "Note: stack is missing newer Terraform output(s): ${LEGACY_MISSING_CSV} (run a reviewed full deploy before using --incremental)."
  fi

  portal_load_py catalog-marker read "${MARKER_ARGS[@]}"
  PLANNED_REV="${CURRENT_REV}"
  HAS_PENDING_REFRESH=$([[ -z "${CURRENT_REV}" ]] && echo true || echo false)
  if [[ "${MARKER_EXISTS}" == true ]]; then
    if [[ "${MARKER_CORRUPT}" == true ]]; then
      echo "Catalog refresh: PENDING (corrupt/unreadable marker; full rollout will refresh portal-mcp; not modified in --plan-only)."
      HAS_PENDING_REFRESH=true
    elif [[ "${MARKER_STATUS}" == "pending" && -n "${MARKER_TARGET}" && "${MARKER_TARGET}" == "${CURRENT_REV}" ]]; then
      echo "Catalog refresh: converged (stale pending marker already matches live revision '${CURRENT_REV}'; not modified in --plan-only)."
    elif [[ "${MARKER_STATUS}" == "pending" ]]; then
      echo "Catalog refresh: PENDING (status=pending, base='${MARKER_BASE}', target='${MARKER_TARGET}'; full rollout applies before enabling intake)."
      HAS_PENDING_REFRESH=true
      [[ -n "${MARKER_TARGET}" ]] && PLANNED_REV="${MARKER_TARGET}"
    else
      echo "Catalog refresh: PENDING (status=applying, base='${MARKER_BASE}'; interrupted retcon apply — full rollout will re-apply and compute next revision)."
      HAS_PENDING_REFRESH=true
    fi
  fi
  PLAN_INIT="false"
  if [[ "${SKIP_BOOTSTRAP}" == true && "${ENABLE_INTAKE_FLAG}" == true && "${CURRENT_INTAKE}" == true && "${HAS_PENDING_REFRESH}" == false ]]; then
    PLAN_INIT="true"
  fi
  PLAN_FINAL="true"
  [[ "${SKIP_BOOTSTRAP}" == true && "${ENABLE_INTAKE_FLAG}" != true ]] && PLAN_FINAL="false"

  echo "Effective work queue: ${TF_VAR_work_queue_name:-${NAME_PREFIX}-work}"
  echo "Effective mcp_catalog_revision: ${PLANNED_REV:-<unset>}"
  echo "Staged intake transition: current=${CURRENT_INTAKE} -> stage1=${PLAN_INIT} -> final=${PLAN_FINAL}"
  [[ "${CURRENT_PAUSED}" != "${SCHEDULES_PAUSED}" ]] && echo "Schedule transition: current=${CURRENT_PAUSED} -> planned=${SCHEDULES_PAUSED}"

  export TF_VAR_mcp_catalog_revision="${PLANNED_REV}" TF_VAR_intake_enabled="${PLAN_FINAL}" TF_VAR_schedules_paused="${SCHEDULES_PAUSED}"
  deploy_tf_plan_preview "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal"
  exit 0
fi

if [[ "${INCREMENTAL}" == true ]]; then
  echo "[incremental] Checking eligibility for demo/infra/terraform/live/support-portal..."
  if [[ "${ISOLATED_STATE}" == true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "${PRE_OWNERSHIP_EXTRAS_JSON}" "${PRE_OWNERSHIP_PARTIAL_ARGS[@]}" \
      --expect-status active --kv
  fi
  portal_load_py catalog-marker read "${MARKER_ARGS[@]}"
  if [[ "${MARKER_EXISTS}" == true ]]; then
    echo "Error: incremental rollout blocked — pending/interrupted MCP catalog refresh (status=${MARKER_STATUS:-corrupt}, target='${MARKER_TARGET}', marker=${MARKER_PATH})." >&2
    echo "Run a full deployment to finish and clear the catalog refresh: ./demo/infra/portal-deploy.sh" >&2
    exit 1
  fi

  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./demo/infra/portal-deploy.sh"
  init_portal
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-out.XXXXXX")"
  deploy_tf_read_outputs_file "${PORTAL_DIR}" "${OUT_FILE}"
  portal_load_py inspect-live --stack support-portal --outputs-file "${OUT_FILE}" --require-all

  if [[ "${ISOLATED_STATE}" == true ]]; then
    INC_QUEUE="${CALLER_TF_QUEUE:-${EXISTING_QUEUE:-${NAME_PREFIX}-work}}"
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "$(portal_extras_json "${INC_QUEUE}")" \
      --expect-status active --outputs-file "${OUT_FILE}" --kv
  fi

  if [[ -z "${CURRENT_REV}" ]]; then
    echo "Error: incremental rollout blocked — Terraform output mcp_catalog_revision is empty. Run ./demo/infra/portal-deploy.sh first." >&2; exit 1
  fi
  if [[ -n "${LIVE_INSTANCE}" && "${LIVE_INSTANCE}" != "${INSTANCE}" ]] || [[ -n "${LIVE_DATABASE}" && "${LIVE_DATABASE}" != "${DATABASE}" ]]; then
    echo "Error: incremental rollout blocked — spanner_instance/spanner_database mismatch with live outputs. Run ./demo/infra/portal-deploy.sh." >&2; exit 1
  fi
  if [[ "${CALLER_SCHED_SET}" == true && "${SCHEDULES_PAUSED}" != "${CURRENT_PAUSED}" ]] \
    || [[ "${CALLER_TF_SCHED_SET}" == true && "${CALLER_TF_SCHED}" != "${CURRENT_PAUSED}" ]]; then
    echo "Error: cannot change schedules_paused (${CURRENT_PAUSED} -> requested) in --incremental mode. Omit PORTAL_SCHEDULES_PAUSED to preserve live state." >&2; exit 1
  fi
  if [[ "${CALLER_TF_INTAKE_SET}" == true && "${CALLER_TF_INTAKE}" != "${CURRENT_INTAKE}" ]]; then
    echo "Error: cannot change TF_VAR_intake_enabled in --incremental mode. Run ./demo/infra/portal-deploy.sh." >&2; exit 1
  fi
  if [[ "${CALLER_TF_REV_SET}" == true && "${CALLER_TF_REV}" != "${CURRENT_REV}" ]]; then
    echo "Error: cannot change TF_VAR_mcp_catalog_revision in --incremental mode. Run ./demo/infra/portal-deploy.sh." >&2; exit 1
  fi
  if [[ "${CALLER_TF_QUEUE_SET}" == true && "${CALLER_TF_QUEUE:-${NAME_PREFIX}-work}" != "${EXISTING_QUEUE}" ]]; then
    echo "Error: cannot change TF_VAR_work_queue_name in --incremental mode. Run ./demo/infra/portal-deploy.sh." >&2; exit 1
  fi

  EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-eval.XXXXXX")"
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
  if [[ "${EVAL_ELIGIBLE}" != true ]]; then
    echo "Error: --incremental rollout is not eligible for demo/infra/terraform/live/support-portal:" >&2
    deploy_print_eval_summary >&2
    echo "No builds or infrastructure changes were run. Run a full deployment instead: ./demo/infra/portal-deploy.sh" >&2
    exit 1
  fi

  preserve_queue
  export TF_VAR_mcp_catalog_revision="${CURRENT_REV}" TF_VAR_intake_enabled="${CURRENT_INTAKE}" TF_VAR_schedules_paused="${CURRENT_PAUSED}"
  INC_SUFFIX="; intake_enabled=${CURRENT_INTAKE}, schedules_paused=${CURRENT_PAUSED}, queue=${EXISTING_QUEUE}"
  INC_DIGESTS_FILE="" INC_FINGERPRINTS_FILE=""
  if [[ -n "${EVAL_BUILD_CSV}" ]]; then
    INC_DIGESTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/digests.XXXXXX")"
    INC_FINGERPRINTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/fingerprints.XXXXXX")"
    echo "[incremental] Building changed image(s): ${EVAL_BUILD_CSV} (concurrency=${BUILD_CONCURRENCY})..."
    portal_run_build "${BUILD_CONCURRENCY}" "${INC_DIGESTS_FILE}" "${INC_FINGERPRINTS_FILE}" --images "${EVAL_BUILD_CSV}"
    portal_load_py merge-images --current-json "${CURRENT_IMAGES_JSON}" --built-file "${INC_DIGESTS_FILE}"
  else
    echo "[incremental] All support-portal images match verified baseline; skipping Cloud Build (0 builds)."
    portal_load_py merge-images --current-json "${CURRENT_IMAGES_JSON}"
  fi

  deploy_tf_plan_capture "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal"
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" != true ]]; then
    if [[ -n "${CHANGED_CSV}" ]]; then
      echo "Error: image digest(s) changed (${CHANGED_CSV}) but terraform plan reported no changes." >&2
      echo "Refusing to update baseline. Run a full deployment to inspect state: ./demo/infra/portal-deploy.sh" >&2
      exit 1
    fi
    if [[ -n "${EVAL_BUILD_CSV}" ]]; then
      portal_record_write "${EVAL_FILE}" "${INC_DIGESTS_FILE}" "${INC_FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
      echo "Incremental support-portal rollout: no-op (rebuilt ${EVAL_BUILD_CSV} produced identical digest(s); 0 applies)."
    else
      echo "Incremental support-portal rollout: no-op (0 builds, 0 applies${INC_SUFFIX})."
    fi
    exit 0
  fi

  if ! verify_portal_plan_ownership "incremental rollout saved Terraform plan"; then
    echo "No resources were modified. Review the plan above and run a full deployment instead: ./demo/infra/portal-deploy.sh" >&2
    exit 1
  fi

  INC_CHECK_ERR=""
  if ! INC_CHECK_ERR="$(python3 "${PORTAL_PLAN_PY}" check-incremental "${DEPLOY_LAST_PLAN_JSON}" \
    --stack support-portal \
    --current-images-json "${CURRENT_IMAGES_JSON}" \
    --expected-images-json "${EXPECTED_IMAGES_JSON}" \
    --changed-images-json "${CHANGED_IMAGES_JSON}" 2>&1 >/dev/null)"; then
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    echo "Error: incremental rollout aborted — saved Terraform plan for demo/infra/terraform/live/support-portal contains disallowed or unexpected changes:" >&2
    printf '%s\n' "${INC_CHECK_ERR}" >&2
    echo "No resources were modified. Review the plan above and run a full deployment instead: ./demo/infra/portal-deploy.sh" >&2
    exit 1
  fi
  rm -f "${DEPLOY_LAST_PLAN_JSON}"
  DEPLOY_LAST_PLAN_JSON=""

  # Mark baseline pending strictly after plan validation succeeds and right before apply.
  python3 "${PORTAL_INPUTS_PY}" record-begin "${SCOPE_ARGS[@]}" >/dev/null
  deploy_tf_apply_saved "${PORTAL_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
  portal_record_write "${EVAL_FILE}" "${INC_DIGESTS_FILE}" "${INC_FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
  echo ""
  echo "Incremental support-portal deployment complete (updated images: ${CHANGED_CSV}${INC_SUFFIX})."
  exit 0
fi

# Full deployment
export TF_VAR_schedules_paused="${SCHEDULES_PAUSED}"
PORTAL_PRE_INITED=false
OUT_FILE=""

if [[ "${ISOLATED_STATE}" == true ]]; then
  echo "[1/7] Verifying existing Terraform state bucket 'gs://${TFSTATE_BUCKET}', shared build infrastructure, and ownership (isolated run)..."
  if [[ "${RESERVE_OWNERSHIP}" != true ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "${PRE_OWNERSHIP_EXTRAS_JSON}" "${PRE_OWNERSHIP_PARTIAL_ARGS[@]}" \
      --expect-status reserved,active --kv
  fi
  deploy_check_state_bucket_exists "${PROJECT}" "${TFSTATE_BUCKET}" "./demo/infra/portal-deploy.sh"
  deploy_check_shared_build_infra_exists "${PROJECT}" "${REGION}" "${AR_REPO}" "${BUILD_BUCKET}" "${BUILD_SA}"
  if [[ "${RESERVE_OWNERSHIP}" == true ]]; then
    RESERVE_QUEUE="${CALLER_TF_QUEUE:-${NAME_PREFIX}-work}"
    deploy_check_state_prefix_absent "${PROJECT}" "${TFSTATE_BUCKET}" "${PORTAL_PREFIX}"
    if [[ "${SKIP_BOOTSTRAP}" != true ]]; then
      portal_check_database_absent "${PROJECT}" "${INSTANCE}" "${DATABASE}"
    fi
    deploy_load_py ownership reserve "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "$(portal_extras_json "${RESERVE_QUEUE}")" --kv
  elif [[ "${OWNERSHIP_STATUS}" == "reserved" ]]; then
    deploy_check_state_prefix_absent "${PROJECT}" "${TFSTATE_BUCKET}" "${PORTAL_PREFIX}"
    if [[ "${SKIP_BOOTSTRAP}" != true ]]; then
      portal_check_database_absent "${PROJECT}" "${INSTANCE}" "${DATABASE}"
    fi
  fi
  init_portal
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-out.XXXXXX")"
  deploy_tf_read_outputs_file "${PORTAL_DIR}" "${OUT_FILE}"
  portal_load_py inspect-live --stack support-portal --outputs-file "${OUT_FILE}"
  PORTAL_PRE_INITED=true
  if [[ "${OWNERSHIP_STATUS}" == "reserved" ]]; then
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "$(portal_extras_json "${CALLER_TF_QUEUE:-${NAME_PREFIX}-work}")" \
      --expect-status reserved --outputs-file "${OUT_FILE}" --kv
    deploy_check_tf_state_empty "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal"
  else
    FULL_QUEUE="${CALLER_TF_QUEUE:-${EXISTING_QUEUE:-${NAME_PREFIX}-work}}"
    deploy_load_py ownership verify "${OWNERSHIP_BASE_ARGS[@]}" \
      --extras-json "$(portal_extras_json "${FULL_QUEUE}")" \
      --expect-status active --outputs-file "${OUT_FILE}" --kv
  fi
else
  echo "[1/7] Ensuring Terraform state bucket 'gs://${TFSTATE_BUCKET}', IAP identity, and build root..."
  deploy_ensure_state_bucket_and_iap "${PROJECT}" "${REGION}" "${TFSTATE_BUCKET}"
  if ! gcloud artifacts repositories describe "${AR_REPO}" --location="${REGION}" --project="${PROJECT}" --quiet >/dev/null 2>&1; then
    echo "Artifact Registry repo '${AR_REPO}' not found; guard-applying infra/terraform/live/build..."
    deploy_apply_build_root "${BUILD_DIR}" "${PROJECT}" "${REGION}" "${AR_REPO}" "${BUILD_BUCKET}" "${TFSTATE_BUCKET}" "${ALLOW_DELETIONS}"
  fi
fi

echo "[2/7] Resolving container image digests..."
DIGESTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/digests.XXXXXX")"
FINGERPRINTS_FILE="$(mktemp "${DEPLOY_TMP_DIR}/fingerprints.XXXXXX")"
if [[ "${SKIP_BUILD}" == true ]]; then
  echo "Using caller-supplied immutable image digests (--skip-build)."
else
  portal_run_build "${BUILD_CONCURRENCY}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" --with-portal
  portal_load_py extract-built --stack support-portal --digests-file "${DIGESTS_FILE}"
fi

FIRST_BOOTSTRAP=false
echo "[3/7] Checking/bootstrapping isolated Spanner database '${INSTANCE}/${DATABASE}'..."
if [[ "${SKIP_BOOTSTRAP}" == true ]]; then
  echo "Skipping bootstrap (--skip-bootstrap)."
elif gcloud spanner databases describe "${DATABASE}" --instance="${INSTANCE}" --project="${PROJECT}" --quiet >/dev/null 2>&1; then
  echo "Database '${INSTANCE}/${DATABASE}' already exists; verifying ownership via retcon-portal-bootstrap --seed-only..."
  ensure_ownership_active
  run_bootstrap --seed-only
else
  FIRST_BOOTSTRAP=true
  ensure_ownership_active
  run_bootstrap
fi

echo "[4/7] Applying Terraform root (demo/infra/terraform/live/support-portal)..."
if [[ "${PORTAL_PRE_INITED}" != true ]]; then
  init_portal
  OUT_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-out.XXXXXX")"
  deploy_tf_read_outputs_file "${PORTAL_DIR}" "${OUT_FILE}"
  portal_load_py inspect-live --stack support-portal --outputs-file "${OUT_FILE}"
fi
preserve_queue

EVAL_FILE="$(mktemp "${DEPLOY_TMP_DIR}/portal-eval.XXXXXX")"
CAN_WRITE_BASELINE=true
if [[ "${SKIP_BUILD}" == true ]]; then
  CAN_WRITE_BASELINE=false
else
  run_evaluate "${OUT_FILE}" "${EVAL_FILE}"
  if [[ "${SKIP_BOOTSTRAP}" == true && "${EVAL_SKIP_BOOTSTRAP_OK}" != true ]]; then
    CAN_WRITE_BASELINE=false
  fi
fi

BASELINE_MUTATED=false
begin_baseline_mutation() {
  [[ "${BASELINE_MUTATED}" == true ]] && return 0
  BASELINE_MUTATED=true
  local sub=$([[ "${CAN_WRITE_BASELINE}" == true ]] && echo record-begin || echo record-clear)
  python3 "${PORTAL_INPUTS_PY}" "${sub}" "${SCOPE_ARGS[@]}" >/dev/null
}
apply_portal_guarded() {
  deploy_tf_plan_guarded "${PORTAL_DIR}" "demo/infra/terraform/live/support-portal" "${ALLOW_DELETIONS}"
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == true ]]; then
    verify_portal_plan_ownership "saved Terraform plan" || return 1
    begin_baseline_mutation
    ensure_ownership_active
    deploy_tf_apply_saved "${PORTAL_DIR}" "${DEPLOY_LAST_PLAN_FILE}"
  fi
  [[ -n "${DEPLOY_LAST_PLAN_JSON}" ]] && rm -f "${DEPLOY_LAST_PLAN_JSON}"
  DEPLOY_LAST_PLAN_JSON=""
}

# Read any prior catalog-refresh marker; remove stale pending marker matching live revision.
portal_load_py catalog-marker read "${MARKER_ARGS[@]}"
PRIOR_STATUS="" PRIOR_TARGET=""
if [[ "${MARKER_EXISTS}" == true ]]; then
  if [[ "${MARKER_CORRUPT}" == true ]]; then
    PRIOR_STATUS="applying"
  elif [[ "${MARKER_STATUS}" == "pending" && -n "${MARKER_TARGET}" && "${MARKER_TARGET}" == "${CURRENT_REV}" ]]; then
    python3 "${PORTAL_PLAN_PY}" catalog-marker clear "${MARKER_ARGS[@]}"
  else
    PRIOR_STATUS="${MARKER_STATUS}"
    PRIOR_TARGET="${MARKER_TARGET}"
  fi
fi

INITIAL_INTAKE="false"
if [[ "${FIRST_BOOTSTRAP}" == false && "${SKIP_BOOTSTRAP}" == true && "${ENABLE_INTAKE_FLAG}" == true && "${CURRENT_INTAKE}" == true && -z "${PRIOR_STATUS}" && -n "${CURRENT_REV}" ]]; then
  INITIAL_INTAKE="true"
fi
export TF_VAR_mcp_catalog_revision="${CURRENT_REV}" TF_VAR_intake_enabled="${INITIAL_INTAKE}"
CURRENT_APPLIED_INTAKE="${INITIAL_INTAKE}"
apply_portal_guarded

LATEST_OUT="${OUT_FILE}"
if [[ "${DEPLOY_LAST_APPLY_CHANGED}" == true ]]; then
  LATEST_OUT="$(mktemp "${DEPLOY_TMP_DIR}/portal-post-init-out.XXXXXX")"
  deploy_tf_read_outputs_file "${PORTAL_DIR}" "${LATEST_OUT}"
fi
deploy_load_py read-outputs "${LATEST_OUT}" "queue_name,mcp_catalog_revision"
QUEUE_NAME="${OUT_QUEUE_NAME}"
[[ -n "${QUEUE_NAME}" ]] || { echo "Error: Terraform output 'queue_name' is empty." >&2; exit 1; }
CURRENT_REV="${OUT_MCP_CATALOG_REVISION}"

echo "[5/7] Applying demo/infra/support-portal.example.yaml via 'retcon apply --apply --json'..."
ensure_ownership_active
begin_baseline_mutation
python3 "${PORTAL_PLAN_PY}" catalog-marker write "${MARKER_ARGS[@]}" --status applying --base-revision "${CURRENT_REV}" --target-revision ""

APPLY_JSON="$(mktemp "${DEPLOY_TMP_DIR}/retcon-apply.XXXXXX")"
if ! (
  cd "${REPO_ROOT}/controlplane"
  RETCON_SPANNER_PROJECT="${PROJECT}" RETCON_SPANNER_INSTANCE="${INSTANCE}" RETCON_PORTAL_DATABASE="${DATABASE}" \
    go run ./cmd/retcon apply -f "${SCRIPT_DIR}/support-portal.example.yaml" --apply --json > "${APPLY_JSON}"
); then
  echo "Error: 'retcon apply --apply --json' failed; leaving catalog-refresh marker intact." >&2; exit 1
fi
if ! portal_load_py catalog-decide --apply-json-file "${APPLY_JSON}" --current-revision "${CURRENT_REV}" \
  --prior-marker-status "${PRIOR_STATUS}" --prior-marker-target "${PRIOR_TARGET}"; then
  echo "Error: failed to parse 'retcon apply --apply --json' output; leaving catalog-refresh marker intact." >&2; exit 1
fi

if [[ "${REFRESH_NEEDED}" == false ]]; then
  echo "MCP catalog unchanged; keeping mcp_catalog_revision='${CURRENT_REV}'."
  python3 "${PORTAL_PLAN_PY}" catalog-marker clear "${MARKER_ARGS[@]}"
else
  echo "MCP catalog refresh required: '${CURRENT_REV:-<unset>}' -> '${TARGET_REV}'."
  python3 "${PORTAL_PLAN_PY}" catalog-marker write "${MARKER_ARGS[@]}" --status pending --base-revision "${CURRENT_REV}" --target-revision "${TARGET_REV}"
fi

echo "[6/7] Applying MCP catalog refresh (if needed) and seeding catalog data..."
if [[ "${TARGET_REV}" != "${CURRENT_REV}" ]]; then
  export TF_VAR_mcp_catalog_revision="${TARGET_REV}" TF_VAR_intake_enabled="false"
  CURRENT_APPLIED_INTAKE="false"
  apply_portal_guarded
  LATEST_OUT="$(mktemp "${DEPLOY_TMP_DIR}/portal-verify-out.XXXXXX")"
  deploy_tf_read_outputs_file "${PORTAL_DIR}" "${LATEST_OUT}"
  deploy_load_py read-outputs "${LATEST_OUT}" "mcp_catalog_revision"
  if [[ "${OUT_MCP_CATALOG_REVISION}" != "${TARGET_REV}" ]]; then
    echo "Error: Terraform output mcp_catalog_revision is '${OUT_MCP_CATALOG_REVISION:-<unset>}', expected '${TARGET_REV}'. Leaving marker intact." >&2; exit 1
  fi
  python3 "${PORTAL_PLAN_PY}" catalog-marker clear "${MARKER_ARGS[@]}"
  CURRENT_REV="${TARGET_REV}"
elif [[ "${REFRESH_NEEDED}" == true ]]; then
  python3 "${PORTAL_PLAN_PY}" catalog-marker clear "${MARKER_ARGS[@]}"
fi

if [[ "${SKIP_BOOTSTRAP}" != true ]]; then
  deploy_load_py read-outputs "${LATEST_OUT}" "controller_url"
  CONTROLLER_URL="${OUT_CONTROLLER_URL}"
  if [[ -z "${CONTROLLER_URL}" ]]; then
    echo "Error: Terraform output 'controller_url' is empty; refusing to enable intake." >&2
    exit 1
  fi
  echo "Seeding catalog data via controller POST /internal/seed..."
  SEED_TOKEN="$(mint_seed_token "${CONTROLLER_URL}")"
  printf '%s' "${SEED_TOKEN}" | python3 "${PORTAL_PLAN_PY}" invoke-seed \
    --url "${CONTROLLER_URL%/}/internal/seed" \
    --token-stdin \
    --enable-intake
fi

echo "[7/7] Finalizing intake state and resuming Cloud Tasks queue..."
FINAL_INTAKE="true"
[[ "${SKIP_BOOTSTRAP}" == true && "${ENABLE_INTAKE_FLAG}" != true ]] && FINAL_INTAKE="false"
if [[ "${FINAL_INTAKE}" != "${CURRENT_APPLIED_INTAKE}" ]]; then
  export TF_VAR_mcp_catalog_revision="${CURRENT_REV}" TF_VAR_intake_enabled="${FINAL_INTAKE}"
  CURRENT_APPLIED_INTAKE="${FINAL_INTAKE}"
  apply_portal_guarded
  if [[ "${DEPLOY_LAST_APPLY_CHANGED}" == true ]]; then
    LATEST_OUT="$(mktemp "${DEPLOY_TMP_DIR}/portal-final-out.XXXXXX")"
    deploy_tf_read_outputs_file "${PORTAL_DIR}" "${LATEST_OUT}"
  fi
fi

if [[ "${SCHEDULES_PAUSED}" != true ]]; then
  RESUME_OUT=""
  if ! RESUME_OUT="$(gcloud tasks queues resume "${QUEUE_NAME}" --location="${REGION}" --project="${PROJECT}" --quiet 2>&1)"; then
    QUEUE_STATE="$(gcloud tasks queues describe "${QUEUE_NAME}" --location="${REGION}" --project="${PROJECT}" --format='value(state)' 2>/dev/null || true)"
    QUEUE_STATE="${QUEUE_STATE//$'\r'/}"
    QUEUE_STATE="${QUEUE_STATE#"${QUEUE_STATE%%[![:space:]]*}"}"
    QUEUE_STATE="${QUEUE_STATE%"${QUEUE_STATE##*[![:space:]]}"}"
    if [[ "${QUEUE_STATE}" != "RUNNING" ]]; then
      echo "Error: failed to resume Cloud Tasks queue '${QUEUE_NAME}' (state='${QUEUE_STATE:-unknown}'):" >&2
      printf '%s\n' "${RESUME_OUT}" >&2
      exit 1
    fi
    echo "Cloud Tasks queue '${QUEUE_NAME}' is already RUNNING."
  fi
fi

if [[ "${CAN_WRITE_BASELINE}" == true ]]; then
  portal_record_write "${EVAL_FILE}" "${DIGESTS_FILE}" "${FINGERPRINTS_FILE}" "${SETTINGS_FILE}" "${SCOPE_ARGS[@]}"
else
  python3 "${PORTAL_INPUTS_PY}" record-clear "${SCOPE_ARGS[@]}" >/dev/null
  if [[ "${SKIP_BUILD}" == true ]]; then
    echo "Note: cleared/skipped local incremental baseline because --skip-build used external image references."
  else
    echo "Note: cleared/skipped local incremental baseline because --skip-bootstrap ran without a matching verified bootstrap/schema baseline."
  fi
fi

deploy_load_py read-outputs "${LATEST_OUT}" "portal_web_url,dashboard_url"
echo ""
echo "Cloud Support Portal deployment complete:"
echo "  portal_web_url:       ${OUT_PORTAL_WEB_URL}"
echo "  dashboard_url:        ${OUT_DASHBOARD_URL}"
echo "  intake_enabled:       ${FINAL_INTAKE}"
echo "  mcp_catalog_revision: ${CURRENT_REV}"
