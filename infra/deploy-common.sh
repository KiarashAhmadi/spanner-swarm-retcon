#!/usr/bin/env bash
# Shared helper functions for Retcon deployment wrappers.
# Keeps generic behavior only: safe NUL-delimited KV parsing, validation,
# state-bucket/IAP setup, Terraform init/output/plan/apply guards, bounded
# staged Cloud Build execution, and cleanup. Never executes caller-supplied
# command paths or uses eval.

DEPLOY_COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_PLAN_PY="${DEPLOY_COMMON_DIR}/deploy_plan.py"
DEPLOY_INPUTS_PY="${DEPLOY_COMMON_DIR}/deploy_inputs.py"
DEPLOY_CORE_KV_REGEX='^(EXPECTED_IMAGES_JSON|(PREVIEW|CURRENT|LIVE|CHANGED|EVAL|OUT|OWNERSHIP)_[A-Z0-9_]+|TF_VAR_[a-z][a-z0-9_]*)$'
DEPLOY_TMP_DIR=""
DEPLOY_LAST_APPLY_CHANGED=false
DEPLOY_LAST_PLAN_FILE=""
DEPLOY_LAST_PLAN_JSON=""
DEPLOY_LAST_PLAN_HAS_CHANGES=false
DEPLOY_BUILD_TMP_DIR=""
declare -a DEPLOY_BUILD_ACTIVE_PIDS=() DEPLOY_BUILD_ACTIVE_NAMES=()

deploy_init_tmp() {
  [[ -n "${DEPLOY_TMP_DIR}" ]] || DEPLOY_TMP_DIR="$(mktemp -d)"
}

deploy_cleanup() {
  [[ -n "${DEPLOY_TMP_DIR}" && -d "${DEPLOY_TMP_DIR}" ]] && rm -rf "${DEPLOY_TMP_DIR}"
}

deploy_state_dir() {
  printf '%s\n' "${RETCON_DEPLOY_STATE_DIR:-${REPO_ROOT}/.retcon/deploy-state}"
}

deploy_resolve_path() {
  local caller_pwd="$1" raw="$2"
  [[ "${raw}" == /* ]] || raw="${caller_pwd}/${raw}"
  python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "${raw}"
}

deploy_check_tf_var_conflict() {
  local var_name="$1" was_set="$2" actual="$3" expected="$4"
  if [[ "${was_set}" == true && "${actual}" != "${expected}" ]]; then
    echo "Error: conflicting TF_VAR_${var_name} ('${actual}') does not match resolved value ('${expected}')." >&2
    return 2
  fi
}

# Reads strictly NUL-delimited KEY\0VALUE\0 pairs from a file without eval.
deploy_read_kv_file() {
  local _dkv_file="$1" _dkv_regex="$2" _dkv_k="" _dkv_v=""
  while IFS= read -r -d '' _dkv_k; do
    if ! IFS= read -r -d '' _dkv_v; then
      echo "Error: truncated NUL-delimited output from helper." >&2
      return 2
    fi
    if [[ ! "${_dkv_k}" =~ ${_dkv_regex} ]]; then
      echo "Error: disallowed variable name '${_dkv_k}' from helper." >&2
      return 2
    fi
    printf -v "${_dkv_k}" '%s' "${_dkv_v}"
    if [[ "${_dkv_k}" == TF_VAR_* ]]; then
      export "${_dkv_k}"
    fi
    _dkv_k=""
  done < "${_dkv_file}"
  if [[ -n "${_dkv_k}" ]]; then
    echo "Error: unterminated key in NUL-delimited output from helper." >&2
    return 2
  fi
}

# Runs infra/deploy_plan.py and loads allowlisted runtime KV pairs without eval.
deploy_load_py() {
  local _dlp_tmp _dlp_rc=0
  _dlp_tmp="$(mktemp "${DEPLOY_TMP_DIR}/kv.XXXXXX")"
  python3 "${DEPLOY_PLAN_PY}" "$@" > "${_dlp_tmp}" || _dlp_rc=$?
  if [[ "${_dlp_rc}" -ne 0 ]]; then
    rm -f "${_dlp_tmp}"
    return "${_dlp_rc}"
  fi
  deploy_read_kv_file "${_dlp_tmp}" "${DEPLOY_CORE_KV_REGEX}" || _dlp_rc=$?
  rm -f "${_dlp_tmp}"
  return "${_dlp_rc}"
}

deploy_validate_bool() {
  if [[ "$1" != "true" && "$1" != "false" ]]; then
    echo "Error: $2 must be 'true' or 'false', got '$1'." >&2
    return 1
  fi
}

deploy_validate_concurrency() {
  if [[ ! "$1" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: $2 must be a positive integer, got '$1'." >&2
    return 2
  fi
}

deploy_validate_state_prefix() {
  local prefix="$1" label="$2" forbidden="${3:-}"
  if [[ ! "${prefix}" =~ ^[A-Za-z0-9][A-Za-z0-9/_-]{0,254}$ ]] \
    || [[ "${prefix}" == */ ]] \
    || [[ "${prefix}" == *//* ]]; then
    echo "Error: ${label} must match ^[A-Za-z0-9][A-Za-z0-9/_-]{0,254}$ with no leading/trailing slash, '//', or '..' (got '${prefix}')." >&2
    return 2
  fi
  if [[ "${prefix}" == "retcon/build" || "${prefix}" == retcon/build/* || "retcon/build" == "${prefix}/"* ]]; then
    echo "Error: ${label} must not target or overlap the shared 'retcon/build' state prefix (got '${prefix}')." >&2
    return 2
  fi
  if [[ -n "${forbidden}" && ( "${prefix}" == "${forbidden}" || "${prefix}" == "${forbidden}/"* || "${forbidden}" == "${prefix}/"* ) ]]; then
    echo "Error: ${label} must not target or overlap cross-stack state prefix '${forbidden}' (got '${prefix}')." >&2
    return 2
  fi
}

deploy_tf_data_dir() {
  local state_dir="$1" root_name="$2" prefix="$3" bucket="${4:-}"
  python3 -c 'import hashlib,os,sys; base=os.path.abspath(sys.argv[1]); d=hashlib.sha256(f"{sys.argv[4]}:{sys.argv[2]}:{sys.argv[3]}".encode()).hexdigest()[:12]; print(os.path.join(base, "tfdata", f"{sys.argv[2]}-{d}"))' \
    "${state_dir}" "${root_name}" "${prefix}" "${bucket}"
}

deploy_check_shared_build_infra_exists() {
  local project="$1" region="$2" ar_repo="$3" build_bucket="$4" build_sa="$5"
  if ! gcloud artifacts repositories describe "${ar_repo}" --location="${region}" --project="${project}" --quiet >/dev/null 2>&1; then
    echo "Error: isolated run requires existing Artifact Registry repo '${ar_repo}' in ${region} (shared 'retcon/build' is not modified on isolated runs)." >&2
    return 1
  fi
  if ! gcloud storage buckets describe "gs://${build_bucket}" --project="${project}" --quiet >/dev/null 2>&1; then
    echo "Error: isolated run requires existing build source bucket 'gs://${build_bucket}' (shared 'retcon/build' is not modified on isolated runs)." >&2
    return 1
  fi
  if ! gcloud iam service-accounts describe "${build_sa}" --project="${project}" --quiet >/dev/null 2>&1; then
    echo "Error: isolated run requires existing Cloud Build service account '${build_sa}' (shared 'retcon/build' is not modified on isolated runs)." >&2
    return 1
  fi
}

deploy_resolve_invoker_email() {
  local email="${RETCON_INVOKER_EMAIL:-}"
  if [[ -z "${email}" ]]; then
    email="$(gcloud config get-value account 2>/dev/null || true)"
    [[ "${email}" == "(unset)" ]] && email=""
  fi
  if [[ -z "${email}" ]]; then
    echo "Error: set RETCON_INVOKER_EMAIL or authenticate gcloud with an active account." >&2
    return 1
  fi
  printf '%s\n' "${email}"
}

deploy_check_state_bucket_exists() {
  local project="$1" bucket="$2" init_hint="$3"
  if ! gcloud storage buckets describe "gs://${bucket}" --project="${project}" --quiet >/dev/null 2>&1; then
    echo "Error: Terraform state bucket 'gs://${bucket}' does not exist yet or is inaccessible." >&2
    echo "Run a full deployment first to initialize the backend: ${init_hint}" >&2
    return 1
  fi
}

deploy_check_state_prefix_absent() {
  local project="$1" bucket="$2" prefix="$3" clean_prefix="${3%/}"
  local expected_state="gs://${bucket}/${clean_prefix}/default.tfstate"
  local out_file err_file rc=0
  out_file="$(mktemp "${DEPLOY_TMP_DIR}/gcs-ls-out.XXXXXX")"
  err_file="$(mktemp "${DEPLOY_TMP_DIR}/gcs-ls-err.XXXXXX")"
  gcloud storage ls "gs://${bucket}/${clean_prefix}/**" --project="${project}" --quiet \
    >"${out_file}" 2>"${err_file}" || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    if ! grep -q '[^[:space:]]' "${out_file}"; then
      rm -f "${out_file}" "${err_file}"
      return 0
    fi
    local -a objs=()
    local line
    while IFS= read -r line || [[ -n "${line}" ]]; do
      line="${line%$'\r'}"
      [[ "${line}" == *[^[:space:]]* ]] && objs+=("${line}")
    done < "${out_file}"
    if [[ "${#objs[@]}" -eq 1 && "${objs[0]}" == "${expected_state}" ]]; then
      local state_file cat_err check_err="" state_size=0
      local -a pipe_rc=()
      state_file="$(mktemp "${DEPLOY_TMP_DIR}/tfstate.XXXXXX")"
      cat_err="$(mktemp "${DEPLOY_TMP_DIR}/gcs-cat-err.XXXXXX")"
      if gcloud storage cat "${expected_state}" --project="${project}" --quiet 2>"${cat_err}" \
        | head -c 4097 >"${state_file}"; then
        pipe_rc=("${PIPESTATUS[@]}")
      else
        pipe_rc=("${PIPESTATUS[@]}")
      fi
      local gcs_rc="${pipe_rc[0]:-1}" head_rc="${pipe_rc[1]:-1}"
      state_size="$(wc -c < "${state_file}" | tr -d '[:space:]')"
      if [[ "${gcs_rc}" -ne 0 || "${head_rc}" -ne 0 ]]; then
        if [[ "${state_size}" -gt 4096 ]]; then
          echo "Error: refusing to claim unowned backend 'gs://${bucket}/${clean_prefix}/' — default.tfstate exceeds 4096 bytes." >&2
        else
          echo "Error: refusing to claim unowned backend 'gs://${bucket}/${clean_prefix}/' — unable to read default.tfstate (gcloud exit ${gcs_rc}, head exit ${head_rc}):" >&2
          cat "${cat_err}" >&2
        fi
        rm -f "${out_file}" "${err_file}" "${state_file}" "${cat_err}"
        return 1
      fi
      if ! check_err="$(python3 "${DEPLOY_COMMON_DIR}/deploy_plan.py" check-empty-tfstate "${state_file}" 2>&1)"; then
        echo "Error: refusing to claim unowned backend 'gs://${bucket}/${clean_prefix}/' — existing default.tfstate rejected:" >&2
        printf '%s\n' "${check_err}" >&2
        rm -f "${out_file}" "${err_file}" "${state_file}" "${cat_err}"
        return 1
      fi
      echo "Note: '${expected_state}' is an empty initial Terraform state (0 resources, 0 outputs, serial <= 1); treating prefix as unclaimed." >&2
      rm -f "${out_file}" "${err_file}" "${state_file}" "${cat_err}"
      return 0
    fi
    echo "Error: refusing to claim unowned backend 'gs://${bucket}/${clean_prefix}/' — existing object(s) found:" >&2
    head -n 10 "${out_file}" >&2
    rm -f "${out_file}" "${err_file}"
    return 1
  fi
  if ! grep -q '[^[:space:]]' "${out_file}" && grep -qi 'matched no objects' "${err_file}"; then
    rm -f "${out_file}" "${err_file}"
    return 0
  fi
  echo "Error: unable to verify absence of existing state under 'gs://${bucket}/${clean_prefix}/' (gcloud exit ${rc}):" >&2
  cat "${err_file}" >&2
  rm -f "${out_file}" "${err_file}"
  return 1
}

deploy_check_tf_state_empty() {
  local dir="$1" label="$2" out_file err_file rc=0
  out_file="$(mktemp "${DEPLOY_TMP_DIR}/tf-state-out.XXXXXX")"
  err_file="$(mktemp "${DEPLOY_TMP_DIR}/tf-state-err.XXXXXX")"
  terraform -chdir="${dir}" state list >"${out_file}" 2>"${err_file}" || rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    echo "Error: terraform state list failed for ${label} (exit ${rc}):" >&2
    cat "${err_file}" >&2
    rm -f "${out_file}" "${err_file}"
    return 1
  fi
  if grep -q '[^[:space:]]' "${out_file}"; then
    echo "Error: refusing to apply reserved stack ${label} — Terraform state already contains resource(s):" >&2
    head -n 10 "${out_file}" >&2
    rm -f "${out_file}" "${err_file}"
    return 1
  fi
  rm -f "${out_file}" "${err_file}"
}

deploy_ensure_state_bucket_and_iap() {
  local project="$1" region="$2" bucket="$3" iap_out
  if ! gcloud storage buckets describe "gs://${bucket}" --project="${project}" --quiet >/dev/null 2>&1; then
    gcloud storage buckets create "gs://${bucket}" \
      --location="${region}" \
      --uniform-bucket-level-access \
      --public-access-prevention \
      --project="${project}" \
      --quiet
  fi
  gcloud storage buckets update "gs://${bucket}" \
    --versioning \
    --uniform-bucket-level-access \
    --public-access-prevention \
    --project="${project}" \
    --quiet

  if ! iap_out="$(gcloud beta services identity create --service=iap.googleapis.com --project="${project}" --quiet 2>&1)"; then
    if ! printf '%s\n' "${iap_out}" | grep -qiE 'ALREADY_EXISTS|already exists'; then
      echo "${iap_out}" >&2
      return 1
    fi
  fi
}

deploy_tf_init() {
  if [[ -n "${TF_DATA_DIR:-}" ]]; then
    mkdir -p "${TF_DATA_DIR}"
  fi
  terraform -chdir="$1" init -reconfigure -input=false \
    -backend-config="bucket=$2" \
    -backend-config="prefix=$3"
}

deploy_tf_read_outputs_file() {
  local dir="$1" out_file="$2" err_file
  err_file="$(mktemp "${DEPLOY_TMP_DIR}/tf-out-err.XXXXXX")"
  if ! terraform -chdir="${dir}" output -json > "${out_file}" 2> "${err_file}"; then
    echo "Error: failed to read Terraform outputs from ${dir}:" >&2
    cat "${err_file}" >&2
    rm -f "${err_file}"
    return 1
  fi
  rm -f "${err_file}"
  [[ -s "${out_file}" ]] || echo '{}' > "${out_file}"
}

deploy_tf_plan_preview() {
  local dir="$1" label="$2" rc=0
  shift 2
  terraform -chdir="${dir}" plan "$@" -detailed-exitcode -input=false || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    echo "Preview (${label}): no infrastructure changes."
  elif [[ "${rc}" -eq 2 ]]; then
    echo "Preview (${label}): infrastructure changes planned (not applied)."
  else
    echo "Error: terraform plan failed for ${label} (exit ${rc})." >&2
    return "${rc}"
  fi
}

# Runs `terraform plan [extra_args...] -detailed-exitcode` and `show -json` (when rc=2).
# Sets DEPLOY_LAST_PLAN_HAS_CHANGES, DEPLOY_LAST_PLAN_FILE, DEPLOY_LAST_PLAN_JSON.
# Returns 0 on rc 0 or 2; nonzero on plan/show error (cleaning temp files).
deploy_tf_plan_capture() {
  local dir="$1" label="$2" plan_file plan_json rc=0
  shift 2
  DEPLOY_LAST_PLAN_HAS_CHANGES=false
  DEPLOY_LAST_PLAN_FILE=""
  DEPLOY_LAST_PLAN_JSON=""
  plan_file="$(mktemp "${DEPLOY_TMP_DIR}/tfplan.XXXXXX")"
  plan_json="$(mktemp "${DEPLOY_TMP_DIR}/tfplan.json.XXXXXX")"

  terraform -chdir="${dir}" plan "$@" -detailed-exitcode -out="${plan_file}" -input=false || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    rm -f "${plan_file}" "${plan_json}"
    return 0
  elif [[ "${rc}" -ne 2 ]]; then
    rm -f "${plan_file}" "${plan_json}"
    echo "Error: terraform plan failed for ${label} (exit ${rc})." >&2
    return "${rc}"
  fi

  if ! terraform -chdir="${dir}" show -json "${plan_file}" > "${plan_json}"; then
    rm -f "${plan_file}" "${plan_json}"
    echo "Error: terraform show -json failed for ${label}." >&2
    return 1
  fi

  DEPLOY_LAST_PLAN_HAS_CHANGES=true
  DEPLOY_LAST_PLAN_FILE="${plan_file}"
  DEPLOY_LAST_PLAN_JSON="${plan_json}"
}

deploy_tf_plan_guarded() {
  local dir="$1" label="$2" allow_deletions="$3" deletions
  DEPLOY_LAST_APPLY_CHANGED=false
  deploy_tf_plan_capture "${dir}" "${label}" || return $?
  if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" != "true" ]]; then
    echo "No Terraform changes for ${label}; skipping apply."
    return 0
  fi

  if ! deletions="$(python3 "${DEPLOY_PLAN_PY}" check-deletions "${DEPLOY_LAST_PLAN_JSON}")"; then
    echo "Error: failed to inspect Terraform plan JSON for ${label}." >&2
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    DEPLOY_LAST_PLAN_HAS_CHANGES=false
    DEPLOY_LAST_PLAN_FILE=""
    DEPLOY_LAST_PLAN_JSON=""
    return 1
  fi

  if [[ -n "${deletions}" && "${allow_deletions}" != "true" ]]; then
    echo "Error: Terraform plan for ${label} includes resource deletion(s) or replacement(s):" >&2
    while IFS= read -r addr; do [[ -n "${addr}" ]] && echo "  - ${addr}" >&2; done <<< "${deletions}"
    echo "Review the plan above and re-run with --allow-deletions (or RETCON_ALLOW_DELETIONS=true) to proceed." >&2
    rm -f "${DEPLOY_LAST_PLAN_FILE}" "${DEPLOY_LAST_PLAN_JSON}"
    DEPLOY_LAST_PLAN_HAS_CHANGES=false
    DEPLOY_LAST_PLAN_FILE=""
    DEPLOY_LAST_PLAN_JSON=""
    return 1
  fi
}

deploy_tf_apply_saved() {
  local dir="$1" plan_file="$2"
  DEPLOY_LAST_APPLY_CHANGED=false
  [[ -n "${DEPLOY_LAST_PLAN_JSON}" ]] && rm -f "${DEPLOY_LAST_PLAN_JSON}"
  DEPLOY_LAST_PLAN_JSON=""
  [[ -n "${plan_file}" ]] || return 0
  if ! terraform -chdir="${dir}" apply -auto-approve -input=false "${plan_file}"; then
    rm -f "${plan_file}"
    DEPLOY_LAST_PLAN_FILE=""
    return 1
  fi
  rm -f "${plan_file}"
  DEPLOY_LAST_PLAN_FILE=""
  DEPLOY_LAST_APPLY_CHANGED=true
}

deploy_apply_build_root() {
  local build_dir="$1" project="$2" region="$3" ar_repo="$4" build_bucket="$5" tfstate_bucket="$6" allow_deletions="$7"
  (
    unset TF_DATA_DIR
    export TF_VAR_project_id="${project}" TF_VAR_region="${region}" \
      TF_VAR_repository_id="${ar_repo}" TF_VAR_source_bucket_name="${build_bucket}"
    deploy_tf_init "${build_dir}" "${tfstate_bucket}" "retcon/build"
    deploy_tf_plan_guarded "${build_dir}" "infra/terraform/live/build" "${allow_deletions}"
    if [[ "${DEPLOY_LAST_PLAN_HAS_CHANGES}" == "true" ]]; then
      deploy_tf_apply_saved "${build_dir}" "${DEPLOY_LAST_PLAN_FILE}"
    fi
  )
}

deploy_run_build() {
  local concurrency="$1" digests_file="$2" fingerprints_file="$3"
  shift 3
  local env_file
  env_file="$(mktemp "${DEPLOY_TMP_DIR}/build-env.XXXXXX")"
  RETCON_SPANNER_PROJECT="${PROJECT}" \
  RETCON_REGION="${REGION}" \
  RETCON_AR_REPO="${AR_REPO}" \
  RETCON_BUILD_BUCKET="${BUILD_BUCKET}" \
    "${DEPLOY_COMMON_DIR}/build-images.sh" \
      "$@" \
      --concurrency "${concurrency}" \
      --env \
      --digests-out "${digests_file}" \
      --fingerprints-out "${fingerprints_file}" > "${env_file}"
}

deploy_print_eval_summary() {
  echo "  baseline_status: ${EVAL_STATUS}"
  if [[ -n "${EVAL_BUILD_CSV}" ]]; then
    echo "  images needing build: ${EVAL_BUILD_CSV}"
  else
    echo "  images needing build: (none — all match verified baseline)"
  fi
  if [[ -n "${EVAL_REASONS}" ]]; then
    while IFS= read -r line; do [[ -n "${line}" ]] && echo "  note: ${line}"; done <<< "${EVAL_REASONS}"
  fi
}

deploy_print_preview_images() {
  if [[ -n "${PREVIEW_SUPPLIED_CSV}" ]]; then
    echo "Image plan mode: using newly supplied immutable digest(s) for: ${PREVIEW_SUPPLIED_CSV}."
  else
    echo "Image plan mode: planning against current deployed stack digests (no overrides supplied)."
  fi
  printf '%s\n' "${PREVIEW_LINES}"
}

deploy_record_write() {
  local eval_file="$1" digests_file="$2" fingerprints_file="$3" settings_file="$4"
  shift 4
  local extra=()
  if [[ -n "${digests_file}" ]]; then
    extra=(--built-digests-file "${digests_file}" --built-fingerprints-file "${fingerprints_file}")
  fi
  python3 "${DEPLOY_INPUTS_PY}" record-write \
    "$@" \
    --evaluate-file "${eval_file}" \
    "${extra[@]}" \
    --settings-file "${settings_file}" >/dev/null
}

_deploy_build_log() {
  local env_output="$1"
  shift
  [[ "${env_output}" == true ]] && echo "$*" >&2 || echo "$*"
}

_deploy_now_ms() {
  if [[ -n "${EPOCHREALTIME:-}" ]]; then
    local raw="${EPOCHREALTIME//[.,]/}"
    printf '%s\n' "${raw%???}"
  else
    date +%s000
  fi
}

_deploy_fmt_ms() {
  local ms="$1"
  (( ms < 0 )) && ms=0
  printf '%d.%02ds\n' "$((ms / 1000))" "$(((ms % 1000) / 10))"
}

deploy_validate_digest() {
  local base="$1" ref="$2"
  [[ "${ref}" != *[[:space:]]* && "${ref}" == *@* && "${ref%%@*}" == "${base}" && "${ref#*@}" =~ ^sha256:[0-9a-f]{64}$ ]]
}

deploy_resolve_digest() {
  local project="$1" base="$2" tag="$3" log_file="$4" ref="${2}:${3}" fq="" raw=""
  fq="$(gcloud artifacts docker images describe "${ref}" --project="${project}" \
    --format='value(image_summary.fully_qualified_digest)' 2>>"${log_file}" || true)"
  fq="${fq//[$'\r\n']/}"
  if [[ -z "${fq}" ]]; then
    raw="$(gcloud artifacts docker images describe "${ref}" --project="${project}" \
      --format='value(image_summary.digest)' 2>>"${log_file}" || true)"
    raw="${raw//[$'\r\n']/}"
    [[ -n "${raw}" ]] && fq="${base}@${raw}"
  fi
  if ! deploy_validate_digest "${base}" "${fq}"; then
    echo "Error: resolved digest for ${ref} is missing or invalid: '${fq}'" >>"${log_file}"
    return 1
  fi
  printf '%s\n' "${fq}"
}

deploy_builds_cleanup() {
  local pid
  for pid in ${DEPLOY_BUILD_ACTIVE_PIDS[@]+"${DEPLOY_BUILD_ACTIVE_PIDS[@]}"}; do
    kill "${pid}" 2>/dev/null || true
  done
  for pid in ${DEPLOY_BUILD_ACTIVE_PIDS[@]+"${DEPLOY_BUILD_ACTIVE_PIDS[@]}"}; do
    wait "${pid}" 2>/dev/null || true
  done
  DEPLOY_BUILD_ACTIVE_PIDS=()
  DEPLOY_BUILD_ACTIVE_NAMES=()
  if [[ -n "${DEPLOY_BUILD_TMP_DIR}" && -d "${DEPLOY_BUILD_TMP_DIR}" ]]; then
    rm -rf "${DEPLOY_BUILD_TMP_DIR}"
  fi
}

# Executes bounded-parallel Cloud Build jobs over already-staged
# <tmp_dir>/{stage/<name>,config/<name>.yaml} and writes verified immutable
# digests to <tmp_dir>/digests/<name>.txt.
# Usage: deploy_execute_builds <tmp_dir> <project> <region> <registry_base> \
#          <build_bucket> <build_sa> <safe_tag> <run_id> <concurrency> <env_output> \
#          <name:rand>...
deploy_execute_builds() {
  if [[ $# -lt 11 ]]; then
    echo "Error: deploy_execute_builds requires at least one image spec." >&2
    return 2
  fi
  local tmp_dir="$1" project="$2" region="$3" registry_base="$4"
  local build_bucket="$5" build_sa="$6" safe_tag="$7" run_id="$8"
  local concurrency="$9" env_output="${10}"
  shift 10

  deploy_validate_concurrency "${concurrency}" "concurrency" || return $?
  deploy_validate_bool "${env_output}" "env_output" || return $?
  if [[ ! "${safe_tag}" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$ ]]; then
    echo "Error: invalid safe_tag '${safe_tag}'." >&2
    return 2
  fi
  if [[ ! "${run_id}" =~ ^[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$ ]]; then
    echo "Error: invalid run_id '${run_id}'." >&2
    return 2
  fi

  local -a names=() rands=()
  local spec name rand
  for spec in "$@"; do
    name="${spec%%:*}"
    rand="${spec#*:}"
    if [[ "${spec}" != *:* || ! "${name}" =~ ^[a-z][a-z0-9-]*$ || ! "${rand}" =~ ^[0-9a-f]{8}$ ]]; then
      echo "Error: invalid staged image spec '${spec}'." >&2
      return 2
    fi
    if [[ ! -d "${tmp_dir}/stage/${name}" || ! -f "${tmp_dir}/config/${name}.yaml" ]]; then
      echo "Error: missing staged context or config for '${name}' under ${tmp_dir}." >&2
      return 1
    fi
    names+=("${name}")
    rands+=("${rand}")
  done

  mkdir -p "${tmp_dir}/logs" "${tmp_dir}/digests" "${tmp_dir}/status" "${tmp_dir}/elapsed"
  local empty_ignore="${tmp_dir}/.gcloudignore.exact"
  printf '# Exact staged context produced by Retcon deploy inputs.\n' > "${empty_ignore}"

  local total_start_ms
  total_start_ms="$(_deploy_now_ms)"
  _deploy_build_log "${env_output}" "Building ${#names[@]} image(s): ${names[*]} (concurrency=${concurrency})"

  local -a failed_names=() failed_codes=()
  local i pid rc elapsed d total_elapsed

  _deploy_record_done() {
    local d_name="$1" d_rc="1" d_elapsed="?"
    [[ -f "${tmp_dir}/status/${d_name}.rc" ]] && d_rc="$(tr -d '[:space:]' < "${tmp_dir}/status/${d_name}.rc")"
    [[ "${d_rc}" =~ ^[0-9]+$ ]] || d_rc="1"
    [[ -f "${tmp_dir}/elapsed/${d_name}.txt" ]] && d_elapsed="$(cat "${tmp_dir}/elapsed/${d_name}.txt")"
    if [[ "${d_rc}" -eq 0 ]]; then
      _deploy_build_log "${env_output}" "Built '${d_name}' in ${d_elapsed}."
    else
      _deploy_build_log "${env_output}" "Failed '${d_name}' (exit ${d_rc}) after ${d_elapsed}."
      failed_names+=("${d_name}")
      failed_codes+=("${d_rc}")
    fi
  }

  for i in "${!names[@]}"; do
    while (( ${#DEPLOY_BUILD_ACTIVE_PIDS[@]} >= concurrency )); do
      wait -n 2>/dev/null || sleep 0.05
      local -a np=() nn=()
      local j
      for j in "${!DEPLOY_BUILD_ACTIVE_PIDS[@]}"; do
        pid="${DEPLOY_BUILD_ACTIVE_PIDS[$j]}"
        name="${DEPLOY_BUILD_ACTIVE_NAMES[$j]}"
        if [[ -f "${tmp_dir}/status/${name}.rc" ]] || ! kill -0 "${pid}" 2>/dev/null; then
          wait "${pid}" 2>/dev/null || true
          _deploy_record_done "${name}"
        else
          np+=("${pid}")
          nn+=("${name}")
        fi
      done
      DEPLOY_BUILD_ACTIVE_PIDS=(${np[@]+"${np[@]}"})
      DEPLOY_BUILD_ACTIVE_NAMES=(${nn[@]+"${nn[@]}"})
    done
    if (( ${#failed_names[@]} > 0 )); then
      _deploy_build_log "${env_output}" "Skipping '${names[$i]}' because an earlier build failed."
      break
    fi
    name="${names[$i]}"
    rand="${rands[$i]}"
    _deploy_build_log "${env_output}" "Submitting '${name}'..."
    (
      w_start_ms="$(_deploy_now_ms)"
      w_rc=0
      w_resolved=""
      w_base="${registry_base}/${name}"
      w_tag="${safe_tag}-${run_id}-${rand}"
      w_log="${tmp_dir}/logs/${name}.log"
      {
        echo "Building '${name}' (${w_base}:${w_tag}) via Cloud Build in ${region}..."
        gcloud builds submit "${tmp_dir}/stage/${name}" \
          --region="${region}" \
          --config="${tmp_dir}/config/${name}.yaml" \
          --ignore-file="${empty_ignore}" \
          --gcs-source-staging-dir="gs://${build_bucket}/source" \
          --service-account="projects/${project}/serviceAccounts/${build_sa}" \
          --substitutions="_IMAGE=${w_base}:${w_tag},_IMAGE_LATEST=${w_base}:latest" \
          --project="${project}" \
          --quiet
      } >"${w_log}" 2>&1 || w_rc=$?
      if [[ "${w_rc}" -eq 0 ]]; then
        w_resolved="$(deploy_resolve_digest "${project}" "${w_base}" "${w_tag}" "${w_log}")" || w_rc=$?
        [[ "${w_rc}" -eq 0 ]] && printf '%s\n' "${w_resolved}" > "${tmp_dir}/digests/${name}.txt"
      fi
      _deploy_fmt_ms "$(($(_deploy_now_ms) - w_start_ms))" > "${tmp_dir}/elapsed/${name}.txt"
      printf '%s\n' "${w_rc}" > "${tmp_dir}/status/${name}.rc"
      exit "${w_rc}"
    ) &
    DEPLOY_BUILD_ACTIVE_PIDS+=("$!")
    DEPLOY_BUILD_ACTIVE_NAMES+=("${name}")
  done

  for i in "${!DEPLOY_BUILD_ACTIVE_PIDS[@]}"; do
    wait "${DEPLOY_BUILD_ACTIVE_PIDS[$i]}" 2>/dev/null || true
    _deploy_record_done "${DEPLOY_BUILD_ACTIVE_NAMES[$i]}"
  done
  DEPLOY_BUILD_ACTIVE_PIDS=()
  DEPLOY_BUILD_ACTIVE_NAMES=()

  unset -f _deploy_record_done

  total_elapsed="$(_deploy_fmt_ms "$(($(_deploy_now_ms) - total_start_ms))")"
  if (( ${#failed_names[@]} > 0 )); then
    for i in "${!failed_names[@]}"; do
      echo "=== Build failed: ${failed_names[$i]} (exit ${failed_codes[$i]}) ===" >&2
      cat "${tmp_dir}/logs/${failed_names[$i]}.log" >&2 2>/dev/null || true
      echo "=== End log: ${failed_names[$i]} ===" >&2
    done
    echo "Error: ${#failed_names[@]} build(s) failed (${failed_names[*]}) after ${total_elapsed}." >&2
    return 1
  fi

  for name in "${names[@]}"; do
    d="$(tr -d '[:space:]' < "${tmp_dir}/digests/${name}.txt" 2>/dev/null || true)"
    if ! deploy_validate_digest "${registry_base}/${name}" "${d}"; then
      echo "Error: invalid or missing digest for '${name}'." >&2
      return 1
    fi
  done

  _deploy_build_log "${env_output}" "All ${#names[@]} image build(s) succeeded in ${total_elapsed}."
}

deploy_print_built_images() {
  local tmp_dir="$1" env_output="$2" safe_tag="$3" run_id="$4" label="$5"
  shift 5
  local name key
  if [[ "${env_output}" == true ]]; then
    for name in "$@"; do
      key="${name//-/_}"
      key="${key^^}_IMAGE"
      printf '%s=%s\n' "${key}" "$(tr -d '[:space:]' < "${tmp_dir}/digests/${name}.txt")"
    done
  else
    echo ""
    echo "Built and pushed ${label} images (tag prefix=${safe_tag}, run=${run_id}):"
    for name in "$@"; do
      printf '  %-15s %s\n' "${name}:" "$(tr -d '[:space:]' < "${tmp_dir}/digests/${name}.txt")"
    done
  fi
}
