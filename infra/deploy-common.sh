#!/usr/bin/env bash
# Shared helper functions for infra/deploy.sh and demo/infra/portal-deploy.sh.
# Keeps only identical behavior: validation, state-bucket/IAP setup, Terraform
# init/output/plan/apply guards, image build invocation, and cleanup.

DEPLOY_COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_PLAN_PY="${DEPLOY_COMMON_DIR}/deploy_plan.py"
DEPLOY_INPUTS_PY="${DEPLOY_COMMON_DIR}/deploy_inputs.py"
DEPLOY_TMP_DIR=""
DEPLOY_LAST_APPLY_CHANGED=false
DEPLOY_LAST_PLAN_FILE=""
DEPLOY_LAST_PLAN_HAS_CHANGES=false

deploy_init_tmp() {
  [[ -n "${DEPLOY_TMP_DIR}" ]] || DEPLOY_TMP_DIR="$(mktemp -d)"
}

deploy_cleanup() {
  [[ -n "${DEPLOY_TMP_DIR}" && -d "${DEPLOY_TMP_DIR}" ]] && rm -rf "${DEPLOY_TMP_DIR}"
}

deploy_state_dir() {
  printf '%s\n' "${RETCON_DEPLOY_STATE_DIR:-${REPO_ROOT}/.retcon/deploy-state}"
}

# Reads strictly NUL-delimited KEY\0VALUE\0 pairs from deploy_plan.py without eval.
deploy_load_py() {
  local _dlp_tmp _dlp_k="" _dlp_v="" _dlp_rc=0
  _dlp_tmp="$(mktemp "${DEPLOY_TMP_DIR}/kv.XXXXXX")"
  python3 "${DEPLOY_PLAN_PY}" "$@" > "${_dlp_tmp}" || _dlp_rc=$?
  if [[ "${_dlp_rc}" -ne 0 ]]; then
    rm -f "${_dlp_tmp}"
    return "${_dlp_rc}"
  fi
  while IFS= read -r -d '' _dlp_k; do
    if ! IFS= read -r -d '' _dlp_v; then
      echo "Error: truncated NUL-delimited output from deploy_plan.py." >&2
      rm -f "${_dlp_tmp}"
      return 2
    fi
    if [[ ! "${_dlp_k}" =~ ^(LEGACY_MISSING_CSV|EXISTING_QUEUE|EXPECTED_IMAGES_JSON|REFRESH_NEEDED|TARGET_REV|(PREVIEW|CURRENT|LIVE|CHANGED|EVAL|MARKER|OUT)_[A-Z0-9_]+|TF_VAR_[a-z][a-z0-9_]*)$ ]]; then
      echo "Error: disallowed variable name '${_dlp_k}' from deploy_plan.py." >&2
      rm -f "${_dlp_tmp}"
      return 2
    fi
    printf -v "${_dlp_k}" '%s' "${_dlp_v}"
    if [[ "${_dlp_k}" == TF_VAR_* ]]; then
      export "${_dlp_k}"
    fi
    _dlp_k=""
  done < "${_dlp_tmp}"
  if [[ -n "${_dlp_k}" ]]; then
    echo "Error: unterminated key in NUL-delimited output from deploy_plan.py." >&2
    rm -f "${_dlp_tmp}"
    return 2
  fi
  rm -f "${_dlp_tmp}"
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
  if [[ "${prefix}" == "retcon/build" ]]; then
    echo "Error: ${label} must not target the shared 'retcon/build' state prefix." >&2
    return 2
  fi
  if [[ -n "${forbidden}" && "${prefix}" == "${forbidden}" ]]; then
    echo "Error: ${label} must not target cross-stack state prefix '${forbidden}'." >&2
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
  terraform -chdir="${dir}" plan -detailed-exitcode -input=false || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    echo "Preview (${label}): no infrastructure changes."
  elif [[ "${rc}" -eq 2 ]]; then
    echo "Preview (${label}): infrastructure changes planned (not applied)."
  else
    echo "Error: terraform plan failed for ${label} (exit ${rc})." >&2
    return "${rc}"
  fi
}

deploy_tf_plan_guarded() {
  local dir="$1" label="$2" allow_deletions="$3" plan_file plan_json rc=0 deletions
  DEPLOY_LAST_APPLY_CHANGED=false
  DEPLOY_LAST_PLAN_HAS_CHANGES=false
  DEPLOY_LAST_PLAN_FILE=""
  plan_file="$(mktemp "${DEPLOY_TMP_DIR}/tfplan.XXXXXX")"
  plan_json="$(mktemp "${DEPLOY_TMP_DIR}/tfplan.json.XXXXXX")"

  terraform -chdir="${dir}" plan -detailed-exitcode -out="${plan_file}" -input=false || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    echo "No Terraform changes for ${label}; skipping apply."
    rm -f "${plan_file}" "${plan_json}"
    return 0
  elif [[ "${rc}" -ne 2 ]]; then
    echo "Error: terraform plan failed for ${label} (exit ${rc})." >&2
    rm -f "${plan_file}" "${plan_json}"
    return "${rc}"
  fi

  if ! terraform -chdir="${dir}" show -json "${plan_file}" > "${plan_json}" \
    || ! deletions="$(python3 "${DEPLOY_PLAN_PY}" check-deletions "${plan_json}")"; then
    echo "Error: failed to inspect Terraform plan JSON for ${label}." >&2
    rm -f "${plan_file}" "${plan_json}"
    return 1
  fi
  rm -f "${plan_json}"

  if [[ -n "${deletions}" && "${allow_deletions}" != "true" ]]; then
    echo "Error: Terraform plan for ${label} includes resource deletion(s) or replacement(s):" >&2
    while IFS= read -r addr; do [[ -n "${addr}" ]] && echo "  - ${addr}" >&2; done <<< "${deletions}"
    echo "Review the plan above and re-run with --allow-deletions (or RETCON_ALLOW_DELETIONS=true) to proceed." >&2
    rm -f "${plan_file}"
    return 1
  fi

  DEPLOY_LAST_PLAN_HAS_CHANGES=true
  DEPLOY_LAST_PLAN_FILE="${plan_file}"
}

deploy_tf_apply_saved() {
  local dir="$1" plan_file="$2"
  DEPLOY_LAST_APPLY_CHANGED=false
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

# Plans, structurally validates, applies (if changed), and updates baseline for --incremental.
deploy_execute_incremental() {
  local dir="$1" label="$2" stack="$3" full_cmd="$4" eval_file="$5" settings_file="$6" suffix="$7"
  shift 7
  local digests_file="" fingerprints_file=""
  if [[ -n "${EVAL_BUILD_CSV}" ]]; then
    digests_file="$(mktemp "${DEPLOY_TMP_DIR}/digests.XXXXXX")"
    fingerprints_file="$(mktemp "${DEPLOY_TMP_DIR}/fingerprints.XXXXXX")"
    echo "[incremental] Building changed image(s): ${EVAL_BUILD_CSV} (concurrency=${BUILD_CONCURRENCY})..."
    deploy_run_build "${BUILD_CONCURRENCY}" "${digests_file}" "${fingerprints_file}" --images "${EVAL_BUILD_CSV}"
    deploy_load_py merge-images --current-json "${CURRENT_IMAGES_JSON}" --built-file "${digests_file}"
  else
    echo "[incremental] All ${stack} images match verified baseline; skipping Cloud Build (0 builds)."
    deploy_load_py merge-images --current-json "${CURRENT_IMAGES_JSON}"
  fi

  local plan_file plan_json rc=0 check_err=""
  plan_file="$(mktemp "${DEPLOY_TMP_DIR}/tfplan-inc.XXXXXX")"
  plan_json="$(mktemp "${DEPLOY_TMP_DIR}/tfplan-inc.json.XXXXXX")"
  terraform -chdir="${dir}" plan -detailed-exitcode -out="${plan_file}" -input=false || rc=$?

  if [[ "${rc}" -eq 0 ]]; then
    rm -f "${plan_file}" "${plan_json}"
    if [[ -n "${CHANGED_CSV}" ]]; then
      echo "Error: image digest(s) changed (${CHANGED_CSV}) but terraform plan reported no changes." >&2
      echo "Refusing to update baseline. Run a full deployment to inspect state: ${full_cmd}" >&2
      return 1
    fi
    if [[ -n "${EVAL_BUILD_CSV}" ]]; then
      deploy_record_write "${eval_file}" "${digests_file}" "${fingerprints_file}" "${settings_file}" "$@"
      echo "Incremental ${stack} rollout: no-op (rebuilt ${EVAL_BUILD_CSV} produced identical digest(s); 0 applies)."
    else
      echo "Incremental ${stack} rollout: no-op (0 builds, 0 applies${suffix})."
    fi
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
  if ! check_err="$(python3 "${DEPLOY_PLAN_PY}" check-incremental "${plan_json}" \
    --stack "${stack}" \
    --current-images-json "${CURRENT_IMAGES_JSON}" \
    --expected-images-json "${EXPECTED_IMAGES_JSON}" \
    --changed-images-json "${CHANGED_IMAGES_JSON}" 2>&1 >/dev/null)"; then
    rm -f "${plan_file}" "${plan_json}"
    echo "Error: incremental rollout aborted — saved Terraform plan for ${label} contains disallowed or unexpected changes:" >&2
    printf '%s\n' "${check_err}" >&2
    echo "No resources were modified. Review the plan above and run a full deployment instead: ${full_cmd}" >&2
    return 1
  fi
  rm -f "${plan_json}"

  # Mark baseline pending strictly after plan validation succeeds and right before apply.
  python3 "${DEPLOY_INPUTS_PY}" record-begin "$@" >/dev/null
  deploy_tf_apply_saved "${dir}" "${plan_file}"
  deploy_record_write "${eval_file}" "${digests_file}" "${fingerprints_file}" "${settings_file}" "$@"
  echo ""
  echo "Incremental ${stack} deployment complete (updated images: ${CHANGED_CSV}${suffix})."
}
