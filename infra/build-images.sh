#!/usr/bin/env bash
set -euo pipefail

# Build and push Retcon container images via Cloud Build and print immutable digests.
# Input selection, narrow staging, and deterministic fingerprints come from
# infra/deploy_inputs.py (single source of truth). Each submission gets a unique
# tag so digest resolution never races on mutable `latest` or a short SHA.

usage() {
  cat <<'EOF'
Usage: ./infra/build-images.sh [OPTIONS]

Options:
  --with-portal             Also build and push portal-backend and portal-web.
  --portal-only             Build and push only portal-backend and portal-web.
  --images <csv>            Subset of: controlplane,dashboard,mcp,portal-backend,portal-web
                            (cannot be combined with --with-portal or --portal-only).
  --concurrency <n>         Max parallel Cloud Build jobs (default: 2; 1 for serial).
  --fingerprints-out <path> Atomically write JSON {image: "sha256:..."} on full success.
  --digests-out <path>      Atomically write JSON {image: "<fq-digest>"} on full success.
  --env                     Print KEY=VALUE lines on stdout (logs/timings go to stderr).
  -h, --help                Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_AR_REPO           Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET      Cloud Build source bucket (default: <project>-retcon-build-sources)
  RETCON_BUILD_SA          Cloud Build SA email (default: retcon-build@<project>.iam.gserviceaccount.com)
  RETCON_IMAGE_TAG         Image tag prefix (default: short git HEAD SHA or 'src'); a unique
                           submission suffix is appended for digest resolution.
  RETCON_BUILD_CONCURRENCY Max parallel builds (default: 2; overridden by --concurrency).
EOF
}

WITH_PORTAL=false
PORTAL_ONLY=false
IMAGES_CSV=""
IMAGES_SET=false
CONCURRENCY="${RETCON_BUILD_CONCURRENCY:-2}"
FINGERPRINTS_OUT=""
DIGESTS_OUT=""
ENV_OUTPUT=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --with-portal) WITH_PORTAL=true; shift ;;
    --portal-only) WITH_PORTAL=true; PORTAL_ONLY=true; shift ;;
    --images)
      [[ $# -ge 2 ]] || { echo "Error: --images requires a value." >&2; exit 2; }
      IMAGES_CSV="$2"; IMAGES_SET=true; shift 2 ;;
    --concurrency)
      [[ $# -ge 2 ]] || { echo "Error: --concurrency requires a value." >&2; exit 2; }
      CONCURRENCY="$2"; shift 2 ;;
    --fingerprints-out)
      [[ $# -ge 2 ]] || { echo "Error: --fingerprints-out requires a value." >&2; exit 2; }
      FINGERPRINTS_OUT="$2"; shift 2 ;;
    --digests-out)
      [[ $# -ge 2 ]] || { echo "Error: --digests-out requires a value." >&2; exit 2; }
      DIGESTS_OUT="$2"; shift 2 ;;
    --env) ENV_OUTPUT=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "${CONCURRENCY}" =~ ^[1-9][0-9]*$ ]] || {
  echo "Error: --concurrency / RETCON_BUILD_CONCURRENCY must be a positive integer." >&2; exit 2
}
if [[ "${IMAGES_SET}" == true && ( "${WITH_PORTAL}" == true || "${PORTAL_ONLY}" == true ) ]]; then
  echo "Error: --images cannot be combined with --with-portal or --portal-only." >&2; exit 2
fi
if [[ "${IMAGES_SET}" == true ]]; then
  [[ -n "${IMAGES_CSV}" ]] || { echo "Error: --images must not be empty." >&2; exit 2; }
elif [[ "${PORTAL_ONLY}" == true ]]; then
  IMAGES_CSV="portal-backend,portal-web"
elif [[ "${WITH_PORTAL}" == true ]]; then
  IMAGES_CSV="controlplane,dashboard,mcp,portal-backend,portal-web"
else
  IMAGES_CSV="controlplane,dashboard,mcp"
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
BUILD_SA="${RETCON_BUILD_SA:-retcon-build@${PROJECT}.iam.gserviceaccount.com}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
DEPLOY_INPUTS="${SCRIPT_DIR}/deploy_inputs.py"
TAG="${RETCON_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo "src")}"
REGISTRY_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}"

TMP_DIR="$(mktemp -d)"
mkdir -p "${TMP_DIR}/logs" "${TMP_DIR}/digests" "${TMP_DIR}/status" "${TMP_DIR}/elapsed"
EMPTY_IGNORE="${TMP_DIR}/.gcloudignore.exact"
printf '# Exact staged context produced by infra/deploy_inputs.py.\n' > "${EMPTY_IGNORE}"

declare -a ACTIVE_PIDS=() ACTIVE_NAMES=()
cleanup() {
  local pid
  for pid in "${ACTIVE_PIDS[@]}"; do kill "${pid}" 2>/dev/null || true; done
  for pid in "${ACTIVE_PIDS[@]}"; do wait "${pid}" 2>/dev/null || true; done
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

log() { [[ "${ENV_OUTPUT}" == true ]] && echo "$*" >&2 || echo "$*"; }

now_ms() {
  if [[ -n "${EPOCHREALTIME:-}" ]]; then
    local raw="${EPOCHREALTIME//[.,]/}"
    printf '%s\n' "${raw%???}"
  else
    date +%s000
  fi
}

fmt_ms() {
  local ms="$1"
  (( ms < 0 )) && ms=0
  printf '%d.%02ds\n' "$((ms / 1000))" "$(((ms % 1000) / 10))"
}

validate_digest() {
  local base="$1" ref="$2"
  [[ "${ref}" != *[[:space:]]* && "${ref}" == *@* && "${ref%%@*}" == "${base}" && "${ref#*@}" =~ ^sha256:[0-9a-f]{64}$ ]]
}

resolve_digest() {
  local base="$1" tag="$2" log_file="$3" ref="${1}:${2}" fq="" raw=""
  fq="$(gcloud artifacts docker images describe "${ref}" --project="${PROJECT}" \
    --format='value(image_summary.fully_qualified_digest)' 2>>"${log_file}" || true)"
  fq="${fq//[$'\r\n']/}"
  if [[ -z "${fq}" ]]; then
    raw="$(gcloud artifacts docker images describe "${ref}" --project="${PROJECT}" \
      --format='value(image_summary.digest)' 2>>"${log_file}" || true)"
    raw="${raw//[$'\r\n']/}"
    [[ -n "${raw}" ]] && fq="${base}@${raw}"
  fi
  if ! validate_digest "${base}" "${fq}"; then
    echo "Error: resolved digest for ${ref} is missing or invalid: '${fq}'" >>"${log_file}"
    return 1
  fi
  printf '%s\n' "${fq}"
}

TOTAL_START_MS="$(now_ms)"

# Validate --images, sanitize tag, generate unique IDs, and stage all selected
# images in one call so invalid/unsafe inputs fail fast with zero submissions.
PREP_RC=0
PREP_OUT="$(python3 "${DEPLOY_INPUTS}" build-prep \
  --repo-root="${REPO_ROOT}" --images="${IMAGES_CSV}" --tag="${TAG}" --dest-root="${TMP_DIR}")" || PREP_RC=$?
if [[ "${PREP_RC}" -ne 0 ]]; then
  exit "${PREP_RC}"
fi

SAFE_TAG="" RUN_ID=""
declare -a SELECTED_IMAGES=() JOB_RANDS=()
while IFS= read -r line; do
  case "${line}" in
    SAFE_TAG=*) SAFE_TAG="${line#SAFE_TAG=}" ;;
    RUN_ID=*)   RUN_ID="${line#RUN_ID=}" ;;
    IMAGE=*)
      rest="${line#IMAGE=}"
      SELECTED_IMAGES+=("${rest%% *}")
      JOB_RANDS+=("${rest#* }")
      ;;
  esac
done <<< "${PREP_OUT}"
CANONICAL_CSV="$(IFS=,; echo "${SELECTED_IMAGES[*]}")"

log "Building ${#SELECTED_IMAGES[@]} image(s): ${SELECTED_IMAGES[*]} (concurrency=${CONCURRENCY})"

run_worker() {
  local name="$1" rand="$2" start_ms rc=0 resolved=""
  local base="${REGISTRY_BASE}/${name}" tag="${SAFE_TAG}-${RUN_ID}-${rand}"
  local log_file="${TMP_DIR}/logs/${name}.log"
  start_ms="$(now_ms)"
  {
    echo "Building '${name}' (${base}:${tag}) via Cloud Build in ${REGION}..."
    gcloud builds submit "${TMP_DIR}/stage/${name}" \
      --region="${REGION}" \
      --config="${TMP_DIR}/config/${name}.yaml" \
      --ignore-file="${EMPTY_IGNORE}" \
      --gcs-source-staging-dir="gs://${BUILD_BUCKET}/source" \
      --service-account="projects/${PROJECT}/serviceAccounts/${BUILD_SA}" \
      --substitutions="_IMAGE=${base}:${tag},_IMAGE_LATEST=${base}:latest" \
      --project="${PROJECT}" \
      --quiet
  } >"${log_file}" 2>&1 || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    resolved="$(resolve_digest "${base}" "${tag}" "${log_file}")" || rc=$?
    [[ "${rc}" -eq 0 ]] && printf '%s\n' "${resolved}" > "${TMP_DIR}/digests/${name}.txt"
  fi
  fmt_ms "$(($(now_ms) - start_ms))" > "${TMP_DIR}/elapsed/${name}.txt"
  printf '%s\n' "${rc}" > "${TMP_DIR}/status/${name}.rc"
  exit "${rc}"
}

declare -a FAILED_NAMES=() FAILED_CODES=()
record_done() {
  local name="$1" rc="1" elapsed="?"
  [[ -f "${TMP_DIR}/status/${name}.rc" ]] && rc="$(tr -d '[:space:]' < "${TMP_DIR}/status/${name}.rc")"
  [[ "${rc}" =~ ^[0-9]+$ ]] || rc="1"
  [[ -f "${TMP_DIR}/elapsed/${name}.txt" ]] && elapsed="$(cat "${TMP_DIR}/elapsed/${name}.txt")"
  if [[ "${rc}" -eq 0 ]]; then
    log "Built '${name}' in ${elapsed}."
  else
    log "Failed '${name}' (exit ${rc}) after ${elapsed}."
    FAILED_NAMES+=("${name}"); FAILED_CODES+=("${rc}")
  fi
}

wait_for_slot() {
  wait -n 2>/dev/null || sleep 0.05
  local -a np=() nn=()
  local i pid name
  for i in "${!ACTIVE_PIDS[@]}"; do
    pid="${ACTIVE_PIDS[$i]}"; name="${ACTIVE_NAMES[$i]}"
    if [[ -f "${TMP_DIR}/status/${name}.rc" ]] || ! kill -0 "${pid}" 2>/dev/null; then
      wait "${pid}" 2>/dev/null || true
      record_done "${name}"
    else
      np+=("${pid}"); nn+=("${name}")
    fi
  done
  ACTIVE_PIDS=("${np[@]}"); ACTIVE_NAMES=("${nn[@]}")
}

for i in "${!SELECTED_IMAGES[@]}"; do
  while (( ${#ACTIVE_PIDS[@]} >= CONCURRENCY )); do wait_for_slot; done
  if (( ${#FAILED_NAMES[@]} > 0 )); then
    log "Skipping '${SELECTED_IMAGES[$i]}' because an earlier build failed."
    break
  fi
  log "Submitting '${SELECTED_IMAGES[$i]}'..."
  ( run_worker "${SELECTED_IMAGES[$i]}" "${JOB_RANDS[$i]}" ) &
  ACTIVE_PIDS+=("$!"); ACTIVE_NAMES+=("${SELECTED_IMAGES[$i]}")
done

for i in "${!ACTIVE_PIDS[@]}"; do
  wait "${ACTIVE_PIDS[$i]}" 2>/dev/null || true
  record_done "${ACTIVE_NAMES[$i]}"
done
ACTIVE_PIDS=(); ACTIVE_NAMES=()

TOTAL_ELAPSED="$(fmt_ms "$(($(now_ms) - TOTAL_START_MS))")"
if (( ${#FAILED_NAMES[@]} > 0 )); then
  for i in "${!FAILED_NAMES[@]}"; do
    echo "=== Build failed: ${FAILED_NAMES[$i]} (exit ${FAILED_CODES[$i]}) ===" >&2
    cat "${TMP_DIR}/logs/${FAILED_NAMES[$i]}.log" >&2 2>/dev/null || true
    echo "=== End log: ${FAILED_NAMES[$i]} ===" >&2
  done
  echo "Error: ${#FAILED_NAMES[@]} build(s) failed (${FAILED_NAMES[*]}) after ${TOTAL_ELAPSED}." >&2
  exit 1
fi

for name in "${SELECTED_IMAGES[@]}"; do
  d="$(tr -d '[:space:]' < "${TMP_DIR}/digests/${name}.txt" 2>/dev/null || true)"
  validate_digest "${REGISTRY_BASE}/${name}" "${d}" || {
    echo "Error: invalid or missing digest for '${name}'." >&2; exit 1
  }
done

if [[ -n "${FINGERPRINTS_OUT}" || -n "${DIGESTS_OUT}" ]]; then
  wargs=(write-build-outputs --images="${CANONICAL_CSV}" --dest-root="${TMP_DIR}")
  [[ -n "${FINGERPRINTS_OUT}" ]] && wargs+=(--fingerprints-out="${FINGERPRINTS_OUT}")
  [[ -n "${DIGESTS_OUT}" ]] && wargs+=(--digests-out="${DIGESTS_OUT}")
  python3 "${DEPLOY_INPUTS}" "${wargs[@]}"
fi

log "All ${#SELECTED_IMAGES[@]} image build(s) succeeded in ${TOTAL_ELAPSED}."
if [[ "${ENV_OUTPUT}" == true ]]; then
  for name in "${SELECTED_IMAGES[@]}"; do
    key="${name//-/_}"; key="${key^^}_IMAGE"
    printf '%s=%s\n' "${key}" "$(tr -d '[:space:]' < "${TMP_DIR}/digests/${name}.txt")"
  done
else
  echo ""
  echo "Built and pushed Retcon images (tag prefix=${SAFE_TAG}, run=${RUN_ID}):"
  for name in "${SELECTED_IMAGES[@]}"; do
    printf '  %-15s %s\n' "${name}:" "$(tr -d '[:space:]' < "${TMP_DIR}/digests/${name}.txt")"
  done
fi
