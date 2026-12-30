#!/usr/bin/env bash
set -euo pipefail

# Build and push core Retcon container images via Cloud Build and print immutable digests.
# Input selection, narrow staging, and deterministic fingerprints come from
# infra/deploy_inputs.py (single source of truth). Each submission gets a unique
# tag so digest resolution never races on mutable `latest` or a short SHA.

usage() {
  cat <<'EOF'
Usage: ./infra/build-images.sh [OPTIONS]

Options:
  --images <csv>            Subset of: controlplane,dashboard,mcp (default: all three).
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

IMAGES_CSV=""
IMAGES_SET=false
CONCURRENCY="${RETCON_BUILD_CONCURRENCY:-2}"
FINGERPRINTS_OUT=""
DIGESTS_OUT=""
ENV_OUTPUT=false

while [[ $# -gt 0 ]]; do
  case "$1" in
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

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
# shellcheck source=deploy-common.sh
source "${SCRIPT_DIR}/deploy-common.sh"

deploy_validate_concurrency "${CONCURRENCY}" "--concurrency / RETCON_BUILD_CONCURRENCY"
if [[ "${IMAGES_SET}" == true ]]; then
  [[ -n "${IMAGES_CSV}" ]] || { echo "Error: --images must not be empty." >&2; exit 2; }
else
  IMAGES_CSV="controlplane,dashboard,mcp"
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
BUILD_SA="${RETCON_BUILD_SA:-retcon-build@${PROJECT}.iam.gserviceaccount.com}"

TAG="${RETCON_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo "src")}"
REGISTRY_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}"

DEPLOY_BUILD_TMP_DIR="$(mktemp -d)"
trap deploy_builds_cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Validate --images, sanitize tag, generate unique IDs, and stage all selected
# images in one call so invalid/unsafe inputs fail fast with zero submissions.
PREP_RC=0
PREP_OUT="$(python3 "${DEPLOY_INPUTS_PY}" build-prep \
  --repo-root="${REPO_ROOT}" --images="${IMAGES_CSV}" --tag="${TAG}" \
  --dest-root="${DEPLOY_BUILD_TMP_DIR}")" || PREP_RC=$?
if [[ "${PREP_RC}" -ne 0 ]]; then
  exit "${PREP_RC}"
fi

SAFE_TAG="" RUN_ID=""
declare -a SELECTED_IMAGES=() BUILD_SPECS=()
while IFS= read -r line; do
  case "${line}" in
    SAFE_TAG=*) SAFE_TAG="${line#SAFE_TAG=}" ;;
    RUN_ID=*)   RUN_ID="${line#RUN_ID=}" ;;
    IMAGE=*)
      rest="${line#IMAGE=}"
      img="${rest%% *}"
      rand="${rest#* }"
      SELECTED_IMAGES+=("${img}")
      BUILD_SPECS+=("${img}:${rand}")
      ;;
  esac
done <<< "${PREP_OUT}"
CANONICAL_CSV="$(IFS=,; echo "${SELECTED_IMAGES[*]}")"

deploy_execute_builds \
  "${DEPLOY_BUILD_TMP_DIR}" "${PROJECT}" "${REGION}" "${REGISTRY_BASE}" \
  "${BUILD_BUCKET}" "${BUILD_SA}" "${SAFE_TAG}" "${RUN_ID}" \
  "${CONCURRENCY}" "${ENV_OUTPUT}" "${BUILD_SPECS[@]}"

if [[ -n "${FINGERPRINTS_OUT}" || -n "${DIGESTS_OUT}" ]]; then
  wargs=(write-build-outputs --images="${CANONICAL_CSV}" --dest-root="${DEPLOY_BUILD_TMP_DIR}")
  [[ -n "${FINGERPRINTS_OUT}" ]] && wargs+=(--fingerprints-out="${FINGERPRINTS_OUT}")
  [[ -n "${DIGESTS_OUT}" ]] && wargs+=(--digests-out="${DIGESTS_OUT}")
  python3 "${DEPLOY_INPUTS_PY}" "${wargs[@]}"
fi

deploy_print_built_images \
  "${DEPLOY_BUILD_TMP_DIR}" "${ENV_OUTPUT}" "${SAFE_TAG}" "${RUN_ID}" \
  "Retcon" "${SELECTED_IMAGES[@]}"
