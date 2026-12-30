#!/usr/bin/env bash
set -euo pipefail

# Build and push Retcon + Cloud Support Portal container images via Cloud Build
# and print immutable digests. Input selection, narrow staging, and deterministic
# fingerprints come from demo/infra/portal_inputs.py (composing platform CORE_IMAGES
# with portal-backend and portal-web via validated generic helpers in infra/).

usage() {
  cat <<'EOF'
Usage: ./demo/infra/build-images.sh [OPTIONS]

Options:
  --with-portal             Build and push all 5 images (controlplane, dashboard, mcp,
                            portal-backend, portal-web). Default when no image flag is given.
  --portal-only             Build and push only portal-backend and portal-web.
  --images <csv>            Subset of: controlplane,dashboard,mcp,portal-backend,portal-web
                            (cannot be combined with --with-portal or --portal-only).
  --concurrency <n>         Max parallel Cloud Build jobs (default: 2; 1 for serial).
  --fingerprints-out <path> Atomically write JSON {image: "sha256:..."} on full success
                            (resolved relative to caller cwd).
  --digests-out <path>      Atomically write JSON {image: "<fq-digest>"} on full success
                            (resolved relative to caller cwd).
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

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
PORTAL_INPUTS="${SCRIPT_DIR}/portal_inputs.py"
source "${REPO_ROOT}/infra/deploy-common.sh"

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
    --portal-only) PORTAL_ONLY=true; shift ;;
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

deploy_validate_concurrency "${CONCURRENCY}" "--concurrency / RETCON_BUILD_CONCURRENCY"

if [[ "${IMAGES_SET}" == true && ( "${WITH_PORTAL}" == true || "${PORTAL_ONLY}" == true ) ]]; then
  echo "Error: --images cannot be combined with --with-portal or --portal-only." >&2; exit 2
fi
if [[ "${WITH_PORTAL}" == true && "${PORTAL_ONLY}" == true ]]; then
  echo "Error: --with-portal cannot be combined with --portal-only." >&2; exit 2
fi

if [[ "${IMAGES_SET}" == true ]]; then
  [[ -n "${IMAGES_CSV}" ]] || { echo "Error: --images must not be empty." >&2; exit 2; }
elif [[ "${PORTAL_ONLY}" == true ]]; then
  IMAGES_CSV="portal-backend,portal-web"
else
  IMAGES_CSV="controlplane,dashboard,mcp,portal-backend,portal-web"
fi

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
BUILD_SA="${RETCON_BUILD_SA:-retcon-build@${PROJECT}.iam.gserviceaccount.com}"
TAG="${RETCON_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo "src")}"
REGISTRY_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}"

TMP_DIR="$(mktemp -d)"
cleanup() {
  deploy_builds_cleanup
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Validate --images, sanitize tag, generate unique IDs, and stage all selected
# images in one call so invalid/unsafe inputs fail fast with zero submissions.
PREP_RC=0
PREP_OUT="$(python3 "${PORTAL_INPUTS}" build-prep \
  --repo-root="${REPO_ROOT}" --images="${IMAGES_CSV}" --tag="${TAG}" --dest-root="${TMP_DIR}")" || PREP_RC=$?
if [[ "${PREP_RC}" -ne 0 ]]; then
  exit "${PREP_RC}"
fi

SAFE_TAG="" RUN_ID=""
declare -a SELECTED_IMAGES=() IMAGE_PAIRS=()
while IFS= read -r line; do
  case "${line}" in
    SAFE_TAG=*) SAFE_TAG="${line#SAFE_TAG=}" ;;
    RUN_ID=*)   RUN_ID="${line#RUN_ID=}" ;;
    IMAGE=*)
      rest="${line#IMAGE=}"
      img_name="${rest%% *}"
      img_rand="${rest#* }"
      SELECTED_IMAGES+=("${img_name}")
      IMAGE_PAIRS+=("${img_name}:${img_rand}")
      ;;
  esac
done <<< "${PREP_OUT}"

if [[ "${#SELECTED_IMAGES[@]}" -eq 0 ]]; then
  echo "Error: build-prep produced no images." >&2
  exit 1
fi
CANONICAL_CSV="$(IFS=,; echo "${SELECTED_IMAGES[*]}")"

deploy_execute_builds \
  "${TMP_DIR}" "${PROJECT}" "${REGION}" "${REGISTRY_BASE}" "${BUILD_BUCKET}" "${BUILD_SA}" \
  "${SAFE_TAG}" "${RUN_ID}" "${CONCURRENCY}" "${ENV_OUTPUT}" "${IMAGE_PAIRS[@]}"

if [[ -n "${FINGERPRINTS_OUT}" || -n "${DIGESTS_OUT}" ]]; then
  wargs=(write-build-outputs --images="${CANONICAL_CSV}" --dest-root="${TMP_DIR}")
  [[ -n "${FINGERPRINTS_OUT}" ]] && wargs+=(--fingerprints-out="${FINGERPRINTS_OUT}")
  [[ -n "${DIGESTS_OUT}" ]] && wargs+=(--digests-out="${DIGESTS_OUT}")
  python3 "${PORTAL_INPUTS}" "${wargs[@]}"
fi

deploy_print_built_images \
  "${TMP_DIR}" "${ENV_OUTPUT}" "${SAFE_TAG}" "${RUN_ID}" \
  "Retcon portal" "${SELECTED_IMAGES[@]}"
