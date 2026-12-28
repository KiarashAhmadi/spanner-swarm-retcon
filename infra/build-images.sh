#!/usr/bin/env bash
set -euo pipefail

# Build and push Retcon container images via Cloud Build and print immutable digests.
# Images:
#   - controlplane (context: controlplane/)
#   - dashboard    (context: dashboard/)
#   - mcp            (context: repo root, -f mcp/Dockerfile)
#   - smoke-sink     (optional, --with-smoke-sink; context: repo root, -f e2e/smoke_sink/Dockerfile)
#   - portal-backend (optional, --with-portal/--portal-only; context: repo root, demo/cloudbuild.yaml)
#   - portal-web     (optional, --with-portal/--portal-only; context: dashboard/, dashboard/cloudbuild.support.yaml)

usage() {
  cat <<'EOF'
Usage: ./infra/build-images.sh [OPTIONS]

Options:
  --with-smoke-sink  Also build and push the smoke-sink image (e2e/smoke_sink/Dockerfile).
  --with-portal      Also build and push portal-backend and portal-web images.
  --portal-only      Build and push only portal-backend and portal-web images.
  --skip-mcp         Skip building the Retcon MCP server image (mcp/Dockerfile).
  --env              Print KEY=VALUE lines on stdout (logs go to stderr).
  -h, --help         Show this help message.

Environment:
  RETCON_SPANNER_PROJECT   GCP project ID (required)
  RETCON_REGION            GCP region (default: europe-west1)
  RETCON_AR_REPO           Artifact Registry repo ID (default: retcon)
  RETCON_BUILD_BUCKET      Cloud Build source staging bucket (default: <project>-retcon-build-sources)
  RETCON_BUILD_SA          Cloud Build service account email (default: retcon-build@<project>.iam.gserviceaccount.com)
  RETCON_IMAGE_TAG         Image tag (default: short git HEAD SHA)
EOF
}

WITH_SMOKE_SINK="${RETCON_SMOKE_FIXTURES:-false}"
WITH_PORTAL=false
PORTAL_ONLY=false
BUILD_MCP="${RETCON_ENABLE_MCP:-true}"
ENV_OUTPUT=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --with-smoke-sink)
      WITH_SMOKE_SINK=true
      shift
      ;;
    --with-portal)
      WITH_PORTAL=true
      shift
      ;;
    --portal-only)
      WITH_PORTAL=true
      PORTAL_ONLY=true
      shift
      ;;
    --skip-mcp)
      BUILD_MCP=false
      shift
      ;;
    --env)
      ENV_OUTPUT=true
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

PROJECT="${RETCON_SPANNER_PROJECT:?Set RETCON_SPANNER_PROJECT to your GCP project ID}"
REGION="${RETCON_REGION:-europe-west1}"
AR_REPO="${RETCON_AR_REPO:-retcon}"
BUILD_BUCKET="${RETCON_BUILD_BUCKET:-${PROJECT}-retcon-build-sources}"
BUILD_SA="${RETCON_BUILD_SA:-retcon-build@${PROJECT}.iam.gserviceaccount.com}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TAG="${RETCON_IMAGE_TAG:-$(git -C "${REPO_ROOT}" rev-parse --short HEAD)}"
REGISTRY_BASE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}"

TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

log() {
  if [[ "${ENV_OUTPUT}" == true ]]; then
    echo "$*" >&2
  else
    echo "$*"
  fi
}

# Strict ignore list for repo-root builds so local secrets, caches, and node_modules are never uploaded.
ROOT_IGNORE="${TMP_DIR}/.gcloudignore"
cat > "${ROOT_IGNORE}" <<'EOF'
.git/
.env
.env.*
retcon.yaml
*.tfvars
.terraform/
**/.terraform/
*.tfstate*
**/*.tfstate*
.venv/
**/.venv/
__pycache__/
**/__pycache__/
*.pyc
.pytest_cache/
**/.pytest_cache/
.ruff_cache/
**/.ruff_cache/
dashboard/web/node_modules/
dashboard/web/dist/
dashboard/web/dist-support/
dashboard/dashboard
EOF

resolve_digest() {
  local image_base="$1"
  local tag="$2"
  local full_ref="${image_base}:${tag}"
  local fq_digest
  fq_digest="$(gcloud artifacts docker images describe "${full_ref}" \
    --project="${PROJECT}" \
    --format='value(image_summary.fully_qualified_digest)' 2>/dev/null || true)"
  if [[ -n "${fq_digest}" ]]; then
    echo "${fq_digest}"
    return 0
  fi
  local digest
  digest="$(gcloud artifacts docker images describe "${full_ref}" \
    --project="${PROJECT}" \
    --format='value(image_summary.digest)')"
  if [[ -z "${digest}" ]]; then
    echo "Error: failed to resolve digest for ${full_ref}" >&2
    exit 1
  fi
  echo "${image_base}@${digest}"
}

build_with_config() {
  local name="$1"
  local context_dir="$2"
  local config_file="$3"
  local ignore_file="${4:-}"

  local image_base="${REGISTRY_BASE}/${name}"
  local image_sha="${image_base}:${TAG}"
  local image_latest="${image_base}:latest"

  log "Building '${name}' (${image_sha}) via Cloud Build in ${REGION}..."
  local cmd=(
    gcloud builds submit "${context_dir}"
    --region="${REGION}"
    --config="${config_file}"
    --gcs-source-staging-dir="gs://${BUILD_BUCKET}/source"
    --service-account="projects/${PROJECT}/serviceAccounts/${BUILD_SA}"
    --substitutions="_IMAGE=${image_sha},_IMAGE_LATEST=${image_latest}"
    --project="${PROJECT}"
    --quiet
  )
  if [[ -n "${ignore_file}" ]]; then
    cmd+=(--ignore-file="${ignore_file}")
  fi

  if [[ "${ENV_OUTPUT}" == true ]]; then
    "${cmd[@]}" >&2
  else
    "${cmd[@]}"
  fi

  resolve_digest "${image_base}" "${TAG}"
}

write_root_cloudbuild() {
  local dockerfile="$1"
  local out_file="$2"
  cat > "${out_file}" <<EOF
steps:
  - name: 'gcr.io/cloud-builders/docker'
    args:
      - 'build'
      - '-f'
      - '${dockerfile}'
      - '-t'
      - '\${_IMAGE}'
      - '-t'
      - '\${_IMAGE_LATEST}'
      - '.'

images:
  - '\${_IMAGE}'
  - '\${_IMAGE_LATEST}'

options:
  logging: CLOUD_LOGGING_ONLY
EOF
}

CONTROLPLANE_IMAGE=""
DASHBOARD_IMAGE=""
MCP_IMAGE=""
SMOKE_SINK_IMAGE=""
PORTAL_BACKEND_IMAGE=""
PORTAL_WEB_IMAGE=""

if [[ "${PORTAL_ONLY}" != true ]]; then
  CONTROLPLANE_IMAGE="$(build_with_config "controlplane" "${REPO_ROOT}/controlplane" "${REPO_ROOT}/controlplane/cloudbuild.yaml")"
  DASHBOARD_IMAGE="$(build_with_config "dashboard" "${REPO_ROOT}/dashboard" "${REPO_ROOT}/dashboard/cloudbuild.yaml")"

  if [[ "${BUILD_MCP}" == true ]]; then
    MCP_CB="${TMP_DIR}/mcp.cloudbuild.yaml"
    write_root_cloudbuild "mcp/Dockerfile" "${MCP_CB}"
    MCP_IMAGE="$(build_with_config "mcp" "${REPO_ROOT}" "${MCP_CB}" "${ROOT_IGNORE}")"
  fi

  if [[ "${WITH_SMOKE_SINK}" == true ]]; then
    SMOKE_CB="${TMP_DIR}/smoke_sink.cloudbuild.yaml"
    write_root_cloudbuild "e2e/smoke_sink/Dockerfile" "${SMOKE_CB}"
    SMOKE_SINK_IMAGE="$(build_with_config "smoke-sink" "${REPO_ROOT}" "${SMOKE_CB}" "${ROOT_IGNORE}")"
  fi
fi

if [[ "${WITH_PORTAL}" == true ]]; then
  PORTAL_BACKEND_IMAGE="$(build_with_config "portal-backend" "${REPO_ROOT}" "${REPO_ROOT}/demo/cloudbuild.yaml" "${ROOT_IGNORE}")"
  PORTAL_WEB_IMAGE="$(build_with_config "portal-web" "${REPO_ROOT}/dashboard" "${REPO_ROOT}/dashboard/cloudbuild.support.yaml")"
fi

if [[ "${ENV_OUTPUT}" == true ]]; then
  if [[ "${PORTAL_ONLY}" != true ]]; then
    printf 'CONTROLPLANE_IMAGE=%s\n' "${CONTROLPLANE_IMAGE}"
    printf 'DASHBOARD_IMAGE=%s\n' "${DASHBOARD_IMAGE}"
    printf 'MCP_IMAGE=%s\n' "${MCP_IMAGE}"
    printf 'SMOKE_SINK_IMAGE=%s\n' "${SMOKE_SINK_IMAGE}"
  fi
  if [[ "${WITH_PORTAL}" == true ]]; then
    printf 'PORTAL_BACKEND_IMAGE=%s\n' "${PORTAL_BACKEND_IMAGE}"
    printf 'PORTAL_WEB_IMAGE=%s\n' "${PORTAL_WEB_IMAGE}"
  fi
else
  echo ""
  echo "Built and pushed Retcon images (tag=${TAG}):"
  if [[ "${PORTAL_ONLY}" != true ]]; then
    echo "  controlplane:   ${CONTROLPLANE_IMAGE}"
    echo "  dashboard:      ${DASHBOARD_IMAGE}"
    if [[ -n "${MCP_IMAGE}" ]]; then
      echo "  mcp:            ${MCP_IMAGE}"
    fi
    if [[ -n "${SMOKE_SINK_IMAGE}" ]]; then
      echo "  smoke-sink:     ${SMOKE_SINK_IMAGE}"
    fi
  fi
  if [[ "${WITH_PORTAL}" == true ]]; then
    echo "  portal-backend: ${PORTAL_BACKEND_IMAGE}"
    echo "  portal-web:     ${PORTAL_WEB_IMAGE}"
  fi
fi
