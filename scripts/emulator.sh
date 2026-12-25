#!/usr/bin/env bash
set -euo pipefail

VERSION="1.5.63"
SHA256="12384c2f553196b4c0b383791aa121d3965745cdaa34f7c3027e6d1c18efda0b"
URL="https://storage.googleapis.com/cloud-spanner-emulator/releases/${VERSION}/cloud-spanner-emulator_linux_amd64-${VERSION}.tar.gz"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS_DIR="${REPO_ROOT}/.tools"
EMU_DIR="${TOOLS_DIR}/spanner-emulator-${VERSION}"
ADDR="${SPANNER_EMULATOR_HOST:-localhost:9010}"

if [ ! -x "${EMU_DIR}/emulator_main" ]; then
  mkdir -p "${TOOLS_DIR}"
  TMP_DIR="$(mktemp -d "${TOOLS_DIR}/spanner-emulator.XXXXXX")"
  cleanup() {
    rm -rf "${TMP_DIR}"
  }
  trap cleanup EXIT

  TARBALL="${TMP_DIR}/emulator.tar.gz"
  EXTRACT_DIR="${TMP_DIR}/extract"
  mkdir -p "${EXTRACT_DIR}"

  echo "Downloading Cloud Spanner emulator v${VERSION}..." >&2
  curl -fsSL -o "${TARBALL}" "${URL}"
  echo "${SHA256}  ${TARBALL}" | sha256sum -c - >&2
  tar -xzf "${TARBALL}" -C "${EXTRACT_DIR}"

  rm -rf "${EMU_DIR}"
  mv "${EXTRACT_DIR}" "${EMU_DIR}"
  trap - EXIT
  rm -rf "${TMP_DIR}"
fi

echo "export SPANNER_EMULATOR_HOST=${ADDR}"
exec env LD_LIBRARY_PATH="${EMU_DIR}" "${EMU_DIR}/emulator_main" --host_port="${ADDR}"
