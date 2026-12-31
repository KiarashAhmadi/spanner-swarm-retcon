#!/usr/bin/env bash
set -euo pipefail

# Fast development loop wrapper for the single privately designated, isolated
# persistent Cloud Support Portal stack (M15.2, D43).
# Delegates all logic to demo/infra/portal_dev.py (strict env parsing,
# target/ownership verification, fcntl locking, and read-only status/verify-main).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "${SCRIPT_DIR}/portal_dev.py" "$@"
