#!/usr/bin/env bash
set -euo pipefail

BUILD_DIR="${1:-build}"
TSAN="${LEASEFLOW_ENABLE_TSAN:-OFF}"

cmake -S . -B "${BUILD_DIR}" -DLEASEFLOW_ENABLE_TSAN="${TSAN}"
cmake --build "${BUILD_DIR}" -j
ctest --test-dir "${BUILD_DIR}" --output-on-failure
