#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIST_DIR="${ROOT_DIR}/dist"
ARTIFACT="${DIST_DIR}/enterprise-observability-collector.zip"

rm -rf "${DIST_DIR}"
mkdir -p "${DIST_DIR}/package"
cp -R "${ROOT_DIR}/common" "${ROOT_DIR}/collectors" "${ROOT_DIR}/config" "${ROOT_DIR}/dq" "${ROOT_DIR}/models" "${ROOT_DIR}/handler.py" "${DIST_DIR}/package/"
(cd "${DIST_DIR}/package" && zip -qr "${ARTIFACT}" .)
echo "Created ${ARTIFACT}"
