#!/usr/bin/env bash
set -euo pipefail

: "${LAMBDA_FUNCTION_NAME:?Set LAMBDA_FUNCTION_NAME to deploy the artifact.}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARTIFACT="${ROOT_DIR}/dist/enterprise-observability-collector.zip"

if [[ ! -f "${ARTIFACT}" ]]; then
  "${ROOT_DIR}/build.sh"
fi

aws lambda update-function-code --function-name "${LAMBDA_FUNCTION_NAME}" --zip-file "fileb://${ARTIFACT}"
echo "Deployment request submitted for ${LAMBDA_FUNCTION_NAME}"
