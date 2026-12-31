#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export API_URL="${API_URL:-http://127.0.0.1:8080}"
exec go test -tags=e2e -run '^TestSmoke$' -count=1 -timeout=50s -v ./tests/e2e
