#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 0 ]]; then
  printf 'Usage: bash scripts/check-contract.sh\n' >&2
  exit 2
fi
command -v node >/dev/null || { printf 'Node.js 24 is required.\n' >&2; exit 1; }
cd "$(dirname "$0")/.."
if [[ ! -r ../GeePrivacySafeguards/src/privacy.mjs ]]; then
  printf 'Check out GeePrivacySafeguards beside GeeAgentTelemetry.\n' >&2
  exit 1
fi
node scripts/check-contract.mjs
