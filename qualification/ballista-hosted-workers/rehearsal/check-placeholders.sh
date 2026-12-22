#!/usr/bin/env bash
set -euo pipefail
umask 077
wrangler=$1
scratch=$2
mkdir -p "$scratch"
export WRANGLER_SEND_METRICS=false WRANGLER_HIDE_BANNER=true WRANGLER_LOG_PATH="$scratch/logs"

for role in door leaf stop; do
  output="$scratch/$role.log"
  if "$wrangler" types --config "wrangler.$role.toml" "$scratch/$role.d.ts"     --include-runtime=false > "$output" 2>&1; then
    echo "Raw $role config passed Wrangler validation"
    exit 1
  fi
  if ! grep -F "alphanumeric and lowercase with dashes only but got \"<operator-$role-name>\"" "$output"; then
    cat "$output"
    exit 1
  fi
  printf '{"test":"raw_%s_placeholder_refused","result":"pass"}\n' "$role"
done
