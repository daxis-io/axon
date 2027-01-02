#!/usr/bin/env bash

set -euo pipefail

if ! command -v rg >/dev/null 2>&1; then
  echo "missing required tool: rg" >&2
  exit 127
fi

profile=""
forwarded_arguments=()
for argument in "$@"; do
  if [[ "$argument" == "--production" ]]; then
    profile="production"
  else
    forwarded_arguments+=("$argument")
  fi
done
if [[ "$profile" == "production" ]]; then
  script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  exec python3 "$script_dir/verify_wasm_stack_lock_v2.py" "${forwarded_arguments[@]}"
fi

echo "Usage: verify_upstream_wasm_fork_stack.sh --production [--bootstrap|--ci|--final]" >&2
exit 2
