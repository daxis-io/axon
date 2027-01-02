#!/usr/bin/env bash

# Entry point for browser-dependency-guardrails.mjs, which documents the arguments.

set -euo pipefail

for tool in rg node; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "missing required tool: $tool" >&2
    exit 127
  fi
done

exec node "$(dirname -- "${BASH_SOURCE[0]}")/browser-dependency-guardrails.mjs" "$@"
