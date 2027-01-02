#!/usr/bin/env bash

set -euo pipefail

if ! command -v rg >/dev/null 2>&1; then
  echo "missing required tool: rg" >&2
  exit 127
fi

# Fails on a match, and also when rg itself fails: only exit status 1 means "not found".
refuse_match() {
  local message="$1" status=0
  shift
  rg -n "$@" || status=$?
  if [ "$status" -eq 0 ]; then
    echo "$message" >&2
    exit 1
  elif [ "$status" -ne 1 ]; then
    echo "dependency check could not run: rg exited with status $status" >&2
    exit "$status"
  fi
}

tree="$(cargo tree -p browser-engine-worker --target wasm32-unknown-unknown --locked)"

refuse_match "browser-engine-worker must not pull DataFusion in the default shipped worker graph" \
  '(^|[[:space:]])wasm-datafusion-poc v|(^|[[:space:]])datafusion v' <<<"$tree"

refuse_match "browser-engine-worker must exclude wasm-delta-snapshot from its wasm32 dependency graph" \
  '(^|[[:space:]])wasm-delta-snapshot v' <<<"$tree"

refuse_match "legacy narrow session and shipped worker must not expose a DataFusion feature path" \
  'wasm-query-session/datafusion|wasm-datafusion-poc|sqlparser|^datafusion[[:space:]]*=' crates/wasm-query-session/Cargo.toml crates/browser-engine-worker/Cargo.toml

workspace_tree="$(cargo tree --workspace --target wasm32-unknown-unknown --locked -i wasm-datafusion-poc)"

refuse_match "workspace feature resolution must not route browser-engine-worker through wasm-datafusion-poc" \
  '(^|[[:space:]])browser-engine-worker v' <<<"$workspace_tree"

echo "browser worker dependency boundary verified"
