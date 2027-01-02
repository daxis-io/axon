#!/usr/bin/env bash

# Scans a browser package's dependency graph and its built WASM for denied dependencies and
# secret-like markers.
#
#   verify_browser_dependency_guardrails.sh [artifact.wasm]
#       Scan one WASM file. Defaults to the legacy browser-engine-worker; set
#       AXON_BROWSER_DEPENDENCY_PACKAGE for another package.
#   verify_browser_dependency_guardrails.sh --shipped <static-dir | package.tgz>...
#       Scan axon-web-wasm as shipped. Each target must hold exactly one WASM file, and every copy
#       must be byte-identical, so the bytes are scanned once.
#
# Anything missing, ambiguous or unreadable fails the check.

set -euo pipefail

fail() {
  echo "$1" >&2
  exit 1
}

for tool in rg shasum tar; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "missing required tool: $tool" >&2
    exit 127
  fi
done

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
tree_file="$work/tree.txt"
matches="$work/matches.txt"

# Fails when the pattern matches, and also when grep itself fails (status above 1).
reject_matches() {
  local message="$1" grep_flags="$2" pattern="$3" status=0
  shift 3
  LC_ALL=C grep "$grep_flags" -e "$pattern" -- "$@" > "$matches" || status=$?
  case "$status" in
    0)
      echo "$message" >&2
      sed -n '1,20p' "$matches" >&2
      exit 1
      ;;
    1) ;;
    *) fail "browser guardrails failed: grep exited with status $status" ;;
  esac
}

# Sets `artifact` to the single WASM file in a built static directory or packed npm tarball.
find_packaged_wasm() {
  local target="$1" listing="$work/listing.txt" entry wasm=()
  if [ -d "$target" ]; then
    find "$target" -name '*.wasm' > "$listing" || fail "browser bundle guardrails failed: cannot list $target"
  elif [ -f "$target" ]; then
    tar -tzf "$target" > "$listing" || fail "browser bundle guardrails failed: cannot list $target"
  else
    fail "browser bundle guardrails failed: missing artifact $target"
  fi
  while IFS= read -r entry; do
    case "$entry" in *.wasm) wasm+=("$entry") ;; esac
  done < "$listing"
  if [ "${#wasm[@]}" -ne 1 ]; then
    fail "browser bundle guardrails failed: expected exactly one WASM file in $target, found ${#wasm[@]}"
  fi
  if [ -d "$target" ]; then
    artifact="${wasm[0]}"
    artifact_label="$artifact"
  else
    artifact="$work/packed.wasm"
    artifact_label="$target:${wasm[0]}"
    tar -xzOf "$target" "${wasm[0]}" > "$artifact" ||
      fail "browser bundle guardrails failed: cannot extract $artifact_label"
  fi
}

# Checks that the artifact is a WASM module and prints the identity of the bytes being scanned.
identify_artifact() {
  local digest bytes
  if [ ! -f "$artifact" ]; then
    fail "browser bundle guardrails failed: missing artifact $artifact_label"
  fi
  if [ "$(head -c 8 "$artifact" | od -An -tx1 | tr -d '[:space:]')" != "0061736d01000000" ]; then
    fail "browser bundle guardrails failed: $artifact_label is not a version 1 WebAssembly module"
  fi
  digest="$(shasum -a 256 < "$artifact")"
  bytes="$(wc -c < "$artifact" | tr -d '[:space:]')"
  echo "browser bundle guardrails: $artifact_label bytes=$bytes sha256=${digest%% *}"
}

default_package=browser-engine-worker
shipped=()
if [ "${1:-}" = "--shipped" ]; then
  shift
  if [ "$#" -eq 0 ]; then
    fail "usage: verify_browser_dependency_guardrails.sh --shipped <static-dir | package.tgz>..."
  fi
  shipped=("$@")
  default_package=axon-web-wasm
  # The graph below is resolved with default features, so the shipping build must use them too.
  shipping_build='"build:wasm": "cargo build -p axon-web-wasm --target wasm32-unknown-unknown --release --locked && wasm-bindgen '
  if ! grep -Fq -- "$shipping_build" apps/axon-web/package.json; then
    fail "browser dependency guardrails failed: build:wasm no longer matches the dependency graph this check resolves"
  fi
elif [ "$#" -gt 1 ]; then
  fail "usage: verify_browser_dependency_guardrails.sh [artifact.wasm]"
fi
dependency_package="${AXON_BROWSER_DEPENDENCY_PACKAGE:-$default_package}"

if [ -n "${AXON_BROWSER_WORKER_TREE_FILE:-}" ]; then
  cp "$AXON_BROWSER_WORKER_TREE_FILE" "$tree_file"
else
  cargo tree -p "$dependency_package" --target wasm32-unknown-unknown --locked --prefix none > "$tree_file"
fi
if ! grep -q "^$dependency_package v" "$tree_file"; then
  fail "browser dependency guardrails failed: dependency graph does not contain $dependency_package"
fi

denied_crates='aws-config|aws-credential-types|aws-sdk-[[:alnum:]_-]*|aws-smithy-[[:alnum:]_-]*|azure_core|azure_identity|azure_storage|gcp_auth|google-cloud-[[:alnum:]_-]*|jsonwebtoken|opendal|yup-oauth2'
reject_matches "browser dependency guardrails failed: denylisted dependency detected" \
  -anE "^($denied_crates)([[:space:]]|\$)" "$tree_file"
echo "browser dependency guardrails: $dependency_package graph has $(awk 'NF { print $1, $2 }' "$tree_file" | sort -u | wc -l | tr -d '[:space:]') packages, none denied"

browser_package_denylist='(@aws-sdk/|aws-sdk|google-auth-library|@google-cloud/storage|azure-identity|@azure/storage-blob|opendal)'
browser_package_files="${AXON_BROWSER_PACKAGE_FILES:-apps/axon-web/package.json apps/axon-web/package-lock.json}"
# shellcheck disable=SC2086 # a space-separated list of paths
reject_matches "browser dependency guardrails failed: denylisted browser package detected" \
  -anE "$browser_package_denylist" $browser_package_files

if [ "${#shipped[@]}" -eq 0 ]; then
  artifact="${1:-target/wasm32-unknown-unknown/release/browser_engine_worker.wasm}"
  artifact_label="$artifact"
  identify_artifact
else
  for target in "${shipped[@]}"; do
    find_packaged_wasm "$target"
    identify_artifact
    if [ ! -f "$work/shipped.wasm" ]; then
      cp "$artifact" "$work/shipped.wasm"
    elif ! cmp "$artifact" "$work/shipped.wasm" >&2; then
      fail "browser bundle guardrails failed: $artifact_label differs from the WASM in ${shipped[0]}"
    fi
  done
  artifact="$work/shipped.wasm"
  echo "browser bundle guardrails: ${#shipped[@]} shipped target(s) hold identical WASM bytes"
fi

# Rust panic locations and module paths name the crate that was compiled in:
# `/opendal-0.50.0/src/lib.rs`, `/checkouts/opendal-<16 hex digits>/`, `opendal::`.
reject_matches "browser bundle guardrails failed: denylisted crate detected in artifact" \
  -aboE "/($denied_crates)-([0-9]+\\.|[0-9a-f]{16}/)|(^|[^A-Za-z0-9_])(${denied_crates//-/_})::" "$artifact"

secret_markers='GOOGLE_APPLICATION_CREDENTIALS|AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|AZURE_STORAGE_KEY|AZURE_CLIENT_SECRET|client_secret|refresh_token|service_account|private_key|client_email'
reject_matches "browser bundle guardrails failed: secret-like marker detected in artifact" \
  -aboE "$secret_markers" "$artifact"

echo "browser dependency and bundle guardrails passed"
