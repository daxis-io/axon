#!/usr/bin/env bash
# Downloads one exact browser-qualification-wasm artifact and checks its digest. There is no default and
# no fallback to another build, because a replay is only worth something on the WASM it names.
# Usage: fetch-wasm.sh <artifact-url> <wasm-sha256> <new-directory>
set -euo pipefail

fail() {
  echo "::error title=WASM artifact not usable::$1"
  exit 1
}

[[ $# == 3 ]] || fail "usage: fetch-wasm.sh <artifact-url> <wasm-sha256> <new-directory>"
url=$1 digest=$2 directory=$3
[[ $url =~ ^https://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/actions/runs/([0-9]+)/artifacts/([0-9]+)$ ]] ||
  fail "Expected https://github.com/OWNER/REPO/actions/runs/RUN/artifacts/ARTIFACT."
repo=${BASH_REMATCH[1]} run=${BASH_REMATCH[2]} artifact=${BASH_REMATCH[3]}
[[ $repo == "${GITHUB_REPOSITORY:-daxis-io/axon}" ]] || fail "The artifact belongs to another repository."
[[ $digest =~ ^[0-9a-f]{64}$ ]] || fail "Expected the SHA-256 of axon_web_wasm_bg.wasm, in lowercase hex."
[[ ! -e $directory ]] || fail "The target directory already exists."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
if ! gh api "repos/$repo/actions/artifacts/$artifact" \
  --jq '[.name, .workflow_run.id, .expired, .expires_at] | @tsv' >"$work/artifact" 2>"$work/error"; then
  grep -q 'HTTP 404' "$work/error" &&
    fail "Artifact $artifact does not exist. It was deleted, or it expired and was removed."
  fail "Could not look up artifact $artifact: $(tail -n 1 "$work/error")"
fi
IFS=$'\t' read -r name actual_run expired expires_at <"$work/artifact"
[[ $actual_run == "$run" ]] || fail "Artifact $artifact belongs to run $actual_run, not run $run."
[[ $name == browser-qualification-wasm ]] || fail "Artifact $artifact is $name, not browser-qualification-wasm."
[[ $expired == false ]] || fail "Artifact $artifact expired at $expires_at. Choose a retained build and its digest."

gh api "repos/$repo/actions/artifacts/$artifact/zip" >"$work/wasm.zip" ||
  fail "Could not download artifact $artifact."
unzip -q "$work/wasm.zip" -d "$work/wasm"
actual=$(openssl dgst -sha256 -r "$work/wasm/axon_web_wasm_bg.wasm" | cut -d' ' -f1)
[[ $actual == "$digest" ]] || fail "The WASM in artifact $artifact is $actual, not $digest."
mkdir -p "$(dirname "$directory")"
mv "$work/wasm" "$directory"
echo "WASM $digest from run $run, artifact $artifact (expires $expires_at)"
