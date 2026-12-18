#!/usr/bin/env bash
# Build the private COUNT receiver image for linux/amd64 and smoke-test it WITHOUT publishing:
# no login, no push, no registry contact beyond pulling the pinned base images. Run from anywhere:
#   crates/orders-revenue/scripts/image-gate.sh [--engine docker] [--commit <sha of checkout HEAD>] [--receipt FILE]
# The smoke test runs the real binary with no network, no staging data and no provider access, so
# it proves the platform, the executable and the fail-closed startup refusals only; it does not
# start a receiver or serve a COUNT.
set -euo pipefail
engine=docker commit='' receipt=''
while [[ $# -gt 0 ]]; do
  case "$1" in
    --engine) engine=${2:?}; shift 2 ;;
    --commit) commit=${2:?}; shift 2 ;;
    --receipt) receipt=${2:?}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
command -v "$engine" >/dev/null || { echo "refusing: container engine '$engine' not found" >&2; exit 3; }
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
[[ -n "$commit" ]] || commit=$(git -C "$root" rev-parse HEAD)
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || { echo "refusing: --commit must be a 40-hex sha" >&2; exit 2; }
# The label must name the tree that is built: the checkout HEAD must be exactly --commit (in
# Actions, check out the pull request head, not the merge commit) with no tracked changes. The
# build context itself is a `git archive` of that commit (below), so this script is the only
# supported way to build a source-labelled image; a manual docker build with a SOURCE_COMMIT
# argument does not verify the source and its label proves nothing.
head=$(git -C "$root" rev-parse HEAD) || { echo "refusing: not a git checkout" >&2; exit 2; }
[[ "$head" == "$commit" ]] || { echo "refusing: checkout HEAD $head != --commit $commit" >&2; exit 2; }
git -C "$root" diff --quiet HEAD -- || { echo "refusing: tracked changes in the checkout" >&2; exit 2; }
tag="axon-count-receiver:gate-${commit:0:12}"
fail() { echo "FAIL: $*" >&2; exit 1; }

# Build from the committed tree only: materialize dist-exec at --commit with `git archive` into a
# private temp context, so untracked or ignored files (e.g. a stray .cargo/config.toml or
# target/) can never reach the build under the revision label. Only this temp dir is removed.
ctx=$(mktemp -d "${TMPDIR:-/tmp}/count-receiver-ctx.XXXXXX")
trap 'rm -rf "$ctx"' EXIT
# Run inside dist-exec, `git archive` is limited to that subtree, with paths relative to it.
git -C "$root" archive --format=tar "$commit" | tar -x -C "$ctx"
[[ -f "$ctx/crates/orders-revenue/Dockerfile" && -f "$ctx/crates/orders-revenue/Dockerfile.dockerignore" ]] \
  || fail "the commit lacks the receiver Dockerfile or its ignore file"

"$engine" buildx build --platform linux/amd64 --provenance=false --sbom=false \
  --build-arg "SOURCE_COMMIT=$commit" -f "$ctx/crates/orders-revenue/Dockerfile" --load -t "$tag" "$ctx"

inspect() { "$engine" image inspect --format "$1" "$tag"; }
platform=$(inspect '{{.Os}}/{{.Architecture}}')
[[ "$platform" == linux/amd64 ]] || fail "platform is $platform, expected linux/amd64"
revision=$(inspect '{{index .Config.Labels "org.opencontainers.image.revision"}}')
[[ "$revision" == "$commit" ]] || fail "revision label $revision != $commit"
user=$(inspect '{{.Config.User}}')
[[ "$user" == receiver ]] || fail "image user is '$user', expected receiver"
entry=$(inspect '{{json .Config.Entrypoint}}{{json .Config.Cmd}}{{json .Config.ExposedPorts}}')
[[ "$entry" == '["axon-orders-revenue","--authorized-handoff"]nullnull' ]] || fail "unexpected entrypoint/cmd/ports: $entry"
env_dump=$(inspect '{{json .Config.Env}}')
if grep -Eiq 'SECRET|TOKEN|PASSWORD|AWS_|PROXY' <<<"$env_dump"; then fail "image env carries a secret or proxy: $env_dump"; fi

run() { "$engine" run --rm --platform linux/amd64 --network none --read-only "$@"; }
# Executable: an ELF binary present as the non-root user, with the source pin recorded.
run --entrypoint sh "$tag" -c '
  set -e
  [ "$(id -u)" = 10003 ]
  [ -x /usr/local/bin/axon-orders-revenue ]
  [ "$(head -c 4 /usr/local/bin/axon-orders-revenue | od -An -tx1 | tr -d " \n")" = 7f454c46 ]
  grep -q "\"source_commit\":\"$1\"" /etc/axon/count-receiver-build.json' sh "$commit" \
  || fail "executable/user/provenance check"

# Fail closed: each must exit non-zero and say why. stdin is closed so nothing waits.
refuse() { # name expected-text command...
  local name=$1 want=$2; shift 2
  local out code=0
  out=$("$@" 2>&1 </dev/null) || code=$?
  [[ $code -ne 0 ]] || fail "$name: exited 0 (expected a refusal): $out"
  grep -Fq -- "$want" <<<"$out" || fail "$name: missing '$want' in: $out"
  echo "ok: $name -> exit $code"
}
zero=$(printf '0%.0s' {1..64})
refuse "missing staging profile" "No such file" run "$tag" /staging/profile.json "$zero"
refuse "proxy variable set" "direct loopback transport" run -e HTTPS_PROXY=http://127.0.0.1:1 "$tag" /staging/profile.json "$zero"
# Two arguments is not handoff mode: the receiver reads stdin (closed) and reports its own parse error.
refuse "wrong arity" "EOF while parsing" run "$tag" /staging/profile.json

if [[ -n "$receipt" ]]; then
  printf '{"image":"%s","commit":"%s","platform":"%s","image_id":"%s","published":false}\n' \
    "$tag" "$commit" "$platform" "$(inspect '{{.Id}}')" > "$receipt"
fi
echo "image gate passed: $tag $platform (not published)"
