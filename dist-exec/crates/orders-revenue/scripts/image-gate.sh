#!/usr/bin/env bash
# Build the private COUNT receiver image for linux/amd64 and smoke-test it WITHOUT publishing:
# no login, no push, no registry contact beyond pulling the pinned base images. Run from anywhere:
#   crates/orders-revenue/scripts/image-gate.sh [--engine docker] [--commit <sha of checkout HEAD>] [--receipt FILE] [--min-free-gib N]
# The smoke test runs the real binary with no network, no staging data and no provider access, so
# it proves the platform, the executable and the fail-closed startup refusals only; it does not
# start a receiver or serve a COUNT.
set -euo pipefail
engine=docker commit='' receipt='' min_free_gib=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --engine) engine=${2:?}; shift 2 ;;
    --commit) commit=${2:?}; shift 2 ;;
    --receipt) receipt=${2:?}; shift 2 ;;
    --min-free-gib) min_free_gib=${2:?}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
command -v "$engine" >/dev/null || { echo "refusing: container engine '$engine' not found" >&2; exit 3; }
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
[[ -n "$commit" ]] || commit=$(git -C "$root" --no-replace-objects rev-parse HEAD)
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || { echo "refusing: --commit must be a 40-hex sha" >&2; exit 2; }
# The label must name the tree that is built: the checkout HEAD must be exactly --commit (in
# Actions, check out the pull request head, not the merge commit) with no tracked changes. The
# build context itself is a `git archive` of that commit (below), so this script is the only
# supported way to build a source-labelled image; a manual docker build with a SOURCE_COMMIT
# argument does not verify the source and its label proves nothing.
head=$(git -C "$root" --no-replace-objects rev-parse HEAD) || { echo "refusing: not a git checkout" >&2; exit 2; }
[[ "$head" == "$commit" ]] || { echo "refusing: checkout HEAD $head != --commit $commit" >&2; exit 2; }
git -C "$root" --no-replace-objects diff --quiet HEAD -- || { echo "refusing: tracked changes in the checkout" >&2; exit 2; }
tag="axon-count-receiver:gate-${commit:0:12}"
fail() { echo "FAIL: $*" >&2; exit 1; }

# Build from the committed tree only: export dist-exec at --commit into a private temp context, so
# untracked or ignored files (e.g. a stray .cargo/config.toml or target/) never reach the build
# under the revision label. The export runs in a freshly initialised bare repository (no
# template, hooks, config, refs or info/attributes) that only borrows this repository's object
# store through `objects/info/alternates`, with replace objects, system/user config and every
# GIT_* variable off, including the system-wide gitattributes file (PATH is kept). So neither local info/attributes, replace refs, a worktree
# .gitattributes nor user config can change the exported bytes: they come from the commit's own
# tree and its committed attributes. No repository data is copied; the temp dirs are removed.
prefix=$(git -C "$root" --no-replace-objects rev-parse --show-prefix)
objects=$(git -C "$root" --no-replace-objects rev-parse --path-format=absolute --git-path objects)
work=$(mktemp -d "${TMPDIR:-/tmp}/count-receiver-ctx.XXXXXX")
trap 'rm -rf "$work"' EXIT
ctx="$work/context"
mkdir "$ctx"
isolated() {
  env -i PATH="$PATH" GIT_CONFIG_NOSYSTEM=1 GIT_ATTR_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_NO_REPLACE_OBJECTS=1 \
    GIT_DIR="$work/git" git "$@"
}
env -i PATH="$PATH" GIT_CONFIG_NOSYSTEM=1 GIT_ATTR_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git init -q --bare --template= "$work/git"
mkdir -p "$work/git/objects/info"
printf '%s\n' "$objects" > "$work/git/objects/info/alternates"
tree=$(isolated rev-parse --verify "$commit^{tree}") || fail "commit $commit is not in this repository"
isolated archive --format=tar "$commit${prefix:+:${prefix%/}}" | tar -x -C "$ctx"
[[ -f "$ctx/crates/orders-revenue/Dockerfile" && -f "$ctx/crates/orders-revenue/Dockerfile.dockerignore" ]] \
  || fail "the commit lacks the receiver Dockerfile or its ignore file"

# Re-check free disk right before the build (earlier steps, e.g. cargo tests, may have used some).
if [[ "$min_free_gib" -gt 0 ]]; then
  free_kb=$(df -Pk "$work" | awk 'NR==2 {print $4}')
  [[ "$free_kb" -ge $((min_free_gib * 1048576)) ]] \
    || { echo "refusing: only $((free_kb / 1048576)) GiB free, need $min_free_gib" >&2; exit 4; }
fi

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

# Opt-in supervisor and helpers: installed beside the receiver from the same build. The default
# entrypoint above is unchanged; these run only when a caller selects them with --entrypoint. The
# checks prove the ELF binaries, the owned private control directory and each binary's own
# refusal, all under --network none. No socket, profile or bearer is supplied, so nothing starts.
run --entrypoint sh "$tag" -c '
  set -e
  for b in axon-count-loopback axon-count-receiver-supervisor axon-count-receiver-exec; do
    [ -x "/usr/local/bin/$b" ]
    [ "$(head -c 4 "/usr/local/bin/$b" | od -An -tx1 | tr -d " \n")" = 7f454c46 ]
  done
  [ "$(stat -c "%u %a" /run/axon-count-receiver)" = "10003 700" ]' \
  || fail "supervisor binaries or control directory"
echo "ok: supervisor, forwarder and exec helper are ELF; control directory is 10003 700"
refuse "forwarder without staging enabled" "COUNT staging is disabled" run --entrypoint /usr/local/bin/axon-count-loopback "$tag"
refuse "supervisor without pins" "usage: axon-count-receiver-supervisor" run --entrypoint /usr/local/bin/axon-count-receiver-supervisor "$tag"
refuse "supervisor with a malformed profile pin" "64 lowercase hex" \
  run --entrypoint /usr/local/bin/axon-count-receiver-supervisor "$tag" ABC 1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed 127.0.0.1:9
refuse "supervisor with a non-loopback forwarder" "loopback" \
  run --entrypoint /usr/local/bin/axon-count-receiver-supervisor "$tag" "$zero" 1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed 0.0.0.0:9
refuse "exec helper without a supervisor" "control socket unavailable" run --entrypoint /usr/local/bin/axon-count-receiver-exec "$tag" profile
refuse "exec helper with a malformed readiness bearer" "64-digit lowercase hex" \
  run --entrypoint /usr/local/bin/axon-count-receiver-exec "$tag" readiness
oversized=$(head -c 65537 /dev/zero | run -i --entrypoint /usr/local/bin/axon-count-receiver-exec "$tag" profile 2>&1) && oversized_code=0 || oversized_code=$?
[[ "$oversized_code" -eq 2 ]] && grep -Fq "profile input exceeds 65536 bytes" <<<"$oversized" \
  || fail "oversized profile input was not refused by the helper: $oversized"
echo "ok: oversized profile input (65537 bytes) refused by the helper -> exit $oversized_code"

if [[ -n "$receipt" ]]; then
  printf '{"image":"%s","commit":"%s","tree":"%s","platform":"%s","image_id":"%s","published":false}\n' \
    "$tag" "$commit" "$tree" "$platform" "$(inspect '{{.Id}}')" > "$receipt"
fi
echo "image gate passed: $tag $platform (not published)"
