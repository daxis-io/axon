#!/usr/bin/env bash
# Local R2 conditional-write parity probe.
#
# Starts `wrangler dev --local` (Miniflare's local R2, no Cloudflare account, no deployment)
# with the test-only bridge Worker scripts/r2-probe-worker.js, then runs examples/r2_parity.rs:
# the conditional-write probe for both `onlyIf` spellings, and the object-commit protocol suite
# through an HTTP-backed CommitStore. Hosted R2 parity remains a later gate.
#
# Needs Node and `npm ci` in crates/scan-leaf-worker (for the pinned Wrangler). Run from anywhere.
set -euo pipefail
cd "$(dirname "$0")/../../.."
root=$PWD
wrangler="$root/crates/scan-leaf-worker/node_modules/.bin/wrangler"
[[ -x "$wrangler" ]] || { echo "error: run npm ci in crates/scan-leaf-worker first" >&2; exit 1; }
for tool in python3 curl; do
    command -v "$tool" >/dev/null || { echo "error: $tool must be on PATH" >&2; exit 1; }
done
if command -v cargo-shared >/dev/null; then cargo_cmd=(cargo shared); else cargo_cmd=(cargo); fi
export CARGO_TARGET_DIR
CARGO_TARGET_DIR=$("${cargo_cmd[@]}" metadata --format-version 1 --no-deps --locked | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
export WRANGLER_SEND_METRICS=false
secret="parity-$$-$RANDOM"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/axon-r2-parity.XXXXXX")
pid=
cleanup() {
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${cargo_cmd[@]}" build -p axon-object-commit --example r2_parity --locked
ports=($(python3 -c 'import socket; ss=[socket.socket() for _ in range(2)]; [s.bind(("127.0.0.1",0)) for s in ss]; print(*(s.getsockname()[1] for s in ss))'))
cat >"$tmp/wrangler.toml" <<CONFIG
name = "axon-r2-parity-probe"
main = "$root/crates/object-commit/scripts/r2-probe-worker.js"
compatibility_date = "2026-11-01"
[[r2_buckets]]
binding = "BUCKET"
bucket_name = "exchange"
CONFIG
echo "wrangler $("$wrangler" --version 2>/dev/null | tail -1) (local mode only)"
(cd "$tmp" && exec "$wrangler" dev --config "$tmp/wrangler.toml" --local --ip 127.0.0.1 --port "${ports[0]}" --inspector-port "${ports[1]}" --persist-to "$tmp/state" --var "PROBE_SECRET:$secret") >"$tmp/wrangler.log" 2>&1 &
pid=$!
url="http://127.0.0.1:${ports[0]}"
for _ in {1..120}; do
    if curl -fsS --max-time 2 "$url/healthz" >/dev/null 2>&1; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$tmp/wrangler.log" >&2; exit 1; fi
    sleep 1
done
curl -fsS --max-time 2 "$url/healthz" >/dev/null || { cat "$tmp/wrangler.log" >&2; exit 1; }
status=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$url/put-if-absent?key=x")
[[ $status == 401 ]] || { echo "error: the bridge accepted a request without its secret" >&2; exit 1; }
# Strict: fails if any onlyIf spelling lacks full support or any scenario is skipped. Extra
# arguments (--allow-skips) pass through.
"$CARGO_TARGET_DIR/debug/examples/r2_parity" "$url" "$secret" "$@"
