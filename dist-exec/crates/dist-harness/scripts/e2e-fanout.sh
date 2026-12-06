#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
worker="$PWD/crates/scan-leaf-worker"
for tool in worker-build wasm-bindgen python3 curl; do
    command -v "$tool" >/dev/null || { echo "error: $tool must be on PATH (see scan-leaf-worker/README.md)" >&2; exit 1; }
done
wrangler="$worker/node_modules/.bin/wrangler"
[[ -x "$wrangler" ]] || { echo "error: run npm ci in crates/scan-leaf-worker first" >&2; exit 1; }
if command -v cargo-shared >/dev/null; then cargo_cmd=(cargo shared); else cargo_cmd=(cargo); fi
export CARGO_TARGET_DIR
CARGO_TARGET_DIR=$("${cargo_cmd[@]}" metadata --format-version 1 --no-deps --locked | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
export WRANGLER_SEND_METRICS=false
export LEAF_SHARED_SECRET=smoke-secret
tmp=$(mktemp -d "${TMPDIR:-/tmp}/axon-e2e-fanout.XXXXXX")
pids=()
cleanup() {
    for pid in ${pids[@]+"${pids[@]}"}; do kill "$pid" 2>/dev/null || true; done
    for pid in ${pids[@]+"${pids[@]}"}; do wait "$pid" 2>/dev/null || true; done
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${cargo_cmd[@]}" build -p axon-dist-harness --example e2e_fanout --locked
"${cargo_cmd[@]}" build -p axon-native-executor --locked
example="$CARGO_TARGET_DIR/debug/examples/e2e_fanout"
"$example" generate "$tmp/store"
for file in "$tmp/store/qualify"/*.parquet "$tmp/store/qualify"/*.bin; do
    (cd "$tmp" && "$wrangler" r2 object put "tables/qualify/$(basename "$file")" --file "$file" --local --persist-to "$tmp/state" >/dev/null)
done
cp -R "$tmp/state" "$tmp/state-0"
cp -R "$tmp/state" "$tmp/state-1"
(cd "$worker" && worker-build --profile release-worker --no-opt -- --locked)
ports=($(python3 -c 'import socket; ss=[socket.socket() for _ in range(5)]; [s.bind(("127.0.0.1",0)) for s in ss]; print(*(s.getsockname()[1] for s in ss))'))
for i in 0 1; do
    cat >"$tmp/wrangler-$i.toml" <<CONFIG
name = "axon-e2e-leaf-$i"
main = "$worker/build/index.js"
compatibility_date = "2026-11-01"
[vars]
TABLE_URI_PREFIX = "s3://tables/qualify/"
[[r2_buckets]]
binding = "TABLES"
bucket_name = "tables"
CONFIG
    (cd "$tmp" && exec "$wrangler" dev --config "$tmp/wrangler-$i.toml" --local --ip 127.0.0.1 --port "${ports[$i]}" --inspector-port "${ports[$((i+3))]}" --persist-to "$tmp/state-$i" --var "LEAF_SHARED_SECRET:$LEAF_SHARED_SECRET") >"$tmp/worker-$i.log" 2>&1 &
    pids+=("$!")
done
TABLE_URI_PREFIX=s3://tables/qualify/ ENABLE_TEST_LOCAL_STORE=1 LOCAL_STORE_ROOT="$tmp/store" MAX_CONCURRENT_SCANS=2 LISTEN_ADDR="127.0.0.1:${ports[2]}" "$CARGO_TARGET_DIR/debug/axon-native-executor" >"$tmp/native.log" 2>&1 &
pids+=("$!")
for i in 0 1 2; do
    for _ in {1..120}; do
        if curl -fsS --max-time 2 "http://127.0.0.1:${ports[$i]}/healthz" >/dev/null 2>&1; then break; fi
        if ! kill -0 "${pids[$i]}" 2>/dev/null; then cat "$tmp"/*.log >&2; exit 1; fi
        sleep 1
    done
    curl -fsS --max-time 2 "http://127.0.0.1:${ports[$i]}/healthz" >/dev/null || { cat "$tmp"/*.log >&2; exit 1; }
done
"$example" run "$tmp/store" "http://127.0.0.1:${ports[0]}" "http://127.0.0.1:${ports[1]}" "http://127.0.0.1:${ports[2]}" || { cat "$tmp"/*.log >&2; exit 1; }
