#!/usr/bin/env bash
# Local HTTP fan-out end to end: two leaf Workers (wrangler dev --local, Miniflare) and one native
# executor, no Cloudflare account and no deployment.
#
# Workloads 1–3 compare HTTP results with the in-process executor. Workload 4 exports Parquet
# parts from both Workers AND the native executor into ONE shared output bucket and reads every
# manifest part back against Delta Kernel + DataFusion. Sharing works like this: one wrangler
# session runs a test-only router (scripts/e2e-router.js, primary) and both leaf Workers
# (`leaf-0`, `leaf-1`: the same wasm build, separate isolates), all binding the same local
# buckets `tables` and `exports`; the Workers write through their R2 binding. `exports` has
# experimental local S3 credentials, so Miniflare also serves it at
# http://127.0.0.1:<port>/cdn-cgi/local/r2/s3, where the native executor (object_store S3) and the
# harness's coordinator reach the same objects. The coordinator probes that endpoint's
# conditional writes before relying on them.
#
# Workload 3R runs a high-cardinality aggregate through remote reducers, and workload 3J a
# distributed inner hash join (both inputs hash-exchanged as Arrow IPC parts by both Workers and
# the native executor, one DataFusion hash join per partition on the native executor), both
# through the same shared bucket, each printing `oracle=identical` and per-stage lines.
# Workload 3B is a broadcast join the planner chooses (the dimension exchanged once by both
# Workers and the native executor, one fused probe scan + join per fact task on the native
# executor) and 3S a skewed hash join whose hot partition is split into probe sub-tasks.
# Workloads 6S (ORDER BY: forced spill, multi-pass merge), 6K (top-k) and 6W (ROW_NUMBER) run
# their exchanges on both Workers and the native executor and every sort, merge and window on
# the native executor (spilling under SCRATCH_DIR, which must be empty afterwards).
# Workloads FD-* go through the coordinator front door (crates/front-door): the front door
# Worker (one Execution Durable Object per execution) in the same session, the coordinator
# process (`axon-front-door serve`) behind its CoordinatorContainer stub, leaf tasks to the
# Workers and native tasks through the Worker's `/native` route (NativeExecutor stub) to the
# native executor; each answer is only the manifest reference, read back and compared with
# DataFusion by `axon-dist-bench` (`oracle=identical`).
set -euo pipefail
cd "$(dirname "$0")/../../.."
worker="$PWD/crates/scan-leaf-worker"
scripts="$PWD/crates/dist-harness/scripts"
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
export COORDINATOR_SECRET="coordinator-$$-$RANDOM-$RANDOM"
# Test-only credentials of Miniflare's local S3 endpoint (loopback only, per run).
export E2E_S3_ACCESS_KEY_ID="e2e-$$-$RANDOM" E2E_S3_SECRET_ACCESS_KEY="e2e-secret-$$-$RANDOM-$RANDOM"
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
"${cargo_cmd[@]}" build -p axon-front-door -p axon-dist-bench --locked
example="$CARGO_TARGET_DIR/debug/examples/e2e_fanout"
"$example" generate "$tmp/store"
for file in "$tmp/store/qualify"/*.parquet "$tmp/store/qualify"/*.bin "$tmp/store/export-mem"/*.parquet \
    "$tmp/store/broadcast-dim"/*.parquet "$tmp/store/skew-fact"/*.parquet; do
    (cd "$tmp" && "$wrangler" r2 object put "tables/${file#"$tmp/store/"}" --file "$file" --local --persist-to "$tmp/state" >/dev/null)
done
# The front door workloads' tables: datagen `fact` (Zipf key, DVs) and the 256-row `dim`.
# The benchmark's fixture verifier expects both tables at the root of the fixture bucket.
"$CARGO_TARGET_DIR/debug/axon-dist-bench" fixtures --dir "$tmp/store" --rows 20000 --files 2 >/dev/null
fd_dataset="$tmp/store/bench-dataset.json"
fd_sha=$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$fd_dataset")
(cd "$tmp/store" && find fact dim -type f ! -name datagen-manifest.json) >"$tmp/fd-objects.txt"
while IFS= read -r key; do
    (cd "$tmp" && "$wrangler" r2 object put "tables/$key" --file "$tmp/store/$key" --local --persist-to "$tmp/state" >/dev/null)
done <"$tmp/fd-objects.txt"
(cd "$worker" && worker-build --profile release-worker --no-opt -- --locked --features local-stop)
ports=($(python3 -c 'import socket; ss=[socket.socket() for _ in range(4)]; [s.bind(("127.0.0.1",0)) for s in ss]; print(*(s.getsockname()[1] for s in ss))'))
cat >"$tmp/router.toml" <<CONFIG
name = "axon-e2e-router"
main = "$scripts/e2e-router.js"
compatibility_date = "2026-11-01"
[[services]]
binding = "LEAF_0"
service = "axon-e2e-leaf-0"
[[services]]
binding = "LEAF_1"
service = "axon-e2e-leaf-1"
[[services]]
binding = "FRONT_DOOR"
service = "axon-e2e-front-door"
CONFIG
cat >"$tmp/front-door.toml" <<CONFIG
name = "axon-e2e-front-door"
main = "$PWD/crates/front-door/worker/src/local.js"
compatibility_date = "2026-11-01"
[vars]
COORDINATOR_SECRET = "$COORDINATOR_SECRET"
LEAF_SHARED_SECRET = "$LEAF_SHARED_SECRET"
OUTPUT_URI_PREFIX = "s3://exports/e2e/"
LOCAL_CONTAINER_STUBS = "1"
COORDINATOR_URL = "http://127.0.0.1:${ports[3]}"
NATIVE_EXECUTOR_URL = "http://127.0.0.1:${ports[2]}"
NATIVE_INSTANCES = "1"
[[r2_buckets]]
binding = "CONTROL"
bucket_name = "exports"
[[durable_objects.bindings]]
name = "EXECUTION"
class_name = "Execution"
[[durable_objects.bindings]]
name = "COORDINATOR"
class_name = "CoordinatorContainer"
[[durable_objects.bindings]]
name = "NATIVE_EXECUTOR"
class_name = "NativeExecutor"
[[migrations]]
tag = "v1"
new_sqlite_classes = ["Execution", "CoordinatorContainer", "NativeExecutor"]
CONFIG
for i in 0 1; do
    cat >"$tmp/leaf-$i.toml" <<CONFIG
name = "axon-e2e-leaf-$i"
main = "$worker/build/index.js"
compatibility_date = "2026-11-01"
[vars]
TABLE_URI_PREFIX = "s3://tables/"
OUTPUT_URI_PREFIX = "s3://exports/e2e/"
LEAF_SHARED_SECRET = "$LEAF_SHARED_SECRET"
[[r2_buckets]]
binding = "TABLES"
bucket_name = "tables"
[[r2_buckets]]
binding = "OUTPUT"
bucket_name = "exports"
local_dev = { experimental_s3_credentials = { accessKeyId = "$E2E_S3_ACCESS_KEY_ID", secretAccessKey = "$E2E_S3_SECRET_ACCESS_KEY" } }
CONFIG
done
(cd "$tmp" && exec "$wrangler" dev --config "$tmp/router.toml" --config "$tmp/leaf-0.toml" --config "$tmp/leaf-1.toml" --config "$tmp/front-door.toml" --local --ip 127.0.0.1 --port "${ports[0]}" --inspector-port "${ports[1]}" --persist-to "$tmp/state") >"$tmp/wrangler.log" 2>&1 &
pids+=("$!")
base="http://127.0.0.1:${ports[0]}"
TABLE_URI_PREFIX=s3://tables/ ALLOW_ROOT_PREFIX=1 ENABLE_TEST_LOCAL_STORE=1 LOCAL_STORE_ROOT="$tmp/store" \
    OUTPUT_URI_PREFIX=s3://exports/e2e/ OUTPUT_AWS_ENDPOINT="$base/cdn-cgi/local/r2/s3" OUTPUT_AWS_REGION=auto \
    OUTPUT_AWS_ACCESS_KEY_ID="$E2E_S3_ACCESS_KEY_ID" OUTPUT_AWS_SECRET_ACCESS_KEY="$E2E_S3_SECRET_ACCESS_KEY" OUTPUT_AWS_ALLOW_HTTP=true \
    MAX_CONCURRENT_SCANS=2 SCRATCH_DIR="$tmp/scratch" LISTEN_ADDR="127.0.0.1:${ports[2]}" "$CARGO_TARGET_DIR/debug/axon-native-executor" >"$tmp/native.log" 2>&1 &
pids+=("$!")
fd_catalog="fact=s3://tables/fact/,dim=s3://tables/dim/"
TABLES="$fd_catalog" ENABLE_TEST_LOCAL_STORE=1 TABLE_LOCAL_STORE_ROOT="$tmp/store" \
    OUTPUT_URI_PREFIX=s3://exports/e2e/ OUTPUT_AWS_ENDPOINT="$base/cdn-cgi/local/r2/s3" OUTPUT_AWS_REGION=auto \
    OUTPUT_AWS_ACCESS_KEY_ID="$E2E_S3_ACCESS_KEY_ID" OUTPUT_AWS_SECRET_ACCESS_KEY="$E2E_S3_SECRET_ACCESS_KEY" OUTPUT_AWS_ALLOW_HTTP=true \
    LEAF_ENDPOINTS="$base/leaf-0,$base/leaf-1" NATIVE_ENDPOINTS="$base/front-door/native" \
    PRICING_CONFIG="$PWD/crates/front-door/config/pricing.json" SPEND_GUARD_CONFIG="$PWD/crates/front-door/config/spend-guard.local.json" \
    LISTEN_ADDR="127.0.0.1:${ports[3]}" "$CARGO_TARGET_DIR/debug/axon-front-door" serve >"$tmp/coordinator.log" 2>&1 &
pids+=("$!")
for url in "$base/leaf-0/healthz" "$base/leaf-1/healthz" "http://127.0.0.1:${ports[2]}/healthz" "$base/front-door/healthz" "http://127.0.0.1:${ports[3]}/healthz"; do
    for _ in {1..120}; do
        if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then break; fi
        for pid in "${pids[@]}"; do kill -0 "$pid" 2>/dev/null || { cat "$tmp"/*.log >&2; exit 1; }; done
        sleep 1
    done
    curl -fsS --max-time 2 "$url" >/dev/null || { cat "$tmp"/*.log >&2; exit 1; }
done
echo "wrangler $("$wrangler" --version 2>/dev/null | tail -1) (local mode only): router + leaf-0 + leaf-1 in one session; shared output via $base/cdn-cgi/local/r2/s3"
E2E_SCRATCH_DIR="$tmp/scratch" "$example" run "$tmp/store" "$base/leaf-0" "$base/leaf-1" "http://127.0.0.1:${ports[2]}" "$base/cdn-cgi/local/r2/s3" || { cat "$tmp"/*.log >&2; exit 1; }
# Workloads FD-*: through the front door (every hop authenticated; a wrong coordinator secret is
# refused at the Worker).
status=$(curl -s -o /dev/null -w '%{http_code}' -H 'x-axon-coordinator-secret: wrong' -d '{}' "$base/front-door/v1/queries")
[[ $status == 401 ]] || { echo "error: the front door answered $status to a wrong secret" >&2; exit 1; }
BENCH_OUTPUT_ACCESS_KEY_ID="$E2E_S3_ACCESS_KEY_ID" BENCH_OUTPUT_SECRET_ACCESS_KEY="$E2E_S3_SECRET_ACCESS_KEY" \
    "$CARGO_TARGET_DIR/debug/axon-dist-bench" run --target local --front-door "$base/front-door" \
    --metrics "front-door=front-door=$base/front-door" --metrics "leaf-0=worker=$base/leaf-0" \
    --metrics "leaf-1=worker=$base/leaf-1" --metrics "native=native=http://127.0.0.1:${ports[2]}" \
    --catalog "$fd_catalog" --tables-dir "$tmp/store" --dataset "$fd_dataset" --fixture-sha256 "$fd_sha" \
    --output-root s3://exports/e2e/ --output-s3-endpoint "$base/cdn-cgi/local/r2/s3" \
    --workloads W1,B,K --reps 1 --concurrency 1 --pricing "$PWD/crates/front-door/config/pricing.json" \
    --label "e2e FD" --json "$tmp/fd-scorecard.json" --markdown "$tmp/fd-scorecard.md" \
    | sed 's/^bench workload=/workload=FD-/' || { cat "$tmp"/*.log >&2; exit 1; }
