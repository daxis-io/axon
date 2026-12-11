#!/usr/bin/env bash
# The LOCAL / DRY-RUN qualification: the production topology on loopback, a scorecard through
# it, and a STOP rehearsal. No Cloudflare account, no deployment, no container runtime:
#
#   wrangler dev --local (one session, Miniflare): test router + scan Workers leaf-0, leaf-1 +
#     the front door Worker (Execution DO per execution, CoordinatorContainer and
#     NativeExecutor classes stubbed to loopback HTTP targets), and the hosted phase's three
#     buckets as local R2: axon-dist-bench-fixtures (tables), axon-dist-bench-exchange (exchange
#     and results) and axon-dist-bench-control (execution/stage/seal/fence records and STOP);
#     Miniflare's S3 endpoint serves exchange and control to the processes below
#   axon-native-executor (the Containers image's binary, as a process; SCRATCH_DIR dedicated)
#   axon-front-door serve (the CoordinatorContainer image's binary, as a process)
#
# Usage: crates/dist-bench/scripts/bench-local.sh   (from dist-exec/ or anywhere)
# Settings (environment):
#   BENCH_WORK_DIR   parent directory: this run creates its OWN new subdirectory in it
#                    (fixtures, local R2 state, logs; only that subdirectory is deleted by the
#                    teardown, nothing that was in BENCH_WORK_DIR before)
#   BENCH_ROWS / BENCH_FILES   fact rows and files (default 750000 / 24)
#   BENCH_REPS / BENCH_CONCURRENCY / BENCH_WORKLOADS   matrix (default 3 / 1,8 / all)
#   BENCH_MATCH_NATIVE=1   also run and compare the full native SQL matrix on the same fixtures
#   BENCH_DEADLINE_MS    query deadline shared by the two routes (default 600000)
#   BENCH_PROFILE    cargo profile of the binaries (default release)
#   BENCH_OUT        where the scorecard JSON and markdown go (default <run directory>-out, a
#                    sibling of the run directory; never inside it)
#   BENCH_KEEP=1     leave the stack running (teardown-local.sh stops it later)
set -euo pipefail
cd "$(dirname "$0")/../../.."
root=$PWD
worker="$root/crates/scan-leaf-worker"
door="$root/crates/front-door"
router="$root/crates/dist-harness/scripts/e2e-router.js"
for tool in worker-build wasm-bindgen python3 curl lsof; do
    command -v "$tool" >/dev/null || { echo "error: $tool must be on PATH" >&2; exit 1; }
done
wrangler="$worker/node_modules/.bin/wrangler"
[[ -x "$wrangler" ]] || { echo "error: run npm ci in crates/scan-leaf-worker first" >&2; exit 1; }
profile=${BENCH_PROFILE:-release}
# shellcheck source=work-dir.sh
. "$root/crates/dist-bench/scripts/work-dir.sh"
bench_work_dir
work=$BENCH_RUN_DIR
out=$BENCH_RUN_OUT
qualified=0
teardown() {
    if [[ $qualified == 0 ]]; then
        export BENCH_KEEP_WORK=1
        bench_record_failure "$work" "$out" || echo "could not update scorecard; evidence retained at $work" >&2
    fi
    if [[ "${BENCH_KEEP:-0}" != 1 ]]; then
        "$root/crates/dist-bench/scripts/teardown-local.sh" "$work"
    fi
}
trap teardown EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "run directory: $work; report: $out"
mkdir -p "$work/store" "$work/state" "$work/scratch-native" "$work/logs"
chmod 700 "$work/scratch-native"
: >"$work/pids"
: >"$work/ports"
if command -v cargo-shared >/dev/null; then cargo_cmd=(cargo shared); else cargo_cmd=(cargo); fi
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$("${cargo_cmd[@]}" metadata --format-version 1 --no-deps --locked | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')}
export WRANGLER_SEND_METRICS=false
# Per-run secrets for the loopback stack only (never printed, never reused).
export LEAF_SHARED_SECRET="leaf-$$-$RANDOM-$RANDOM"
export COORDINATOR_SECRET="coordinator-$$-$RANDOM-$RANDOM"
export E2E_S3_ACCESS_KEY_ID="bench-$$-$RANDOM" E2E_S3_SECRET_ACCESS_KEY="bench-secret-$$-$RANDOM-$RANDOM"
dir_profile=$profile
[[ "$profile" == dev ]] && dir_profile=debug
"${cargo_cmd[@]}" build --profile "$profile" --locked -p axon-native-executor -p axon-front-door -p axon-dist-bench
bin="$CARGO_TARGET_DIR/$dir_profile"
(cd "$worker" && worker-build --profile release-worker --no-opt -- --locked --features local-stop)

# Fixtures: datagen `fact` (Zipf key, 1% DVs) and the 256-row `dim`.
rows=${BENCH_ROWS:-750000}
files=${BENCH_FILES:-24}
"$bin/axon-dist-bench" fixtures --dir "$work/store" --rows "$rows" --files "$files" >"$work/logs/fixtures.json"
du -sh "$work/store"
fixture_sha=$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$work/store/bench-dataset.json")
# The Workers read the tables through local R2 (`tables`); the native executor and the
# coordinator read the same files from $work/store (LOCAL_STORE_ROOT maps the bucket to it).
(cd "$work/store" && find fact dim -type f ! -name 'datagen-manifest.json' | sort) >"$work/logs/objects.txt"
while IFS= read -r key; do
    (cd "$work" && "$wrangler" r2 object put "axon-dist-bench-fixtures/$key" --file "$work/store/$key" --local --persist-to "$work/state" >/dev/null)
done <"$work/logs/objects.txt"
echo "uploaded $(wc -l <"$work/logs/objects.txt" | tr -d ' ') table objects to local R2"

ports=($(python3 -c 'import socket; ss=[socket.socket() for _ in range(4)]; [s.bind(("127.0.0.1",0)) for s in ss]; print(*(s.getsockname()[1] for s in ss))'))
base="http://127.0.0.1:${ports[0]}"
native="http://127.0.0.1:${ports[2]}"
coordinator="http://127.0.0.1:${ports[3]}"
printf '%s\n' "${ports[@]}" >"$work/ports"
cat >"$work/router.toml" <<CONFIG
name = "axon-bench-router"
main = "$router"
compatibility_date = "2026-11-01"
[[services]]
binding = "LEAF_0"
service = "axon-bench-leaf-0"
[[services]]
binding = "LEAF_1"
service = "axon-bench-leaf-1"
[[services]]
binding = "FRONT_DOOR"
service = "axon-bench-front-door"
CONFIG
for i in 0 1; do
    cat >"$work/leaf-$i.toml" <<CONFIG
name = "axon-bench-leaf-$i"
main = "$worker/build/index.js"
compatibility_date = "2026-11-01"
[vars]
TABLE_URI_PREFIX = "s3://axon-dist-bench-fixtures/"
OUTPUT_URI_PREFIX = "s3://axon-dist-bench-exchange/bench/"
LEAF_SHARED_SECRET = "$LEAF_SHARED_SECRET"
# As the hosted shape: one task per isolate with the whole 16 MiB buffer (the planner's leaf
# floor), so no planned leaf task is over the Worker's per-task share.
MAX_CONCURRENT_SCANS = "1"
MAX_BUFFERED_BYTES = "16777216"
[[r2_buckets]]
binding = "TABLES"
bucket_name = "axon-dist-bench-fixtures"
[[r2_buckets]]
binding = "OUTPUT"
bucket_name = "axon-dist-bench-exchange"
local_dev = { experimental_s3_credentials = { accessKeyId = "$E2E_S3_ACCESS_KEY_ID", secretAccessKey = "$E2E_S3_SECRET_ACCESS_KEY" } }
[[r2_buckets]]
binding = "CONTROL"
bucket_name = "axon-dist-bench-control"
local_dev = { experimental_s3_credentials = { accessKeyId = "$E2E_S3_ACCESS_KEY_ID", secretAccessKey = "$E2E_S3_SECRET_ACCESS_KEY" } }
CONFIG
done
# The front door Worker with its Containers classes stubbed to the loopback processes.
cat >"$work/front-door.toml" <<CONFIG
name = "axon-bench-front-door"
main = "$door/worker/src/local.js"
compatibility_date = "2026-11-01"
[vars]
COORDINATOR_SECRET = "$COORDINATOR_SECRET"
LEAF_SHARED_SECRET = "$LEAF_SHARED_SECRET"
OUTPUT_URI_PREFIX = "s3://axon-dist-bench-exchange/bench/"
LOCAL_CONTAINER_STUBS = "1"
COORDINATOR_URL = "$coordinator"
NATIVE_EXECUTOR_URL = "$native"
NATIVE_INSTANCES = "1"
[[r2_buckets]]
binding = "CONTROL"
bucket_name = "axon-dist-bench-control"
local_dev = { experimental_s3_credentials = { accessKeyId = "$E2E_S3_ACCESS_KEY_ID", secretAccessKey = "$E2E_S3_SECRET_ACCESS_KEY" } }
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
(cd "$work" && exec "$wrangler" dev --config "$work/router.toml" --config "$work/leaf-0.toml" --config "$work/leaf-1.toml" --config "$work/front-door.toml" --local --ip 127.0.0.1 --port "${ports[0]}" --inspector-port "${ports[1]}" --persist-to "$work/state") >"$work/logs/wrangler.log" 2>&1 &
echo "$!" >>"$work/pids"
s3="$base/cdn-cgi/local/r2/s3"
output_env=(OUTPUT_URI_PREFIX=s3://axon-dist-bench-exchange/bench/ CONTROL_BUCKET=axon-dist-bench-control OUTPUT_AWS_ENDPOINT="$s3" OUTPUT_AWS_REGION=auto
    OUTPUT_AWS_ACCESS_KEY_ID="$E2E_S3_ACCESS_KEY_ID" OUTPUT_AWS_SECRET_ACCESS_KEY="$E2E_S3_SECRET_ACCESS_KEY" OUTPUT_AWS_ALLOW_HTTP=true)
env TABLE_URI_PREFIX=s3://axon-dist-bench-fixtures/ ALLOW_ROOT_PREFIX=1 ENABLE_TEST_LOCAL_STORE=1 LOCAL_STORE_ROOT="$work/store" \
    "${output_env[@]}" MAX_CONCURRENT_SCANS=4 MAX_QUEUED_TASKS=16 QUEUE_WAIT_MS=60000 STOP_CHECK_MS=250 \
    SCRATCH_DIR="$work/scratch-native" LISTEN_ADDR="127.0.0.1:${ports[2]}" \
    "$bin/axon-native-executor" >"$work/logs/native.log" 2>&1 &
echo "$!" >>"$work/pids"
env TABLES="fact=s3://axon-dist-bench-fixtures/fact/,dim=s3://axon-dist-bench-fixtures/dim/" ENABLE_TEST_LOCAL_STORE=1 TABLE_LOCAL_STORE_ROOT="$work/store" \
    "${output_env[@]}" LEAF_ENDPOINTS="$base/leaf-0,$base/leaf-1" NATIVE_ENDPOINTS="$base/front-door/native" \
    LEAF_CONCURRENCY=1 NATIVE_CONCURRENCY=4 MAX_CONCURRENT_EXECUTIONS=8 MAX_QUEUED_EXECUTIONS=8 MAX_PLANNING=8 \
    PRICING_CONFIG="$door/config/pricing.json" SPEND_GUARD_CONFIG="$door/config/spend-guard.local.json" \
    STOP_POLL_MS=250 LISTEN_ADDR="127.0.0.1:${ports[3]}" \
    "$bin/axon-front-door" serve >"$work/logs/coordinator.log" 2>&1 &
echo "$!" >>"$work/pids"
for url in "$base/leaf-0/healthz" "$base/leaf-1/healthz" "$base/front-door/healthz" "$native/healthz" "$coordinator/healthz"; do
    for _ in {1..120}; do
        if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then break; fi
        sleep 1
    done
    curl -fsS --max-time 2 "$url" >/dev/null || { tail -50 "$work"/logs/*.log >&2; exit 1; }
done
echo "stack up: wrangler $("$wrangler" --version 2>/dev/null | tail -1) (local only) at $base; native $native; coordinator $coordinator"

# Every hop refuses a missing or wrong credential.
for path in /front-door/v1/queries /front-door/v1/metrics; do
    for secret in "" wrong; do
        status=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "x-axon-coordinator-secret: $secret" "$base$path")
        [[ $status == 401 ]] || { echo "error: $path with a bad coordinator secret answered $status" >&2; exit 1; }
    done
done
for url in "$base/front-door/native/v3/tasks" "$base/leaf-0/v3/tasks" "$native/v3/tasks" "$coordinator/v1/queries"; do
    status=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'x-leaf-shared-secret: wrong' -H 'x-axon-coordinator-secret: wrong' -d '{}' "$url")
    [[ $status == 401 ]] || { echo "error: $url with wrong secrets answered $status" >&2; exit 1; }
done
echo "auth: 401 at the front door Worker, its native route, a scan Worker, the native executor and the coordinator"

retain_results=()
[[ "${BENCH_KEEP_WORK:-0}" == 1 ]] && retain_results=(--keep-results)
export BENCH_OUTPUT_ACCESS_KEY_ID="$E2E_S3_ACCESS_KEY_ID" BENCH_OUTPUT_SECRET_ACCESS_KEY="$E2E_S3_SECRET_ACCESS_KEY"
set +e
"$bin/axon-dist-bench" run --target local --front-door "$base/front-door" \
    --metrics "front-door=front-door=$base/front-door" --metrics "leaf-0=worker=$base/leaf-0" \
    --metrics "leaf-1=worker=$base/leaf-1" --metrics "native=native=$native" \
    --catalog "fact=s3://axon-dist-bench-fixtures/fact/,dim=s3://axon-dist-bench-fixtures/dim/" \
    --tables-dir "$work/store" --output-root s3://axon-dist-bench-exchange/bench/ \
    --control-bucket axon-dist-bench-control --output-s3-endpoint "$s3" \
    --workloads "${BENCH_WORKLOADS:-W1,W2,W3,W4,J,B,S,O,K,R}" --reps "${BENCH_REPS:-3}" \
    --concurrency "${BENCH_CONCURRENCY:-1,8}" --deadline-ms "${BENCH_DEADLINE_MS:-600000}" --pricing "$door/config/pricing.json" \
    --dataset "$work/store/bench-dataset.json" --fixture-sha256 "$fixture_sha" --json "$out/scorecard.json" --markdown "$out/scorecard.md" \
    --evidence-dir "$work" ${retain_results[@]+"${retain_results[@]}"} \
    | tee "$out/bench.log"
bench=$?
set -e

if [[ $bench == 0 && "${BENCH_MATCH_NATIVE:-0}" == 1 ]]; then
    mkdir -p "$work/scratch-baseline"
    "$bin/axon-dist-bench" native-baseline --tables-dir "$work/store" \
        --dataset "$work/store/bench-dataset.json" --fixture-sha256 "$fixture_sha" \
        --scratch "$work/scratch-baseline" --concurrency "${BENCH_CONCURRENCY:-1,8}" \
        --reps "${BENCH_REPS:-3}" --deadline-ms "${BENCH_DEADLINE_MS:-600000}" --receipt "$out/native-attempts.json" | tee "$out/native.log"
    python3 "$root/crates/dist-bench/scripts/compare-local.py" \
        "$out/scorecard.json" "$out/native-attempts.json" | tee "$out/matched-parity.json"
fi

# STOP rehearsal: a long multi-stage query (a hash join of every column) runs, STOP is set, it is
# cancelled with nothing published, new queries and executor tasks are refused, executors
# drain; resume restores service.
stop_env=(env "${output_env[@]}")
long='{"execution_id":"stop-rehearsal-1","deadline_ms":600000,"query":{"kind":"join","spec":{"left":{"table":"fact","projection":["id","bucket","region","key","item","event_ts","reading","amount","label","payload"]},"right":{"table":"fact","projection":["id","payload"]},"left_keys":["id"],"right_keys":["id"],"partitions":8,"route":"hash","output_names":["id","bucket","region","key","item","event_ts","reading","amount","label","payload","r_id","r_payload"]}}}'
curl -s -o "$out/stop-running.json" -w '%{http_code}' -H "x-axon-coordinator-secret: $COORDINATOR_SECRET" -H 'content-type: application/json' -d "$long" "$base/front-door/v1/queries" >"$out/stop-running.status" &
running=$!
for _ in {1..400}; do
    if curl -fsS -H "x-axon-coordinator-secret: $COORDINATOR_SECRET" "$coordinator/v1/queries/stop-rehearsal-1" 2>/dev/null | grep -q '"running"'; then break; fi
    sleep 0.02
done
"${stop_env[@]}" "$bin/axon-front-door" stop --owner dry-run-operator --reason "STOP rehearsal" --json | tee "$out/stop-ack.json"
wait "$running" || true
next='{"execution_id":"stop-rehearsal-2","deadline_ms":60000,"query":{"kind":"aggregate","spec":{"input":{"table":"fact","projection":["key","id"]},"group_by":["key"],"aggregates":[{"func":"count_star","alias":"n"}],"partitions":2}}}'
refused=$(curl -s -o "$out/stop-refused.json" -w '%{http_code}' -H "x-axon-coordinator-secret: $COORDINATOR_SECRET" -H 'content-type: application/json' -d "$next" "$base/front-door/v1/queries")
leaf=$(curl -s -o /dev/null -w '%{http_code}' -H "x-leaf-shared-secret: $LEAF_SHARED_SECRET" -d '{}' "$base/leaf-0/v3/tasks")
nat=$(curl -s -o /dev/null -w '%{http_code}' -H "x-leaf-shared-secret: $LEAF_SHARED_SECRET" -d '{}' "$native/v3/tasks")
drained=no
for _ in {1..300}; do
    if curl -fsS -H "x-leaf-shared-secret: $LEAF_SHARED_SECRET" "$native/v1/metrics" | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin)["in_flight"] == 0 else 1)'; then drained=yes; break; fi
    sleep 0.2
done
record=$(curl -fsS -H "x-axon-coordinator-secret: $COORDINATOR_SECRET" "$coordinator/v1/queries/stop-rehearsal-1")
"${stop_env[@]}" "$bin/axon-front-door" resume | tee -a "$out/stop.log"
sleep 0.5
resumed=$(curl -s -o "$out/stop-resumed.json" -w '%{http_code}' -H "x-axon-coordinator-secret: $COORDINATOR_SECRET" -H 'content-type: application/json' -d "${next/stop-rehearsal-2/stop-rehearsal-3}" "$base/front-door/v1/queries")
python3 - "$out" "$(cat "$out/stop-running.status")" "$refused" "$leaf" "$nat" "$drained" "$resumed" "$record" <<'PY' | tee "$out/stop-rehearsal.txt"
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
running, refused, leaf, native, drained, resumed, record = sys.argv[2:9]
running_body = json.loads((out / 'stop-running.json').read_text() or '{}')
refused_body = json.loads((out / 'stop-refused.json').read_text() or '{}')
record = json.loads(record)
ack = json.loads((out / "stop-ack.json").read_text())
checks = {
    'publication fenced, provider quiescence unknown': ack.get('publication_fenced') is True and 'quiesced_by' in ack and ack['quiesced_by'] is None,
    'running query cancelled (503 stopped)': running == '503' and running_body.get('error') == 'stopped',
    'execution finished as stopped, nothing published': record.get('state') == 'finished' and record.get('answer', {}).get('error') == 'stopped',
    'new query refused at the front door (503 stopped)': refused == '503' and refused_body.get('error') == 'stopped',
    'scan Worker refuses tasks (503)': leaf == '503',
    'native executor refuses tasks (503)': native == '503',
    'native executor drained (in_flight 0)': drained == 'yes',
    'resume: a query publishes (200)': resumed == '200',
}
for name, ok in checks.items():
    print(f"stop-rehearsal {'ok  ' if ok else 'FAIL'} {name}")
print(f"stop-rehearsal running answer: {running_body.get('error')}: {running_body.get('message', '')[:160]}")
sys.exit(0 if all(checks.values()) else 1)
PY
# Any failed pipeline above exits through the trap with the run still retained.
if [[ $bench != 0 ]] || ! bench_matrix_passed "$out/scorecard.json"; then
    exit 1
fi
du -sh "$work/state" "$work/store" | tee "$out/disk.txt"
echo "matrix and STOP rehearsal passed; scorecard=$out/scorecard.md"
qualified=1
