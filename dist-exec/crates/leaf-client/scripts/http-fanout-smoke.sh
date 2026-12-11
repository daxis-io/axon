#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
root=$PWD
worker="$root/crates/scan-leaf-worker"
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$(git rev-parse --path-format=absolute --git-common-dir)/../target}
for tool in worker-build wasm-bindgen python3 curl; do
    command -v "$tool" >/dev/null || { echo "error: $tool must be on PATH (see scan-leaf-worker/README.md)" >&2; exit 1; }
done
if command -v cargo-shared >/dev/null; then cargo_cmd=(cargo shared); else cargo_cmd=(cargo); fi
tmp=$(mktemp -d "${TMPDIR:-/tmp}/axon-http-fanout.XXXXXX")
pids=()
cleanup() {
    for pid in ${pids[@]+"${pids[@]}"}; do kill "$pid" 2>/dev/null || true; done
    for pid in ${pids[@]+"${pids[@]}"}; do wait "$pid" 2>/dev/null || true; done
    rm -rf "$tmp"
}
trap cleanup EXIT
mkdir -p "$tmp/tmp" "$tmp/state" "$tmp/store"
(cd "$worker" && npm ci)
TMPDIR="$tmp/tmp" "${cargo_cmd[@]}" test -p axon-scan-leaf --test splits_and_limits row_group_splits_union_to_the_single_task_result --locked >/dev/null
split=$(find "$tmp/tmp" -maxdepth 1 -type d -name '*-splits' -print -quit)
[[ -n "$split" ]] || { echo 'split fixture missing' >&2; exit 1; }
data="$root/crates/scan-leaf/tests/data"
python3 "$worker/scripts/make-tasks.py" "$tmp" "$data/table-with-dv-small" "$data/table-without-dv-small" "$split"
wrangler="$worker/node_modules/.bin/wrangler"
for name in table-with-dv-small table-without-dv-small split; do
    case "$name" in split) dir=$split ;; *) dir="$data/$name" ;; esac
    ln -s "$dir" "$tmp/store/$name"
    for file in "$dir"/*.parquet "$dir"/*.bin; do
        [[ -f "$file" ]] || continue
        (cd "$tmp" && "$wrangler" r2 object put "tables/$name/$(basename "$file")" --file "$file" --local --persist-to "$tmp/state" >/dev/null)
done
done
cp -R "$tmp/state" "$tmp/state-0"
cp -R "$tmp/state" "$tmp/state-1"
(cd "$worker" && worker-build --profile release-worker --no-opt -- --locked --features local-stop)
"${cargo_cmd[@]}" build -p axon-leaf-client --example fanout --locked
"${cargo_cmd[@]}" build -p axon-native-executor --locked
ports=($(python3 -c 'import socket; ss=[socket.socket() for _ in range(5)]; [s.bind(("127.0.0.1",0)) for s in ss]; print(*(s.getsockname()[1] for s in ss))'))
for i in 0 1; do
cat >"$tmp/wrangler-$i.toml" <<CONFIG
name = "axon-scan-leaf-fanout-$i"
main = "$worker/build/index.js"
compatibility_date = "2026-11-01"
[vars]
TABLE_URI_PREFIX = "s3://tables/"
# A scan-only leaf: no OUTPUT_URI_PREFIX, so no STOP record to read (explicit).
SCAN_ONLY = "1"
[[r2_buckets]]
binding = "TABLES"
bucket_name = "tables"
CONFIG
(cd "$tmp" && exec "$wrangler" dev --config "$tmp/wrangler-$i.toml" --local --ip 127.0.0.1 --port "${ports[$i]}" --inspector-port "${ports[$((i+3))]}" --persist-to "$tmp/state-$i" --var LEAF_SHARED_SECRET:smoke-secret) >"$tmp/worker-$i.log" 2>&1 &
pids+=("$!")
done
SCAN_ONLY=1 LEAF_LOG_LEVEL=debug LEAF_SHARED_SECRET=smoke-secret TABLE_URI_PREFIX=s3://tables/ ALLOW_ROOT_PREFIX=1 ENABLE_TEST_LOCAL_STORE=1 LOCAL_STORE_ROOT="$tmp/store" LISTEN_ADDR="127.0.0.1:${ports[2]}" "$CARGO_TARGET_DIR/debug/axon-native-executor" >"$tmp/native.log" 2>&1 &
pids+=("$!")
for i in 0 1 2; do
    for _ in {1..120}; do
        if curl -fsS "http://127.0.0.1:${ports[$i]}/healthz" >/dev/null 2>&1; then break; fi
        if ! kill -0 "${pids[$i]}" 2>/dev/null; then cat "$tmp"/*.log >&2; exit 1; fi
        sleep 1
    done
    curl -fsS "http://127.0.0.1:${ports[$i]}/healthz" >/dev/null || { cat "$tmp"/*.log >&2; exit 1; }
done
"$CARGO_TARGET_DIR/debug/examples/fanout" smoke-secret "$tmp" "http://127.0.0.1:${ports[0]}" "http://127.0.0.1:${ports[1]}" "http://127.0.0.1:${ports[2]}"
python3 - "$tmp" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
def result(name):
    r = json.loads((p / f'{name}.result').read_text())
    states, = r['outcome']['Ok']['PartialAggregates']['groups']
    return r['metrics'], states['states']
m, states = result('table-with-dv-small')
actual = (m['rows_read'], m['rows_after_dv'], states[1]['Sum']['Int64'])
assert actual == (10, 8, 36), actual
print(f'DV fixture: rows_read={actual[0]} rows_after_dv={actual[1]} sum={actual[2]}')
m, states = result('split')
parts = [result(f'split-{i}') for i in range(3)]
assert sum(x[0]['rows_read'] for x in parts) == m['rows_read']
assert sum(x[0]['rows_after_dv'] for x in parts) == m['rows_after_dv']
assert sum(x[1][0]['Count'] for x in parts) == states[0]['Count']
assert sum(x[1][1]['Sum']['Int64'] for x in parts) == states[1]['Sum']['Int64']
print('split tasks: merged counts and sum equal single task')
for i in range(2):
    assert 'POST /scan 200' in (p / f'worker-{i}.log').read_text(), f'worker {i} did not serve a scan'
assert 'scan completed' in (p / 'native.log').read_text(), 'native executor did not serve a scan'
print('both Workers and the native executor served fan-out requests')
PY
