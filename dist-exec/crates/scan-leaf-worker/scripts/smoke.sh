#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(git rev-parse --show-toplevel)
common=$(git rev-parse --path-format=absolute --git-common-dir)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-${common%/.git}/target}
tmp=$(mktemp -d "$PWD/.smoke.XXXXXX")
pid=
cleanup() {
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
mkdir -p "$tmp/tmp" "$tmp/state"
if command -v cargo-shared >/dev/null; then cargo_cmd=(cargo shared); else cargo_cmd=(cargo); fi
TMPDIR="$tmp/tmp" "${cargo_cmd[@]}" test --manifest-path "$root/dist-exec/Cargo.toml" -p axon-scan-leaf --test splits_and_limits row_group_splits_union_to_the_single_task_result --locked >/dev/null
split=$(find "$tmp/tmp" -maxdepth 1 -type d -name '*-splits' -print -quit)
if [[ -z "$split" ]]; then echo "error: split DV fixture was not produced by the leaf test" >&2; exit 1; fi
data="$root/dist-exec/crates/scan-leaf/tests/data"
python3 scripts/make-tasks.py "$tmp" "$data/table-with-dv-small" "$data/table-without-dv-small" "$split"
wrangler="$PWD/node_modules/.bin/wrangler"
for name in table-with-dv-small table-without-dv-small split; do
    case "$name" in split) dir=$split ;; *) dir="$data/$name" ;; esac
    for file in "$dir"/*.parquet "$dir"/*.bin; do
        [[ -f "$file" ]] || continue
        "$wrangler" r2 object put "tables/$name/$(basename "$file")" --file "$file" --local --persist-to "$tmp/state" >/dev/null
    done
done
worker-build --profile release-worker --no-opt -- --locked --features local-stop
cat >"$tmp/wrangler.toml" <<CONFIG
name = "axon-scan-leaf-worker-smoke"
main = "$PWD/build/index.js"
compatibility_date = "2026-11-01"
[vars]
TABLE_URI_PREFIX = "s3://tables/"
# A scan-only leaf: no OUTPUT_URI_PREFIX, so no STOP record to read (explicit).
SCAN_ONLY = "1"
[[r2_buckets]]
binding = "TABLES"
bucket_name = "tables"
CONFIG
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
"$wrangler" dev --config "$tmp/wrangler.toml" --local --ip 127.0.0.1 --port "$port" --persist-to "$tmp/state" --var LEAF_SHARED_SECRET:smoke-secret >"$tmp/wrangler.log" 2>&1 &
pid=$!
url="http://127.0.0.1:$port"
for i in {1..120}; do
    if curl -fsS "$url/healthz" >/dev/null 2>&1; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$tmp/wrangler.log"; exit 1; fi
    sleep 1
done
if ! curl -fsS "$url/healthz" >/dev/null; then
    echo "error: wrangler readiness timed out" >&2
    cat "$tmp/wrangler.log" >&2
    exit 1
fi
for auth in missing wrong; do
    if [[ $auth == wrong ]]; then
        status=$(curl -s -o /dev/null -w '%{http_code}' -H 'x-leaf-shared-secret: wrong' -X POST "$url/scan")
    else
        status=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$url/scan")
    fi
    [[ $status == 401 ]]
done
status=$(curl -s -o "$tmp/error.json" -w '%{http_code}' -H 'x-leaf-shared-secret: smoke-secret' -X POST "$url/scan")
[[ $status == 400 ]]
python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["error"] == "invalid_task_json"' "$tmp/error.json"
status=$(curl -s -o "$tmp/error.json" -w '%{http_code}' -H 'x-leaf-shared-secret: smoke-secret' -d '{"contract_version":3}' "$url/scan")
[[ $status == 400 ]]
python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["error"] == "unsupported_contract_version"' "$tmp/error.json"
# Contract version 3 has its own route: versions 1 and 2 are refused there, and without
# OUTPUT_URI_PREFIX and an OUTPUT binding a valid version 3 task is refused before execution.
status=$(curl -s -o "$tmp/error.json" -w '%{http_code}' -H 'x-leaf-shared-secret: smoke-secret' -d '{"contract_version":1}' "$url/v3/tasks")
[[ $status == 400 ]]
python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["error"] == "unsupported_contract_version"' "$tmp/error.json"
status=$(curl -s -o "$tmp/error.json" -w '%{http_code}' -H 'x-leaf-shared-secret: smoke-secret' --data-binary "@$root/dist-exec/crates/scan-task/tests/fixtures/v3/task-scan-to-objects.json" "$url/v3/tasks")
[[ $status == 503 ]]
python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["error"] == "output_not_configured"' "$tmp/error.json"
python3 - "$tmp" <<'PYTASK'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1]); task = json.loads((p / 'table-with-dv-small.json').read_text()); task['query_id'] = ''
(p / 'bad-identity.json').write_text(json.dumps(task))
PYTASK
status=$(curl -s -o "$tmp/error.json" -w '%{http_code}' -H 'x-leaf-shared-secret: smoke-secret' --data-binary "@$tmp/bad-identity.json" "$url/scan")
[[ $status == 400 ]]
python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["error"] == "invalid_task_identity"' "$tmp/error.json"
# A task on another scheme for the same bucket: valid for the contract, refused by the prefix.
python3 - "$tmp" <<'PYTASK'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
(p / 'cross-scheme.json').write_text((p / 'table-with-dv-small.json').read_text().replace('s3://tables/', 'r2://tables/'))
# Admit the eight-byte trailer, then refuse the larger footer before its GET.
task = json.loads((p / 'table-without-dv-small.json').read_text())
task['task_id'] = 'footer-cap'
task['aggregate'] = None
task['limits']['max_buffered_bytes'] = 8
(p / 'footer-cap.json').write_text(json.dumps(task))
PYTASK
curl -fsS -H 'x-leaf-shared-secret: smoke-secret' "$url/v1/metrics" >"$tmp/before-cap.json"
status=$(curl -sS -o "$tmp/footer-cap.result" -w '%{http_code}' -H 'x-leaf-shared-secret: smoke-secret' -H 'content-type: application/json' --data-binary "@$tmp/footer-cap.json" "$url/scan")
if [[ $status != 200 ]]; then
    printf 'footer-cap: expected HTTP 200, got %s\n' "$status" >&2
    cat "$tmp/footer-cap.result" >&2
    exit 1
fi
curl -fsS -H 'x-leaf-shared-secret: smoke-secret' "$url/v1/metrics" >"$tmp/after-cap.json"
for name in table-with-dv-small table-without-dv-small split split-0 split-1 split-2 v2 v2-grouped cross-scheme; do
    curl -fsS -H 'x-leaf-shared-secret: smoke-secret' -H 'content-type: application/json' --data-binary "@$tmp/$name.json" "$url/scan" >"$tmp/$name.result"
done
python3 - "$tmp" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
refused = json.loads((p / 'footer-cap.result').read_text())
before = json.loads((p / 'before-cap.json').read_text())
after = json.loads((p / 'after-cap.json').read_text())
assert (refused['contract_version'], refused['query_id'], refused['task_id'], refused['attempt']) == (1, 'smoke', 'footer-cap', 0)
assert refused['outcome']['Err']['kind'] == 'LimitExceeded', refused
assert after['admitted'] - before['admitted'] == 1
assert after['table_get'] - before['table_get'] == 1
assert after['table_bytes_read'] - before['table_bytes_read'] == refused['metrics']['bytes_fetched'] == 8
print('footer-cap: HTTP 200 LimitExceeded; 1 TABLES GET attempt and 8 completed body bytes')
def result(name):
    r = json.loads((p / f'{name}.result').read_text())
    states, = r['outcome']['Ok']['PartialAggregates']['groups']
    return r['metrics'], states['states']
for name, expected in [('table-with-dv-small', (10, 8, 36)), ('table-without-dv-small', (10, 10, 45))]:
    m, states = result(name)
    actual = (m['rows_read'], m['rows_after_dv'], states[1]['Sum']['Int64'])
    assert actual == expected, (name, actual)
    print(f'{name}: rows_read={actual[0]} rows_after_dv={actual[1]} sum={actual[2]}')
m, states = result('split')
parts = [result(f'split-{i}') for i in range(3)]
assert sum(x[0]['rows_read'] for x in parts) == m['rows_read']
assert sum(x[0]['rows_after_dv'] for x in parts) == m['rows_after_dv']
assert sum(x[1][0]['Count'] for x in parts) == states[0]['Count']
assert sum(x[1][1]['Sum']['Int64'] for x in parts) == states[1]['Sum']['Int64']
print('split tasks: merged counts and sum equal single task')
for name in ('v2', 'v2-grouped'):
    r = json.loads((p / f'{name}.result').read_text())
    assert r['contract_version'] == 2, r
    out = r['outcome']['Ok']['PartitionedAggregates']
    assert out['num_partitions'] == 4
    groups = [g for part in out['partitions'] for g in part['groups']]
    assert [part['partition'] for part in out['partitions']] == sorted({part['partition'] for part in out['partitions']})
    count = sum(g['states'][0]['Count'] for g in groups)
    distinct = sorted(v['Int64'] for g in groups for v in g['states'][1]['CountDistinct']['values'])
    assert count == 8 and distinct == list(range(1, 9)), (name, count, distinct)
    print(f'{name}: v2 partitions={[part["partition"] for part in out["partitions"]]} groups={len(groups)} count={count} distinct={len(distinct)}')
r = json.loads((p / 'cross-scheme.result').read_text())
error = r['outcome']['Err']
assert error['kind'] == 'Io' and 'different scheme or authority' in error['message'], error
print(f"cross-scheme: {error['kind']}: {error['message']}")
print('healthz: ok; missing/wrong secret: 401; empty body/unsupported version 3/identity: 400')
PY
