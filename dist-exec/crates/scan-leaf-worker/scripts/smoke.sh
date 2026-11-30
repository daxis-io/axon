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
[[ -n "$split" ]]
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
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
"$wrangler" dev --local --ip 127.0.0.1 --port "$port" --persist-to "$tmp/state" --var LEAF_SHARED_SECRET:smoke-secret >"$tmp/wrangler.log" 2>&1 &
pid=$!
url="http://127.0.0.1:$port"
for i in {1..120}; do
    if curl -fsS "$url/healthz" >/dev/null 2>&1; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$tmp/wrangler.log"; exit 1; fi
    sleep 1
done
curl -fsS "$url/healthz" >/dev/null
for auth in missing wrong; do
    if [[ $auth == wrong ]]; then
        status=$(curl -s -o /dev/null -w '%{http_code}' -H 'x-leaf-shared-secret: wrong' -X POST "$url/scan")
    else
        status=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$url/scan")
    fi
    [[ $status == 401 ]]
done
for name in table-with-dv-small table-without-dv-small split split-0 split-1 split-2; do
    curl -fsS -H 'x-leaf-shared-secret: smoke-secret' -H 'content-type: application/json' --data-binary "@$tmp/$name.json" "$url/scan" >"$tmp/$name.result"
done
python3 - "$tmp" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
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
print('healthz: ok; missing/wrong secret: 401')
PY
