#!/usr/bin/env bash
# Local workerd proof of the private supplied-bytes recipient. Not deployed, no cloud calls.
#
# Starts `wrangler dev` on the committed wrangler.private.toml (no TABLES, OUTPUT, STOP or route),
# sends one authorized Arco-shaped envelope and one mutation per refusal, and checks that every
# refusal leaves scan admission unchanged. All requests, responses and metrics are kept in
# PRIVATE_PROOF_DIR (default: a fresh mktemp directory), so failed trials stay on disk.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(git rev-parse --show-toplevel)
common=$(git rev-parse --path-format=absolute --git-common-dir)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-${common%/.git}/target}
# zstd-sys compiles C for wasm32; Apple's clang has no wasm32 backend, so use Homebrew LLVM when present.
if [[ -x /opt/homebrew/opt/llvm/bin/clang ]]; then
    export CC_wasm32_unknown_unknown=${CC_wasm32_unknown_unknown:-/opt/homebrew/opt/llvm/bin/clang}
    export AR_wasm32_unknown_unknown=${AR_wasm32_unknown_unknown:-/opt/homebrew/opt/llvm/bin/llvm-ar}
fi
proof=${PRIVATE_PROOF_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/private-proof.XXXXXX")}
mkdir -p "$proof/envelopes"
echo "proof dir: $proof"
python3 -I scripts/make-private-envelopes.py "$proof/envelopes" ../scan-leaf/tests/data/table-without-dv-small
worker-build --profile release-worker --no-opt -- --locked >"$proof/worker-build.log" 2>&1
python3 - "$proof/zeros.bin" <<'PYZ'
import pathlib, sys
pathlib.Path(sys.argv[1]).write_bytes(b' ' * (24 * 1024 * 1024))
PYZ
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
wrangler="$PWD/node_modules/.bin/wrangler"
"$wrangler" dev --config wrangler.private.toml --local --ip 127.0.0.1 --port "$port" \
    --persist-to "$proof/state" --var PRIVATE_ADAPTER_SECRET:smoke-private-secret \
    >"$proof/wrangler.log" 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true' EXIT
url="http://127.0.0.1:$port"
for _ in $(seq 1 180); do
    if curl -fsS "$url/healthz" >/dev/null 2>&1; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$proof/wrangler.log"; exit 1; fi
    sleep 1
done
curl -fsS "$url/healthz" >/dev/null
python3 -I - "$proof" "$url" <<'PY'
import json, pathlib, subprocess, sys

proof, url = pathlib.Path(sys.argv[1]), sys.argv[2]
SECRET = 'smoke-private-secret'
ROUTE = f'{url}/private/v1/supplied-scan'
METRICS = f'{url}/private/v1/metrics'
log = []


def call(name, method, target, *, secret=SECRET, data=None, header_secret=True):
    cmd = ['curl', '-s', '-o', str(proof / f'{name}.body'), '-w', '%{http_code}', '-X', method, target]
    if header_secret and secret is not None:
        cmd += ['-H', f'x-axon-private-adapter-secret: {secret}']
    if data is not None:
        cmd += ['-H', 'content-type: application/json', '--data-binary', data]
    status = int(subprocess.run(cmd, capture_output=True, text=True, check=True).stdout)
    body = (proof / f'{name}.body').read_bytes()
    log.append({'case': name, 'method': method, 'target': target, 'status': status,
                'body_bytes': len(body)})
    return status, body


def metrics():
    status, body = call('metrics', 'GET', METRICS)
    assert status == 200, (status, body)
    doc = json.loads(body)
    (proof / 'metrics.json').write_text(json.dumps(doc, indent=2))
    return doc


def expect(name, status, body, want_status, want_code):
    got = json.loads(body) if body[:1] == b'{' else {}
    assert (status, got.get('error')) == (want_status, want_code), (name, status, body[:300])


before = metrics()
assert before['admitted'] == 0 and before['refused_pre_admission'] == 0, before

# The route surface: no public scan route, and the private route refuses without the secret.
status, body = call('healthz', 'GET', f'{url}/healthz', secret=None)
assert status == 200 and body == b'ok', (status, body)
status, body = call('scan-is-not-served', 'POST', f'{url}/scan', data='{}')
expect('scan-is-not-served', status, body, 404, 'not_found')
status, body = call('no-secret', 'POST', ROUTE, secret=None,
                    data=(proof / 'envelopes/authorized.json').read_text())
expect('no-secret', status, body, 401, 'unauthorized')
status, body = call('wrong-secret', 'POST', ROUTE, secret='not-the-secret',
                    data=(proof / 'envelopes/authorized.json').read_text())
expect('wrong-secret', status, body, 401, 'unauthorized')

# One authorized scan: the exact bundle bytes, the accepted snapshot key, a valid task.
status, body = call('authorized', 'POST', ROUTE,
                    data=(proof / 'envelopes/authorized.json').read_text())
assert status == 200, (status, body[:500])
result = json.loads(body)
(proof / 'authorized.result.json').write_text(json.dumps(result, indent=2))
states, = result['outcome']['Ok']['PartialAggregates']['groups']
rows_read, rows_after_dv = result['metrics']['rows_read'], result['metrics']['rows_after_dv']
total = states['states'][1]['Sum']['Int64']
assert (rows_read, rows_after_dv, total) == (10, 10, 45), (rows_read, rows_after_dv, total)
after_ok = metrics()
assert after_ok['admitted'] == 1 and after_ok['refused_pre_admission'] == 0, after_ok
print(f'authorized: rows_read={rows_read} rows_after_dv={rows_after_dv} sum={total}')

# Denied and corrupt attempts: each refusal must leave admitted at 1 and count one pre-admission.
refusals = [
    ('missing-object', 422, 'supplied_binding_mismatch'),
    ('extra-object', 422, 'supplied_binding_mismatch'),
    ('wrong-sha', 422, 'supplied_binding_mismatch'),
    ('corrupt-byte', 422, 'supplied_binding_mismatch'),
    ('wrong-snapshot', 409, 'supplied_snapshot_mismatch'),
    ('missing-snapshot', 400, 'invalid_supplied_envelope'),
    ('flow-bearer-field', 400, 'invalid_supplied_envelope'),
    ('contract-v2', 400, 'unsupported_contract_version'),
    ('declared-oversize', 413, 'supplied_limit_exceeded'),
]
pre = after_ok['refused_pre_admission']
for name, want_status, want_code in refusals:
    status, body = call(name, 'POST', ROUTE, data=(proof / f'envelopes/{name}.json').read_text())
    expect(name, status, body, want_status, want_code)
    pre += 1
    now = metrics()
    assert now['admitted'] == 1, (name, now)
    assert now['refused_pre_admission'] == pre, (name, now)
    print(f'{name}: {status} {want_code}; admitted={now["admitted"]}')

# A body over the byte budget is refused on its declared length, before it is buffered.
status, body = call('body-oversize', 'POST', ROUTE, data=f'@{proof}/zeros.bin')
expect('body-oversize', status, body, 413, 'body_too_large')
pre += 1
now = metrics()
assert now['admitted'] == 1 and now['refused_pre_admission'] == pre, now
print(f'body-oversize: 413 body_too_large; admitted={now["admitted"]}')

final = metrics()
assert final['admitted'] == 1, final
assert final['refused_unauthorized'] == 2, final
assert final['refused_pre_admission'] == 10, final
assert final['refused_busy'] == 0, final
(proof / 'cases.json').write_text(json.dumps(log, indent=2))
print(f'final metrics: admitted={final["admitted"]} refused_pre_admission={final["refused_pre_admission"]} '
      f'refused_unauthorized={final["refused_unauthorized"]} refused_busy={final["refused_busy"]}')
PY
if grep -q "TABLES" "$proof/wrangler.log"; then echo "error: TABLES binding appeared in wrangler log" >&2; exit 1; fi
echo "private proof: PASS (receipts in $proof)"
