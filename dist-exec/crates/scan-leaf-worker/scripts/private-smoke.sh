#!/usr/bin/env bash
# Local workerd proof of the private supplied-bytes recipient. Not deployed, no cloud calls.
#
# Starts `wrangler dev` on the committed wrangler.private.toml (no TABLES, OUTPUT, STOP, routes or
# preview URLs). It checks, in order: the public surface, an authorized small scan, a near-limit
# authorized scan (8 MB source, under the 8 MiB cap), a stalled upload that holds the permit (a
# second request is refused busy, then the stall is cut off and the permit is released), a chunked
# over-limit upload with no Content-Length, and one mutation per refusal. Each refusal must leave
# `admitted` unchanged. Requests, responses and metrics are kept in PRIVATE_PROOF_DIR.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(git rev-parse --show-toplevel)
common=$(git rev-parse --path-format=absolute --git-common-dir)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-${common%/.git}/target}
if [[ -x /opt/homebrew/opt/llvm/bin/clang ]]; then
    export CC_wasm32_unknown_unknown=${CC_wasm32_unknown_unknown:-/opt/homebrew/opt/llvm/bin/clang}
    export AR_wasm32_unknown_unknown=${AR_wasm32_unknown_unknown:-/opt/homebrew/opt/llvm/bin/llvm-ar}
fi
proof=${PRIVATE_PROOF_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/private-proof.XXXXXX")}
mkdir -p "$proof/envelopes"
echo "proof dir: $proof"
python3 -I scripts/make-private-envelopes.py "$proof/envelopes" ../scan-leaf/tests/data/table-without-dv-small
near_python=${NEAR_LIMIT_PYTHON:-python3}
"$near_python" -I scripts/make-near-limit-envelope.py "$proof/near-limit" >"$proof/near-limit.summary.json"
worker-build --profile release-worker --no-opt -- --locked >"$proof/worker-build.log" 2>&1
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
import json, pathlib, socket, subprocess, sys, time

proof, url = pathlib.Path(sys.argv[1]), sys.argv[2]
host, port = url.split('//')[1].split(':')
port = int(port)
SECRET = 'smoke-private-secret'
ROUTE = f'{url}/private/v1/supplied-scan'
METRICS = f'{url}/private/v1/metrics'
log = []


def call(name, method, target, *, secret=SECRET, data=None):
    cmd = ['curl', '-s', '-o', str(proof / f'{name}.body'), '-w', '%{http_code}', '-X', method, target]
    if secret is not None:
        cmd += ['-H', f'x-axon-private-adapter-secret: {secret}']
    if data is not None:
        cmd += ['-H', 'content-type: application/json', '--data-binary', data]
    t0 = time.monotonic()
    status = int(subprocess.run(cmd, capture_output=True, text=True, check=True).stdout)
    body = (proof / f'{name}.body').read_bytes()
    log.append({'case': name, 'method': method, 'status': status, 'body_bytes': len(body),
                'seconds': round(time.monotonic() - t0, 3)})
    return status, body


def metrics():
    status, body = call('metrics', 'GET', METRICS)
    assert status == 200, (status, body)
    doc = json.loads(body)
    return doc


def expect(name, status, body, want_status, want_code):
    got = json.loads(body) if body[:1] == b'{' else {}
    assert (status, got.get('error')) == (want_status, want_code), (name, status, body[:300])


def raw_request(head, body_chunks=(), keep_open=False):
    """Sends raw HTTP bytes; returns (status, body) of the first response, or the partial read."""
    sock = socket.create_connection((host, port), timeout=30)
    sock.sendall(head)
    for chunk in body_chunks:
        try:
            sock.sendall(chunk)
        except OSError:
            break
    if keep_open:
        return sock
    data = b''
    while True:
        try:
            piece = sock.recv(65536)
        except (socket.timeout, OSError):
            break
        if not piece:
            break
        data += piece
    sock.close()
    status = int(data.split(b' ', 2)[1]) if data.startswith(b'HTTP/') else None
    return status, data


before = metrics()
assert before['admitted'] == 0 and before['refused_pre_admission'] == 0, before

# The public surface: no scan route, no preview-style host, no shared secret on this Worker.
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
status, body = call('metrics-wrong-secret', 'GET', METRICS, secret='not-the-secret')
expect('metrics-wrong-secret', status, body, 401, 'unauthorized')

# One authorized small scan.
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

# One authorized near-limit scan: 8,004,262 source bytes, below the 8 MiB cap.
summary = json.loads((proof / 'near-limit.summary.json').read_text())
near_env = proof / 'near-limit/near-limit.json'
mem_before = metrics()['wasm_memory_bytes']
status, body = call('near-limit', 'POST', ROUTE, data=f'@{near_env}')
assert status == 200, (status, body[:500])
near = json.loads(body)
(proof / 'near-limit.result.json').write_text(json.dumps(near, indent=2))
states, = near['outcome']['Ok']['PartialAggregates']['groups']
count = states['states'][0]['Count']
total = states['states'][1]['Sum']['Int64']
assert (count, total) == (summary['expected_count'], summary['expected_sum']), (count, total)
mem_after = metrics()['wasm_memory_bytes']
after_near = metrics()
assert after_near['admitted'] == 2 and after_near['refused_pre_admission'] == 0, after_near
print(f'near-limit: source={summary["source_bytes"]} count={count} sum={total} '
      f'wasm_memory_before={mem_before} wasm_memory_after={mem_after} seconds={log[-1]["seconds"]}')

# A stalled upload holds the permit: a second request is refused busy while it is held.
head = (f'POST /private/v1/supplied-scan HTTP/1.1\r\nHost: {host}:{port}\r\n'
        f'x-axon-private-adapter-secret: {SECRET}\r\ncontent-type: application/json\r\n'
        f'Content-Length: 100000\r\n\r\n').encode()
stall = raw_request(head, [b'{"task"'], keep_open=True)
time.sleep(1)
status, body = call('busy-while-stalled', 'POST', ROUTE,
                    data=(proof / 'envelopes/authorized.json').read_text())
expect('busy-while-stalled', status, body, 503, 'busy')
stall.settimeout(30)
data = b''
t0 = time.monotonic()
while True:
    try:
        piece = stall.recv(65536)
    except (socket.timeout, OSError):
        break
    if not piece:
        break
    data += piece
stall.close()
stalled_status = int(data.split(b' ', 2)[1])
assert stalled_status == 408 and b'upload_deadline_exceeded' in data, data[:300]
log.append({'case': 'stalled-upload', 'status': stalled_status,
            'seconds': round(time.monotonic() - t0 + 1, 3)})
status, body = call('after-stall-released', 'POST', ROUTE,
                    data=(proof / 'envelopes/authorized.json').read_text())
assert status == 200, (status, body[:300])
after_stall = metrics()
assert after_stall['admitted'] == 3 and after_stall['refused_busy'] == 1, after_stall
print(f'stalled upload: 408 upload_deadline_exceeded after {log[-2]["seconds"]}s; '
      f'busy-while-stalled 503; permit released (admitted={after_stall["admitted"]})')

# A chunked upload with no Content-Length, over the body bound, is refused as it arrives. The
# client stops sending at the chunk that crosses the bound and then reads the answer. Sending past
# the server's answer would leave unread input on the server, which resets the connection and
# discards the 413 on the client (the first trial's failure mode). The delivered bytes are recorded.
max_body = -(-8 * 1024 * 1024 // 3) * 4 + 1024 * 1024
chunk = b'x' * (1024 * 1024)
head = (f'POST /private/v1/supplied-scan HTTP/1.1\r\nHost: {host}:{port}\r\n'
        f'x-axon-private-adapter-secret: {SECRET}\r\ncontent-type: application/json\r\n'
        f'Transfer-Encoding: chunked\r\n\r\n').encode()
sock = socket.create_connection((host, port), timeout=30)
sock.sendall(head)
body_delivered = 0
frames = 0
while body_delivered <= max_body:
    frame = b'%x\r\n' % len(chunk) + chunk + b'\r\n'
    sock.sendall(frame)
    body_delivered += len(chunk)
    frames += 1
assert max_body < body_delivered <= max_body + len(chunk), (body_delivered, max_body)
data = b''
sock.settimeout(30)
while True:
    try:
        piece = sock.recv(65536)
    except socket.timeout:
        break
    if not piece:
        break
    data += piece
sock.close()
status = int(data.split(b' ', 2)[1]) if data.startswith(b'HTTP/') else None
(proof / 'chunked-over-limit.manifest.json').write_text(json.dumps({
    'max_body_bytes': max_body, 'frames_sent': frames, 'body_bytes_delivered': body_delivered,
    'stopped_at_crossing_frame': True, 'status': status}, indent=2))
assert status == 413 and b'body_too_large' in data, (status, data[:300])
(proof / 'chunked-over-limit.response.txt').write_bytes(data)
after_chunked = metrics()
assert after_chunked['admitted'] == 3, after_chunked
print(f'chunked over-limit: 413 body_too_large; admitted={after_chunked["admitted"]}')

# Hostile metadata inside the wire cap. Each is refused with its typed code, admission stays put,
# and the next valid scan runs, which shows the permit was released.
admitted_now = after_chunked['admitted']
pre = after_chunked['refused_pre_admission']
meta_refusals = [
    ('oversized-task-metadata', 413, 'task_metadata_too_large'),
    ('malformed-task-metadata', 400, 'invalid_task_json'),
    ('oversized-object-list', 413, 'supplied_limit_exceeded'),
    ('unknown-nested-key', 400, 'invalid_supplied_envelope'),
]
for name, want_status, want_code in meta_refusals:
    status, body = call(name, 'POST', ROUTE, data=(proof / f'envelopes/{name}.json').read_text())
    expect(name, status, body, want_status, want_code)
    pre += 1
    now = metrics()
    assert now['admitted'] == admitted_now and now['refused_pre_admission'] == pre, (name, now)
    print(f'{name}: {status} {want_code}; admitted={now["admitted"]}')
status, body = call('next-valid-after-metadata', 'POST', ROUTE,
                    data=(proof / 'envelopes/authorized.json').read_text())
assert status == 200, (status, body[:300])
admitted_now += 1
now = metrics()
assert now['admitted'] == admitted_now and now['refused_pre_admission'] == pre, now
print(f'next valid scan after metadata refusals: 200; admitted={now["admitted"]}')

# Denied and corrupt attempts. Each refusal must leave admitted unchanged.
refusals = [
    ('missing-object', 422, 'supplied_binding_mismatch'),
    ('extra-object', 422, 'supplied_binding_mismatch'),
    ('wrong-sha', 422, 'supplied_binding_mismatch'),
    ('corrupt-byte', 422, 'supplied_binding_mismatch'),
    ('late-corruption', 422, 'supplied_binding_mismatch'),
    ('wrong-snapshot', 409, 'supplied_snapshot_mismatch'),
    ('missing-snapshot', 400, 'invalid_supplied_envelope'),
    ('flow-bearer-field', 400, 'invalid_supplied_envelope'),
    ('contract-v2', 400, 'unsupported_contract_version'),
    ('declared-oversize', 413, 'supplied_limit_exceeded'),
]
for name, want_status, want_code in refusals:
    status, body = call(name, 'POST', ROUTE, data=(proof / f'envelopes/{name}.json').read_text())
    expect(name, status, body, want_status, want_code)
    pre += 1
    now = metrics()
    assert now['admitted'] == admitted_now, (name, now)
    assert now['refused_pre_admission'] == pre, (name, now)
    print(f'{name}: {status} {want_code}; admitted={now["admitted"]}')

final = metrics()
assert final['admitted'] == admitted_now, final
assert final['refused_unauthorized'] == 3, final
assert final['refused_busy'] == 1, final
assert final['refused_pre_admission'] == pre, final
(proof / 'cases.json').write_text(json.dumps(log, indent=2))
print(f'final metrics: {json.dumps(final)}')
PY
if grep -q "TABLES" "$proof/wrangler.log"; then echo "error: TABLES binding appeared in wrangler log" >&2; exit 1; fi
echo "private proof: PASS (receipts in $proof)"
