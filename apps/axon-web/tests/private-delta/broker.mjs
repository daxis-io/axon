import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { once } from 'node:events';
import assert from 'node:assert/strict';
export const fullName = 'project.analytics.orders';
// `authority` is the policy authority the local fixture asserts. `daxis` is the first-party opt-in.
export async function privateFixture({ scale = false, authority = 'mock_broker' } = {}) {
  const args = ['run', '--python', '3.11', 'tests/private-delta/minio.py'];
  if (scale) args.push('--scale');
  const child = spawn('uv', args, {
    stdio: ['pipe', 'pipe', 'inherit'],
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
  });
  const exited = once(child, 'exit');
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const first = await lines.next();
  if (first.done) throw new Error('MinIO fixture could not start.');
  const storage = JSON.parse(first.value);
  async function store(op, path, params = {}) {
    child.stdin.write(JSON.stringify({ op, path, ...params }) + '\n');
    const line = await lines.next();
    if (line.done) throw new Error('MinIO fixture stopped.');
    const result = JSON.parse(line.value);
    if (result.error) throw new Error('MinIO operation failed: ' + result.error);
    return result;
  }
  return {
    ...createPrivateBroker({ store, authority }),
    storage,
    async close() {
      child.stdin.end();
      const [code] = await exited;
      assert.equal(code, 0);
    },
  };
}

export function createPrivateBroker({ store, authority }) {
  const session = randomUUID();
  const grants = new Map();
  const seen = new Map();
  const records = [];
  const control = {
    revoked: false,
    phase: 'connect',
    scope: 'snapshot',
    session,
    records,
    assertRedacted(receipt) {
      for (const token of [session, ...grants.keys()]) assert(!receipt.includes(token));
    },
  };
  async function handle(req, res, next) {
    const url = new URL(req.url, 'https://127.0.0.1');
    const isPlan = url.pathname === '/v1/catalog/read-access-plan';
    const isObject = url.pathname.startsWith('/object-grants/');
    if (!isPlan && !isObject) return next();
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const request = Buffer.concat(chunks);
    const body = request.length ? JSON.parse(request.toString()) : {};
    const action = isPlan ? 'plan' : url.pathname.split('/').pop();
    const path = body.path ?? url.searchParams.get('path');
    const { phase } = control;
    const id = req.headers['x-daxis-request-id'];
    let grant, generation, storageRequests, scope, listedCommits;
    let storageCalls = 0;
    function reply(status, data, headers = {}) {
      const bytes = Buffer.isBuffer(data) ? data : Buffer.from(JSON.stringify(data));
      records.push({
        phase,
        action,
        status,
        requestId: id,
        ...(data?.code === 'grant_expired' && { code: 'grant_expired' }),
        generation,
        grantNumber: grant?.number,
        issuedAtEpochMs: grant?.issuedAtEpochMs,
        expiresAtEpochMs: grant?.expiresAtEpochMs,
        revokedAtEpochMs: grant?.revokedAtEpochMs,
        scope,
        listedCommits,
        path,
        storageCalls,
        storageRequests,
        snapshotVersion: seen.get(id)?.version,
        requestBytes: request.length,
        bodyBytes: bytes.length,
        ...(action === 'range'
          ? {
              start: Number(url.searchParams.get('start')),
              end: Number(url.searchParams.get('end')),
            }
          : {}),
      });
      res.writeHead(status, {
        'content-type': 'application/json',
        'cache-control': 'no-store',
        ...headers,
      });
      res.end(bytes);
    }
    if (req.headers.cookie !== 'private_session=' + session)
      return reply(401, { code: 'session_required' });
    // A revoked fixture refuses every new plan and every grant route, as a withdrawn grant would.
    if (control.revoked) return reply(403, { code: isPlan ? 'blocked' : 'grant_expired' });

    if (isPlan) {
      if (body.fullName !== fullName || !id) return reply(403, { code: 'blocked' });
      const renewal = seen.get(id);
      const version = body.snapshotVersion;
      if ((version !== 6 && version !== 7) || (renewal && renewal.version !== version))
        return reply(403, { code: 'blocked' });
      scope = renewal?.scope ?? control.scope;
      generation = renewal ? 2 : 1;
      if (renewal && (phase === 'denied' || renewal.revokedAtEpochMs !== undefined)) {
        grant = renewal;
        return reply(403, { code: 'blocked' });
      }
      const grantId = randomUUID();
      const issuedAtEpochMs = Date.now();
      const expiresAtEpochMs =
        issuedAtEpochMs + (!renewal && ['approved', 'denied'].includes(phase) ? 4500 : 60000);
      grant = {
        number: grants.size + 1,
        id,
        version,
        scope,
        generation,
        issuedPhase: phase,
        issuedAtEpochMs,
        expiresAtEpochMs,
        started: false,
      };
      grants.set(grantId, grant);
      seen.set(id, grant);
      return reply(
        200,
        {
          plan_type: 'brokered_delta',
          fullName,
          tableId: 'tbl-orders',
          tableRoot: 's3://axon-private-project/orders',
          grantId,
          expiresAtEpochMs,
          deltaAccessMode: 'delta_log',
          // The first-party proxy path never reads storage directly, so it asserts the conservative value.
          policyAuthority: {
            authority,
            directExternalEngineRead: authority === 'daxis' ? 'not_confirmed' : 'confirmed',
          },
          objectAccess: {
            list: true,
            head: true,
            get: true,
            rangeGet: true,
            batchSign: false,
            proxyRange: true,
          },
        },
        { 'x-axon-snapshot-version': String(version) },
      );
    }
    grant = grants.get(url.pathname.split('/')[2]);
    if (!grant || grant.id !== id) return reply(403, { code: 'blocked' });
    generation = grant.generation;
    scope = grant.scope;
    // The client has received this exact grant. Withdraw it before serving its first object request.
    if (
      phase === 'revoke-on-first-object' &&
      grant.issuedPhase === phase &&
      grant.revokedAtEpochMs === undefined
    ) {
      const now = Date.now();
      assert(now < grant.expiresAtEpochMs, 'the grant expired before revocation');
      grant.revokedAtEpochMs = now;
    }
    if (grant.revokedAtEpochMs !== undefined) return reply(403, { code: 'grant_expired' });
    const dataRange = action === 'range' && path && !path.startsWith('_delta_log/');
    if (dataRange && grant.started && generation === 1 && ['approved', 'denied'].includes(phase)) {
      await new Promise((resolve) =>
        setTimeout(resolve, Math.max(0, grant.expiresAtEpochMs - Date.now() + 5)),
      );
    }
    if (Date.now() >= grant.expiresAtEpochMs) return reply(403, { code: 'grant_expired' });
    if ((action === 'list' && body.prefix === '_delta_log/') || action === 'head') {
      storageCalls++;
      const result = await store(action, action === 'list' ? body.prefix : path, {
        scope,
        version: grant.version,
      });
      if (result.denied) return reply(403, { code: 'blocked' });
      storageRequests = result.storageRequests;
      delete result.storageRequests;
      if (action === 'list')
        listedCommits = result.objects.flatMap(({ path }) => {
          const commit = /^_delta_log\/(\d{20})\.json$/.exec(path);
          return commit ? [Number(commit[1])] : [];
        });
      return reply(200, result);
    }
    if (action !== 'range') return reply(400, { code: 'invalid_request' });
    const start = Number(url.searchParams.get('start')),
      end = Number(url.searchParams.get('end'));
    storageCalls++;
    const result = await store('range', path, { start, end, scope, version: grant.version });
    if (result.denied) return reply(403, { code: 'blocked' });
    storageRequests = result.storageRequests;
    if (dataRange) grant.started = true;
    return reply(206, Buffer.from(result.bytes, 'base64'), {
      'content-type': 'application/octet-stream',
      'content-range': result.range,
      etag: result.etag,
    });
  }
  return { control, handle };
}

export function verifyRevokedRun(records, requestId) {
  assert(requestId, 'expected a request ID from the Run worker');
  const run = records.filter((record) => record.requestId === requestId);
  assert.deepEqual(
    run.map(({ action, status, generation }) => [action, status, generation]),
    [
      ['plan', 200, 1],
      ['list', 403, 1],
      ['plan', 403, 2],
    ],
    'Run must mint a fresh grant before its first object request and denied renewal',
  );
  const [mint, firstObject, renewal] = run;
  assert.equal(mint.phase, 'revoke-on-first-object');
  assert(run.every((record) => record.phase === mint.phase && record.snapshotVersion === 7));
  assert(Number.isSafeInteger(mint.grantNumber));
  assert.equal(firstObject.grantNumber, mint.grantNumber);
  assert.equal(renewal.grantNumber, mint.grantNumber);
  assert.equal(mint.revokedAtEpochMs, undefined);
  assert.equal(firstObject.code, 'grant_expired');
  assert(firstObject.revokedAtEpochMs >= mint.issuedAtEpochMs);
  assert(firstObject.revokedAtEpochMs < mint.expiresAtEpochMs);
  assert.equal(renewal.revokedAtEpochMs, firstObject.revokedAtEpochMs);
  const upstreamStorageRequests = run.reduce((sum, record) => sum + record.storageCalls, 0);
  assert.equal(upstreamStorageRequests, 0);
  return {
    grantNumber: mint.grantNumber,
    mintPhase: mint.phase,
    millisecondsUntilExpiryAtRevocation: mint.expiresAtEpochMs - firstObject.revokedAtEpochMs,
    firstObjectStatus: firstObject.status,
    renewalStatus: renewal.status,
    upstreamStorageRequests,
  };
}
