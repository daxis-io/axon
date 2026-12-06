// node --test infra/staging/private-editor/test/
import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { signRequest, encodeKeyPath } from '../broker/lib/aws.mjs';
import { createBroker } from '../broker/lib/broker-core.mjs';
import { createStaging } from '../broker/lib/staging-core.mjs';
import { memoryState } from '../broker/lib/state.mjs';
import { loadFixture } from '../fixture.mjs';

// #178's evidence contract at its pinned handoff, loaded verbatim rather than copied.
const RUNNER = '8bd7b122c06b6465a3d6d5563cefb107aeb72426';
const contractDir = mkdtempSync(join(tmpdir(), 'axon-staging-contract-'));
writeFileSync(
  join(contractDir, 'staging-evidence.mjs'),
  execFileSync('git', ['show', RUNNER + ':apps/axon-web/tests/private-delta/staging-evidence.mjs']),
);
const { verifyRenewal, phaseEvidence } = await import(
  pathToFileURL(join(contractDir, 'staging-evidence.mjs')).href
);

const fixture = loadFixture();
const operatorKey = 'k'.repeat(43);
const config = {
  fullName: 'axon_staging.analytics.orders',
  tableId: 'tbl-axon-staging-orders',
  tableRoot: 's3://bucket/orders',
  prefix: 'orders/',
  versions: [6, 7],
  grantMs: 60_000,
  armedGrantMs: 4_500,
  maxGenerations: 4,
  listPageSize: 2,
  authority: 'mock_broker',
  inventory: fixture.objects.map(({ path, sizeBytes, etag }) => ({ path, sizeBytes, etag })),
  removedKey: fixture.removedKey,
  operatorKeySha256: createHash('sha256').update(operatorKey).digest('hex'),
};

function fakeS3(objects) {
  const byKey = new Map(objects.map((o) => ['orders/' + o.path, o]));
  // An object outside the fixture proves the broker allowlist, not storage, rejects it.
  byKey.set('another-project/private.parquet', { bytes: Buffer.from('secret'), etag: '"x"' });
  return {
    async list(trace, prefix, pageSize) {
      const keys = [...byKey.keys()].filter((k) => k.startsWith(prefix)).sort();
      for (let i = 0; i < keys.length || i === 0; i += pageSize)
        trace.push({ method: 'GET', encodedPath: '/', status: 200, bodyBytes: 100 });
      return keys.map((key) => ({
        key,
        sizeBytes: byKey.get(key).bytes.length,
        etag: byKey.get(key).etag,
      }));
    },
    async head(trace, key) {
      const o = byKey.get(key);
      trace.push({
        method: 'HEAD',
        encodedPath: encodeKeyPath(key),
        status: o ? 200 : 404,
        bodyBytes: 0,
      });
      return { sizeBytes: o.bytes.length, etag: o.etag };
    },
    async range(trace, key, start, end) {
      const o = byKey.get(key);
      const bytes = o.bytes.subarray(start, Math.min(end, o.bytes.length));
      trace.push({
        method: 'GET',
        encodedPath: encodeKeyPath(key),
        status: 206,
        bodyBytes: bytes.length,
      });
      return {
        status: 206,
        bytes,
        contentRange: `bytes ${start}-${start + bytes.length - 1}/${o.bytes.length}`,
        etag: o.etag,
      };
    },
  };
}

function harness() {
  let clock = 1_800_000_000_000;
  const now = () => clock;
  const state = memoryState({ now });
  const sleep = async (ms) => {
    clock += ms;
  };
  const broker = createBroker({ config, s3: fakeS3(fixture.objects), state, now, sleep });
  const staging = createStaging({ config, state, now, health: async () => ({ ok: true }) });
  const call =
    (core) =>
    async (method, path, { cookie, requestId, body, operator } = {}) => {
      const headers = {};
      if (cookie) headers.cookie = cookie;
      if (requestId) headers['x-daxis-request-id'] = requestId;
      if (operator) headers['x-axon-staging-operator'] = operator;
      const raw = body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(body));
      const res = await core({
        method,
        url: new URL(path, 'https://staging.test'),
        headers,
        body: raw,
      });
      const isJson = res.headers['content-type'] === 'application/json';
      return { ...res, json: isJson ? JSON.parse(res.body) : undefined };
    };
  const b = call(broker);
  const s = call(staging);
  async function login(scope = 'table') {
    const res = await s('POST', '/v1/staging-test/session', {
      operator: operatorKey,
      body: { scope },
    });
    assert.equal(res.status, 201);
    const cookie = res.headers['set-cookie'].split(';')[0];
    assert.match(res.headers['set-cookie'], /HttpOnly; Secure; SameSite=Strict/);
    return cookie;
  }
  return { b, s, login, advance: (ms) => (clock += ms), state };
}

const plan = (b, cookie, requestId, snapshotVersion, fullName = config.fullName) =>
  b('POST', '/v1/catalog/read-access-plan', {
    cookie,
    requestId,
    body: { fullName, snapshotVersion },
  });
const objectPath = (grantId, action) => `/object-grants/${grantId}/${action}`;
const range = (b, cookie, requestId, grantId, path, start, end) =>
  b(
    'GET',
    objectPath(grantId, 'range') + '?' + new URLSearchParams({ path, start, end }).toString(),
    { cookie, requestId },
  );
const dataKeys = fixture.objects.filter(
  (o) => !o.path.startsWith('_delta_log/') && o.path !== fixture.removedKey,
);

test('SigV4 matches the AWS S3 GET-object example signature', () => {
  const signed = signRequest({
    method: 'GET',
    host: 'examplebucket.s3.amazonaws.com',
    path: '/test.txt',
    headers: { range: 'bytes=0-9' },
    service: 's3',
    region: 'us-east-1',
    credentials: {
      accessKeyId: 'AKIAIOSFODNN7EXAMPLE',
      secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
    },
    now: new Date('2013-05-24T00:00:00Z'),
  });
  assert.equal(
    signed.signature,
    'f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41',
  );
});

test('literal percent keys are sent as %25 once', () => {
  assert.equal(
    encodeKeyPath('orders/test%file%prefix-a.parquet'),
    '/orders/test%25file%25prefix-a.parquet',
  );
});

test('broker rejects requests without a project session', async () => {
  const { b } = harness();
  const res = await plan(b, undefined, 'x', 7);
  assert.equal(res.status, 401);
  assert.equal((await plan(b, 'private_session=' + 'a'.repeat(43), 'x', 7)).status, 401);
});

test('snapshot scope, pin, name and execution binding are enforced server-side', async () => {
  const { b, login } = harness();
  const cookie = await login('snapshot');
  const ok = await plan(b, cookie, 'scope-control', 6);
  assert.equal(ok.status, 200);
  assert.equal(ok.headers['x-axon-snapshot-version'], '6');
  assert.equal(ok.json.policyAuthority.authority, 'mock_broker');
  const head = (path, requestId = 'scope-control') =>
    b('POST', objectPath(ok.json.grantId, 'head'), { cookie, requestId, body: { path } });
  for (const path of [
    '_delta_log/00000000000000000007.json',
    fixture.removedKey,
    '../another-project/private.parquet',
  ])
    assert.equal((await head(path)).status, 403, path);
  assert.equal((await head('_delta_log/00000000000000000006.json')).status, 200);
  assert.equal((await plan(b, cookie, 'scope-control', 7)).status, 403);
  assert.equal((await plan(b, cookie, 'scope-control', 6, 'other.project.orders')).status, 403);
  assert.equal((await plan(b, cookie, 'other', 5)).status, 403);
  assert.equal(
    (await head('_delta_log/00000000000000000006.json', 'another-execution')).status,
    403,
  );
  // A different session cannot use this grant even with the same execution ID.
  const other = await login('table');
  assert.equal(
    (
      await b('POST', objectPath(ok.json.grantId, 'head'), {
        cookie: other,
        requestId: 'scope-control',
        body: { path: '_delta_log/00000000000000000006.json' },
      })
    ).status,
    403,
  );
});

test('table scope lists v6-v8 with checkpoint and sidecar and reads later commits', async () => {
  const { b, login } = harness();
  const cookie = await login('table');
  const { json: grant } = await plan(b, cookie, 'table-scope-control', 6);
  const listed = await b('POST', objectPath(grant.grantId, 'list'), {
    cookie,
    requestId: 'table-scope-control',
    body: { prefix: '_delta_log/' },
  });
  assert.equal(listed.status, 200);
  const paths = listed.json.objects.map((o) => o.path);
  assert(paths.some((p) => p.startsWith('_delta_log/00000000000000000005.checkpoint.')));
  assert(paths.some((p) => p.startsWith('_delta_log/_sidecars/')));
  for (const [version, sha256] of [
    [7, 'd37f36419c4fe4ea41d1eeb5c563856694cdec476dbdf32fc1cfbbed64747cc5'],
    [8, 'd3589581bb6fb75ec68bba7967e870596bcaa40fbc53590549088a986f6049ba'],
  ]) {
    const path = '_delta_log/' + String(version).padStart(20, '0') + '.json';
    const entry = listed.json.objects.find((o) => o.path === path);
    const read = await range(
      b,
      cookie,
      'table-scope-control',
      grant.grantId,
      path,
      0,
      entry.sizeBytes,
    );
    assert.equal(read.status, 206);
    assert.equal(createHash('sha256').update(read.body).digest('hex'), sha256);
  }
  assert.equal(
    (
      await b('POST', objectPath(grant.grantId, 'list'), {
        cookie,
        requestId: 'table-scope-control',
        body: { prefix: '' },
      })
    ).status,
    400,
  );
});

async function armedRun(h, phase) {
  const { b, s, login } = h;
  const cookie = await login('table');
  const control = (body) =>
    s('POST', '/v1/staging-test/control', { cookie, operator: operatorKey, body });
  assert.equal((await control({ action: 'arm', phase })).status, 200);
  const requestId = randomUUID();
  const first = await plan(b, cookie, requestId, 7);
  assert.equal(first.status, 200);
  const [a, c] = dataKeys;
  assert.equal(
    (await range(b, cookie, requestId, first.json.grantId, a.path, 0, a.sizeBytes)).status,
    206,
  );
  const expired = await range(b, cookie, requestId, first.json.grantId, c.path, 0, c.sizeBytes);
  assert.equal(expired.status, 403);
  assert.equal(expired.json.code, 'grant_expired');
  const renewal = await plan(b, cookie, requestId, 7);
  if (phase === 'approved') {
    assert.equal(renewal.status, 200);
    const retry = await range(b, cookie, requestId, renewal.json.grantId, c.path, 0, c.sizeBytes);
    assert.equal(retry.status, 206);
  } else {
    assert.equal(renewal.status, 403);
  }
  const collected = await control({ action: 'collect', requestIds: [requestId] });
  assert.equal(collected.status, 200);
  return { requestId, cookie, control, collected: collected.json };
}

for (const phase of ['approved', 'denied'])
  test(`armed ${phase} renewal satisfies #178's verifyRenewal and phaseEvidence`, async () => {
    const h = harness();
    const { requestId, collected, cookie } = await armedRun(h, phase);
    verifyRenewal(collected.operations, phase);
    const layers = phaseEvidence({ phase, requestIds: [requestId] }, collected);
    assert.equal(layers.cdn, null);
    assert.equal(layers.broker.requests, collected.operations.length);
    assert(collected.operations.every((o) => o.snapshotVersion === 7 && !('grantId' in o)));
    assert(!JSON.stringify(collected).includes(cookie.split('=')[1]));
    // The arm was one-shot: the next Run is ordinary and renews normally.
    const next = randomUUID();
    const p = await plan(h.b, cookie, next, 7);
    assert.equal(p.json.expiresAtEpochMs - 1_800_000_000_000 > 50_000, true);
  });

test('an unused arm lapses and controls require operator and the session', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const control = (body, extra = {}) =>
    h.s('POST', '/v1/staging-test/control', { cookie, operator: operatorKey, body, ...extra });
  assert.equal(
    (await control({ action: 'arm', phase: 'denied' }, { operator: 'x'.repeat(43) })).status,
    401,
  );
  assert.equal(
    (await control({ action: 'arm', phase: 'denied' }, { cookie: undefined })).status,
    401,
  );
  assert.equal(
    (await h.s('POST', '/v1/staging-test/session', { operator: undefined, body: {} })).status,
    401,
  );
  assert.equal((await control({ action: 'arm', phase: 'denied' })).status, 200);
  h.advance(181_000);
  const id = randomUUID();
  const p = await plan(h.b, cookie, id, 7);
  assert.equal(p.json.expiresAtEpochMs - (1_800_000_000_000 + 181_000), 60_000);
  // Another session's collect cannot see this execution.
  const other = await h.login('table');
  const foreign = await h.s('POST', '/v1/staging-test/control', {
    cookie: other,
    operator: operatorKey,
    body: { action: 'collect', requestIds: [id] },
  });
  assert.deepEqual(foreign.json.requestIds, []);
  assert.equal(foreign.json.operations.length, 0);
});

test('session store never holds the bearer token', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const token = cookie.split('=')[1];
  assert(
    ![...h.state.items.entries()].some(
      ([k, v]) => k.includes(token) || JSON.stringify(v).includes(token),
    ),
  );
});
