// Deterministic, synthetic test harness: virtual clock, in-memory DynamoDB semantics with fault
// injection, and a fake S3 built from the pinned fixture. Nothing here touches a network.
import { createHash } from 'node:crypto';
import assert from 'node:assert/strict';
import { encodeKeyPath, StorageError } from '../broker/lib/aws.mjs';
import { createBroker } from '../broker/lib/broker-core.mjs';
import { createStaging } from '../broker/lib/staging-core.mjs';
import { createState } from '../broker/lib/state.mjs';
import { memoryStore } from '../broker/lib/ddb.mjs';
import { inventorySha256 } from '../broker/lib/inventory.mjs';
import { loadFixture } from '../fixture.mjs';

export const fixture = loadFixture();
export const operatorKey = 'k'.repeat(43);
export const T0 = 1_800_000_000_000;
const inventory = fixture.objects.map(({ path, sizeBytes, etag }) => ({ path, sizeBytes, etag }));
export const config = {
  fullName: 'axon_staging.analytics.orders',
  tableId: 'tbl-axon-staging-orders-148',
  tableRoot: 's3://bucket/orders',
  prefix: 'orders/',
  versions: [6, 7],
  grantMs: 60_000,
  armedGrantMs: 4_500,
  maxGenerations: 4,
  listPageSize: 2,
  authority: 'mock_broker',
  inventory,
  inventorySha256: inventorySha256(inventory),
  removedKey: fixture.removedKey,
  operatorKeySha256: createHash('sha256').update(operatorKey).digest('hex'),
};
export const dataKeys = fixture.objects.filter(
  (o) => !o.path.startsWith('_delta_log/') && o.path !== fixture.removedKey,
);

// failNext(n) makes the next n storage attempts fail without a response. Like the real client,
// each request gets at most three attempts, and every failed attempt is traced as unknown.
export function fakeS3(objects) {
  const byKey = new Map(objects.map((o) => ['orders/' + o.path, o]));
  // An object outside the fixture proves the broker allowlist, not storage, rejects it.
  byKey.set('another-project/private.parquet', { bytes: Buffer.from('secret'), etag: '"x"' });
  let failures = 0;
  const calls = [];
  const reach = (trace, method, path) => {
    for (let attempt = 1; attempt <= 3; attempt++) {
      calls.push({ method, path });
      if (failures === 0) return;
      failures--;
      trace.push({ method, encodedPath: path, status: null, bodyBytes: null, error: 'network' });
    }
    throw new StorageError(null);
  };
  return {
    calls,
    failNext: (n) => (failures = n),
    async list(trace, prefix, pageSize) {
      const keys = [...byKey.keys()].filter((k) => k.startsWith(prefix)).sort();
      for (let page = 0; page < Math.max(1, Math.ceil(keys.length / pageSize)); page++) {
        reach(trace, 'GET', '/');
        trace.push({ method: 'GET', encodedPath: '/', status: 200, bodyBytes: 100 });
      }
      return keys.map((key) => ({
        key,
        sizeBytes: byKey.get(key).bytes.length,
        etag: byKey.get(key).etag,
      }));
    },
    async head(trace, key) {
      reach(trace, 'HEAD', encodeKeyPath(key));
      const o = byKey.get(key);
      trace.push({ method: 'HEAD', encodedPath: encodeKeyPath(key), status: 200, bodyBytes: 0 });
      return { sizeBytes: o.bytes.length, etag: o.etag };
    },
    async range(trace, key, start, end) {
      reach(trace, 'GET', encodeKeyPath(key));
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

export function harness({ faults, hooks, deploymentId = 'dpl_test', store: given } = {}) {
  let clock = T0;
  const now = () => clock;
  // A wait completes after work already in flight (all in-memory, microtask-only) has settled,
  // as a multi-second real wait would; only then does virtual time advance.
  const sleep = (ms) =>
    new Promise((resolve) =>
      setImmediate(() => {
        clock += ms;
        resolve();
      }),
    );
  const store = given ?? memoryStore({ faults, hooks });
  const state = createState({ store, config, deploymentId, now, sleep });
  const s3 = fakeS3(fixture.objects);
  const broker = createBroker({ config, s3, state, now, sleep });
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
    assert.match(res.headers['set-cookie'], /HttpOnly; Secure; SameSite=Strict/);
    return res.headers['set-cookie'].split(';')[0];
  }
  const control = (cookie, body) =>
    s('POST', '/v1/staging-test/control', { cookie, operator: operatorKey, body });
  const plan = (cookie, requestId, snapshotVersion, fullName = config.fullName) =>
    b('POST', '/v1/catalog/read-access-plan', {
      cookie,
      requestId,
      body: { fullName, snapshotVersion },
    });
  const range = (cookie, requestId, grantId, path, start, end) =>
    b('GET', `/object-grants/${grantId}/range?` + new URLSearchParams({ path, start, end }), {
      cookie,
      requestId,
    });
  const head = (cookie, requestId, grantId, path) =>
    b('POST', `/object-grants/${grantId}/head`, { cookie, requestId, body: { path } });
  const list = (cookie, requestId, grantId, prefix = '_delta_log/') =>
    b('POST', `/object-grants/${grantId}/list`, { cookie, requestId, body: { prefix } });
  return {
    store,
    state,
    s3,
    b,
    s,
    login,
    control,
    plan,
    range,
    head,
    list,
    now,
    advance: (ms) => (clock += ms),
  };
}

export const sessionIdOf = (cookie) =>
  createHash('sha256').update(cookie.split('=')[1]).digest('hex');
