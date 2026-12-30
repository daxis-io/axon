import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import basicSsl from '@vitejs/plugin-basic-ssl';
import { chromium } from '@playwright/test';
import { tableFromIPC } from '@uwdata/flechette';
import { createServer } from 'vite';
import { facadeAssets } from '../../scripts/facade-assets.ts';
import { FACADE_GLUE, FACADE_MODULE } from '../../src/services/facade-assets.ts';

const port = 4179;
const origin = 'https://127.0.0.1:' + port;
const fullName = 'preview.analytics.snappy';
const version = 0;
const files = new Map(
  ['_delta_log/00000000000000000000.json', 'part-00000.snappy.parquet'].map((path) => {
    const bytes = readFileSync(
      new URL('../../../../poc/upstream-wasm-fork-stack/fixtures/snappy/' + path, import.meta.url),
    );
    return [
      path,
      {
        bytes,
        etag: '"' + createHash('sha256').update(bytes).digest('hex') + '"',
      },
    ];
  }),
);
const sql = 'SELECT category, SUM(value) AS total FROM fixture GROUP BY category ORDER BY category';

test('Turntable preview reads through the reviewed worker and publishes no IPC on withdrawal', async (t) => {
  process.env.VITE_AXON_TURNTABLE_PREVIEW_ORIGIN = origin;
  t.after(() => delete process.env.VITE_AXON_TURNTABLE_PREVIEW_ORIGIN);
  const grants = new Map();
  const seen = [];
  let planRequests = 0;
  let assetRequests = 0;
  // Hold the grant until both static requests arrive. Hold the JS response
  // until the admitted listing arrives. Neither barrier can pass serially.
  const glueRequested = Promise.withResolvers();
  const moduleRequested = Promise.withResolvers();
  const listingRequested = Promise.withResolvers();
  function reply(res, status, value, headers = {}) {
    res.writeHead(status, {
      'content-type': 'application/json',
      'cache-control': 'no-store',
      ...headers,
    });
    res.end(Buffer.isBuffer(value) ? value : JSON.stringify(value));
  }
  async function handle(req, res, next) {
    const url = new URL(req.url, origin);
    if (url.pathname === FACADE_MODULE || url.pathname === FACADE_GLUE) assetRequests++;
    if (url.pathname === FACADE_MODULE) moduleRequested.resolve();
    if (url.pathname === FACADE_GLUE) {
      glueRequested.resolve();
      await listingRequested.promise;
      return next();
    }
    if (url.pathname === '/preview') {
      res.writeHead(200, { 'content-type': 'text/html' });
      res.end('<!doctype html><title>Turntable preview fixture</title>');
      return;
    }
    const isPlan = url.pathname === '/v1/catalog/read-access-plan';
    const route = /^\/object-grants\/([\w-]+)\/(list|head|range)$/.exec(url.pathname);
    if (!isPlan && !route) return next();
    if (isPlan) planRequests++;
    assert.equal(req.headers['sec-fetch-site'], 'same-origin');
    assert.equal(req.headers['sec-fetch-mode'], 'same-origin');
    assert.equal(req.headers.cookie, 'preview_session=fixture');
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : {};
    const requestId = req.headers['x-daxis-request-id'];
    if (isPlan) {
      assert.equal(req.method, 'POST');
      assert.deepEqual(body, { fullName, snapshotVersion: version });
      assert.ok(requestId);
      const renewal = seen.some((r) => r.action === 'plan' && r.requestId === requestId);
      seen.push({ action: 'plan', requestId, ...body });
      if (requestId === 'approved') {
        await Promise.all([moduleRequested.promise, glueRequested.promise]);
        assert.ok(!seen.some((r) => r.action !== 'plan'));
      }
      if (requestId === 'refused') return reply(res, 403, { code: 'blocked' });
      if (renewal && requestId === 'withdrawn') return reply(res, 403, { code: 'blocked' });
      const grantId = randomUUID();
      grants.set(grantId, { requestId, fullName, version });
      return reply(
        res,
        200,
        {
          plan_type: 'brokered_delta',
          fullName,
          tableId: 'snappy-0',
          tableRoot: 's3://fixture/path',
          grantId,
          expiresAtEpochMs: Date.now() + 60_000,
          deltaAccessMode: 'delta_log',
          policyAuthority: { authority: 'turntable', directExternalEngineRead: 'not_confirmed' },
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
    const [, grantId, action] = route;
    assert.deepEqual(grants.get(grantId), { requestId, fullName, version });
    const path = body.path ?? url.searchParams.get('path');
    const metadata = ([key, file]) => ({
      path: key,
      etag: file.etag,
      sizeBytes: file.bytes.length,
    });
    if (action === 'list') {
      assert.equal(req.method, 'POST');
      assert.deepEqual(body, { prefix: '_delta_log/' });
      seen.push({ action, requestId });
      if (requestId === 'approved') listingRequested.resolve();
      return reply(res, 200, {
        objects: [...files].filter(([key]) => key.startsWith(body.prefix)).map(metadata),
      });
    }
    const file = files.get(path);
    assert.ok(file, 'object is in the pinned snapshot');
    if (action === 'head') {
      assert.equal(req.method, 'POST');
      seen.push({ action, requestId, path });
      return reply(res, 200, metadata([path, file]));
    }
    assert.equal(req.method, 'GET');
    const start = Number(url.searchParams.get('start'));
    const end = Number(url.searchParams.get('end'));
    assert.ok(Number.isSafeInteger(start) && Number.isSafeInteger(end));
    assert.ok(start >= 0 && end > start && end <= file.bytes.length);
    seen.push({ action, requestId, path, start, end });
    const data = !path.startsWith('_delta_log/');
    if (data && requestId === 'withdrawn') return reply(res, 403, { code: 'grant_expired' });
    if (data && requestId === 'blocked') return reply(res, 403, { code: 'blocked' });
    return reply(res, 206, file.bytes.subarray(start, end), {
      'content-type': 'application/octet-stream',
      'content-range': `bytes ${start}-${end - 1}/${file.bytes.length}`,
      etag: data && requestId === 'etag-drift' ? '"changed"' : file.etag,
    });
  }
  const vite = await createServer({
    configFile: false,
    plugins: [
      basicSsl(),
      {
        name: 'turntable-preview-fixture',
        configureServer: (server) => {
          server.middlewares.use((req, res, next) => void handle(req, res, next).catch(next));
        },
      },
      facadeAssets(),
    ],
    server: { host: '127.0.0.1', port, strictPort: true },
  });
  t.after(() => vite.close());
  await vite.listen();
  const browser = await chromium.launch();
  t.after(() => browser.close());
  const context = await browser.newContext({ ignoreHTTPSErrors: true });
  await context.addCookies([
    { name: 'preview_session', value: 'fixture', url: origin, httpOnly: true, secure: true },
  ]);
  const page = await context.newPage();
  await page.goto(origin + '/preview');
  async function run(requestId) {
    return page.evaluate(
      async ({ fullName, version, requestId, sql }) => {
        const { authorizeFacade } = await import('/src/services/facade-client.ts');
        let publications = 0;
        const NativeWorker = window.Worker;
        window.Worker = class extends NativeWorker {
          constructor(url, options) {
            super(url, options);
            this.addEventListener('message', ({ data }) => {
              publications += Number('bytes' in data);
            });
          }
        };
        try {
          const signal = new AbortController().signal;
          const authorized = await authorizeFacade(
            { mode: 'turntable_preview', fullName, version, requestId },
            signal,
            Date.now() + 15000,
          );
          // Extra query fields cannot replace the worker's authorized pin.
          const result = await authorized.query({ sql, maxBytes: 65536, version: 1 }, signal);
          return { ...result, bytes: Array.from(result.bytes), publications };
        } catch (error) {
          return { error: error.message, publications };
        } finally {
          window.Worker = NativeWorker;
        }
      },
      { fullName, version, requestId, sql },
    );
  }
  const approved = await run('approved');
  assert.equal(approved.error, undefined);
  assert.equal(approved.version, version);
  assert.equal(
    approved.provider,
    'deltalake_core::delta_datafusion::table_provider::next::DeltaScan',
  );
  assert.equal(approved.publications, 1);
  const table = tableFromIPC(Uint8Array.from(approved.bytes));
  assert.deepEqual(
    table.toArray().map((row) => [row.category, Number(row.total)]),
    [
      ['alpha', 7],
      ['beta', 10],
    ],
  );
  assert.ok(seen.some((r) => r.action === 'range' && r.path === 'part-00000.snappy.parquet'));

  const refusedGrant = await run('refused');
  assert.match(refusedGrant.error, /did not authorize/);
  assert.equal(refusedGrant.publications, 0);
  assert.deepEqual(
    seen.filter((r) => r.requestId === 'refused').map((r) => r.action),
    ['plan'],
  );

  for (const phase of ['etag-drift', 'withdrawn', 'blocked']) {
    const denied = await run(phase);
    assert.match(denied.error, /Private Delta read failed/);
    assert.equal(denied.publications, 0);
    assert.equal(denied.bytes, undefined);
  }
  assert.deepEqual(
    seen.filter((r) => r.action === 'plan' && r.requestId === 'withdrawn'),
    [
      { action: 'plan', requestId: 'withdrawn', fullName, snapshotVersion: version },
      { action: 'plan', requestId: 'withdrawn', fullName, snapshotVersion: version },
    ],
  );

  assert.ok(
    seen.some(
      (r) =>
        r.requestId === 'blocked' && r.action === 'range' && r.path === 'part-00000.snappy.parquet',
    ),
    'the issued grant reached a data range before being blocked',
  );
  assert.deepEqual(
    seen.filter((r) => r.action === 'plan' && r.requestId === 'blocked'),
    [{ action: 'plan', requestId: 'blocked', fullName, snapshotVersion: version }],
  );

  const priorPlanRequests = planRequests;
  const priorAssetRequests = assetRequests;
  await page.goto(origin.replace('127.0.0.1', 'localhost') + '/preview');
  const refused = await page.evaluate(
    async (open) => {
      const { default: workerUrl } = await import('/src/brokered-delta-worker.ts?worker&url');
      const worker = new Worker(workerUrl, { type: 'module' });
      try {
        return await new Promise((resolve, reject) => {
          worker.onmessage = ({ data }) => resolve(data);
          worker.onerror = () => reject(new Error('Fixture worker failed to load'));
          worker.postMessage(open);
        });
      } finally {
        worker.terminate();
      }
    },
    { mode: 'turntable_preview', fullName, version, requestId: 'foreign-origin' },
  );
  assert.match(refused.error, /did not authorize/);
  assert.equal(planRequests, priorPlanRequests);
  assert.equal(assetRequests, priorAssetRequests);
});
