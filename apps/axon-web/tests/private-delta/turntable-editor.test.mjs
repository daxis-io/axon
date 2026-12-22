import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import { resolve } from 'node:path';
import test from 'node:test';
import { chromium, expect } from '@playwright/test';
import basicSsl from '@vitejs/plugin-basic-ssl';
import { preview } from 'vite';
import { vercelPreviewMiddleware } from '../../scripts/vercel-routing.ts';
import { captureRunIpc } from './editor-flow.mjs';

const origin = process.env.AXON_TURNTABLE_EDITOR_ORIGIN ?? 'https://127.0.0.1:4189';
const port = Number(new URL(origin).port);
const alternate = 'https://localhost:' + port;
const fullName = 'preview.analytics.orders';
const dataPath = 'orders-0.parquet';
const logPath = '_delta_log/00000000000000000000.json';
const provider = 'deltalake_core::delta_datafusion::table_provider::next::DeltaScan';
const session = '__Host-tt-preview=synthetic';
const planPath = '/v1/catalog/read-access-plan';
const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
const oracle = JSON.parse(
  readFileSync(new URL('fixtures/turntable-orders/independent-oracle.json', import.meta.url)),
);

// Turntable #90's independently validated negative_paid fixture, including the v0 log shape.
const files = new Map(
  [logPath, dataPath].map((path) => {
    const bytes = readFileSync(
      new URL('fixtures/turntable-orders/' + path.split('/').at(-1), import.meta.url),
    );
    return [path, { bytes, etag: '"' + digest(bytes) + '"' }];
  }),
);

test('signed-in Turntable Preview connects and runs from the packaged editor', async (t) => {
  const packageDir = process.env.AXON_TURNTABLE_EDITOR_CANDIDATE_DIR;
  assert.ok(packageDir, 'Set AXON_TURNTABLE_EDITOR_CANDIDATE_DIR to the loopback candidate');
  const receipt = JSON.parse(readFileSync(resolve(packageDir, 'candidate.json'), 'utf8'));
  assert.equal(receipt.turntable_origin, origin);
  assert.equal(receipt.axon_commit, process.env.AXON_RUNTIME_BUILD_SOURCE_COMMIT);
  const benchmark = receipt.editor_font_policy === 'system-fallback';
  assert.equal(files.get(dataPath).bytes.length, 1374);
  assert.equal(digest(files.get(dataPath).bytes), oracle.parquet_sha256);

  const grants = new Map();
  const requests = [];
  const assetRequests = new Set();
  const fixtureErrors = [];
  let denyData = false;
  async function handle(req, res, next) {
    const url = new URL(req.url, origin);
    const host = req.headers[':authority'] ?? req.headers.host;
    if (host === new URL(origin).host && url.pathname.startsWith('/assets/')) {
      assetRequests.add(url.pathname.slice(1));
    }
    const isPlan = url.pathname === planPath;
    const route = /^\/object-grants\/([\w-]+)\/(list|head|range)$/.exec(url.pathname);
    if (!isPlan && !route) return next();

    const action = isPlan ? 'plan' : route[2];
    const requestId = req.headers['x-daxis-request-id'];
    const seen = { action, requestId };
    requests.push(seen);
    function reply(status, value, headers = {}) {
      seen.status = status;
      res.writeHead(status, {
        'content-type': 'application/json',
        'cache-control': 'no-store',
        ...headers,
      });
      res.end(Buffer.isBuffer(value) ? value : JSON.stringify(value));
    }
    assert.equal(host, new URL(origin).host);
    assert.equal(req.headers['sec-fetch-site'], 'same-origin');
    assert.equal(req.headers['sec-fetch-mode'], 'same-origin');
    assert.equal(req.headers.authorization, undefined);
    assert.match(requestId, /^[\w-]+$/);
    if (req.headers.cookie !== session) return reply(403, { code: 'sign_in_required' });
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks)) : {};
    if (isPlan) {
      assert.equal(req.method, 'POST');
      assert.deepEqual(body, { fullName, snapshotVersion: 0 });
      const grantId = randomUUID();
      grants.set(grantId, requestId);
      return reply(
        200,
        {
          plan_type: 'brokered_delta',
          fullName,
          tableId: 'd97c39b0-72c5-49b8-9f49-28fe5c9e5cee',
          tableRoot: 's3://fixture/preview-orders',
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
        { 'x-axon-snapshot-version': '0' },
      );
    }
    assert.equal(grants.get(route[1]), requestId);
    const metadata = (path, { bytes, etag }) => ({ path, etag, sizeBytes: bytes.length });
    if (action === 'list') {
      assert.equal(req.method, 'POST');
      assert.deepEqual(body, { prefix: '_delta_log/' });
      return reply(200, { objects: [metadata(logPath, files.get(logPath))] });
    }
    const path = body.path ?? url.searchParams.get('path');
    seen.path = path;
    const file = files.get(path);
    assert.ok(file, 'object belongs to the v0 fixture');
    if (action === 'head') {
      assert.equal(req.method, 'POST');
      return reply(200, metadata(path, file));
    }
    assert.equal(req.method, 'GET');
    const start = Number(url.searchParams.get('start'));
    const end = Number(url.searchParams.get('end'));
    assert.ok(Number.isSafeInteger(start) && Number.isSafeInteger(end));
    assert.ok(start >= 0 && end > start && end <= file.bytes.length);
    if (denyData && path === dataPath) return reply(403, { code: 'blocked' });
    return reply(206, file.bytes.subarray(start, end), {
      'content-type': 'application/octet-stream',
      'content-range': `bytes ${start}-${end - 1}/${file.bytes.length}`,
      etag: file.etag,
    });
  }

  async function serve(outDir) {
    return preview({
      configFile: false,
      build: { outDir },
      preview: { host: '127.0.0.1', port, strictPort: true },
      plugins: [
        basicSsl(),
        {
          name: 'turntable-editor-fixture',
          configurePreviewServer(server) {
            server.middlewares.use((req, res, next) => {
              void handle(req, res, next).catch((error) => {
                fixtureErrors.push(error);
                next(error);
              });
            });
            server.middlewares.use(
              vercelPreviewMiddleware(
                JSON.parse(readFileSync(new URL('../../../../vercel.json', import.meta.url))),
                outDir,
              ),
            );
          },
        },
      ],
    });
  }

  const browser = await chromium.launch();
  t.after(() => browser.close());
  const context = await browser.newContext({ ignoreHTTPSErrors: true, serviceWorkers: 'block' });
  const unexpectedRequests = [];
  const offOriginAttempts = [];
  let expectedOrigin = alternate;
  if (benchmark) {
    context.on('request', (request) => {
      if (new URL(request.url()).origin !== expectedOrigin) offOriginAttempts.push(request.url());
    });
  }
  const loopbackOrigins = [origin, alternate];
  await context.route('**/*', async (route) => {
    const { origin: target, pathname } = new URL(route.request().url());
    if (
      (!benchmark && target === 'https://fonts.googleapis.com' && pathname === '/css2') ||
      (loopbackOrigins.includes(target) && pathname === '/_vercel/insights/script.js')
    ) {
      await route.abort();
      return;
    }
    if (
      loopbackOrigins.includes(target) &&
      (['/', '/connect', '/index.html', planPath].includes(pathname) ||
        /^\/(assets|catalog|fixtures|object-grants)\//.test(pathname))
    ) {
      await route.continue();
    } else {
      unexpectedRequests.push(pathname);
      await route.abort();
    }
  });
  const page = await context.newPage();
  const errors = [];
  page.on('pageerror', (error) => errors.push(error.message));
  const previewLink = page.getByRole('button', { name: 'Turntable Preview', exact: true });

  async function expectHidden(base) {
    await page.goto(base + '/connect');
    await expect(page.getByRole('button', { name: 'Connect a source' })).toBeVisible();
    await expect(previewLink).toHaveCount(0);
    await page.getByRole('button', { name: 'Connect a source' }).click();
    await expect(page.getByRole('radio', { name: 'Local files' })).toBeVisible();
    await expect(page.getByRole('radio', { name: /Turntable Preview/ })).toHaveCount(0);
  }

  const defaultDir = resolve('dist');
  assert.ok(
    readdirSync(resolve(defaultDir, 'assets')).every((name) => !name.startsWith('delta-facade-')),
  );
  if (!benchmark) {
    const ordinary = await serve(defaultDir);
    try {
      await expectHidden(origin);
    } finally {
      await ordinary.close();
    }
  }

  const candidate = await serve(resolve(packageDir, 'static'));
  t.after(() => candidate.close());
  await expectHidden(alternate);
  assert.deepEqual(requests, []);
  expectedOrigin = origin;
  await page.goto(origin + '/connect');
  await previewLink.click();
  await page.getByRole('button', { name: 'Test connection' }).click();
  await expect(page.getByRole('dialog')).toContainText(/did not authorize|denied/i);
  await expect(page.getByRole('button', { name: /Discover tables/ })).toBeDisabled();
  assert.deepEqual(
    requests.map(({ action, status }) => [action, status]),
    [['plan', 403]],
  );
  assert.equal(grants.size, 0);

  await context.addCookies([
    { name: '__Host-tt-preview', value: 'synthetic', url: origin, httpOnly: true, secure: true },
  ]);
  await page.getByRole('button', { name: 'Test connection' }).click();
  await expect(page.getByRole('dialog')).toContainText('source check passed', { timeout: 30000 });
  await page.getByRole('button', { name: /Discover tables/ }).click();
  await page.getByRole('button', { name: /Connect catalog/ }).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  const saved = await page.evaluate(() =>
    JSON.parse(localStorage.getItem('axon.connect.catalogs.v1')).find(
      (catalog) => catalog.kind === 'turntable_preview',
    ),
  );
  const connected = saved.schemas[0].tables[0];
  assert.equal(connected.uri, fullName);
  assert.equal(connected.snapshot, 0);
  assert.deepEqual(
    connected.catalogMetadataJson.columns.map(({ name }) => name),
    ['order_id', 'day', 'status', 'currency', 'amount_cents'],
  );
  for (const grantId of grants.keys()) assert.ok(!JSON.stringify(saved).includes(grantId));

  await page.getByRole('button', { name: 'Back to workspace', exact: true }).last().click();
  await page.locator('.conn-pill').click({ position: { x: 12, y: 12 } });
  const panel = page.getByRole('dialog', { name: 'Connected catalogs' });
  const expand = panel.getByRole('button', { name: 'Expand workspace', exact: true });
  if (await expand.count()) await expand.click();
  await panel
    .getByRole('button', { name: 'Activate workspace analytics orders', exact: true })
    .click();
  await expect(page).toHaveURL(/\/catalog\//);
  await page.reload();
  await expect(page.locator('.queryref-bar .qref')).toContainText('orders');
  await expect(page.locator('.snap-pill')).toHaveText('pinned v0');

  const grid = page.locator('table.grid');
  const rows = grid.locator('tbody tr');
  let approvedIpc;
  const requestIds = new Set(requests.map(({ requestId }) => requestId));
  for (const phase of ['approved', 'blocked', 'recovery', 'signed-out']) {
    const denied = phase === 'blocked' || phase === 'signed-out';
    denyData = phase === 'blocked';
    if (phase === 'signed-out') await context.clearCookies();
    const prior = requests.length;
    await page.locator('.code-input').fill(oracle.sql + '\n-- ' + phase);
    const capture = await captureRunIpc(page, '/' + receipt.worker_path);
    await page.locator('.btn.primary', { hasText: 'Run' }).click();
    await expect(page.locator('.res-meta')).toContainText(
      denied ? /failed|rejected/i : /browser · wasm/i,
      { timeout: 30000 },
    );
    const result = await capture.jsonValue();
    await capture.dispose();
    const observed = requests.slice(prior);
    const plans = observed.filter(({ action }) => action === 'plan');
    assert.equal(plans.length, 1, phase + ' must authorize once');
    assert.ok(!requestIds.has(plans[0].requestId), phase + ' must use a new request ID');
    requestIds.add(plans[0].requestId);
    assert.ok(observed.every(({ requestId }) => requestId === plans[0].requestId));

    if (denied) {
      await expect(rows).toHaveCount(0);
      assert.deepEqual(result.messages, []);
      if (phase === 'signed-out') {
        assert.equal(observed.length, 1);
        assert.equal(plans[0].status, 403);
      } else {
        assert.equal(plans[0].status, 200);
        const dataRanges = observed.filter(
          ({ action, path }) => action === 'range' && path === dataPath,
        );
        assert.ok(dataRanges.length > 0 && dataRanges.every(({ status }) => status === 403));
      }
    } else {
      await expect(rows).toHaveCount(1);
      assert.equal(result.snapshot, 0);
      assert.equal(result.messages.length, 1);
      assert.equal(plans[0].status, 200);
      assert.ok(observed.some(({ path, status }) => path === dataPath && status === 206));
      const ipc = Buffer.from(result.messages[0]);
      const checked = JSON.parse(
        execFileSync('python3', ['-E', '-B', 'tests/private-delta/check_turntable_ipc.py'], {
          input: JSON.stringify({ ipc: ipc.toString('base64') }),
          encoding: 'utf8',
        }),
      );
      assert.equal(checked.sha256, digest(ipc));
      assert.deepEqual(checked.rejectedControls, [
        'field_type',
        'field_name',
        'field_order',
        'field_nullability',
      ]);
      if (phase === 'approved') approvedIpc = ipc;
      else assert.deepEqual(ipc, approvedIpc, 'Recovery must publish byte-identical Arrow IPC');
      assert.deepEqual((await rows.locator('td').allTextContents()).slice(1), oracle.rows[0]);
      await page.locator('.res-tab', { hasText: 'Plan' }).click();
      await expect(page.locator('.plan-tree')).toHaveText(provider + ' · snapshot v0');
      await page.locator('.res-tab', { hasText: 'Results' }).click();
      t.diagnostic(phase + ' Arrow IPC SHA-256 ' + checked.sha256);
    }
  }
  assert.deepEqual(fixtureErrors, []);
  assert.deepEqual(errors, []);
  if (benchmark) assert.deepEqual(offOriginAttempts, []);
  assert.deepEqual(unexpectedRequests, []);
  for (const path of [
    receipt.app_entry_path,
    receipt.worker_path,
    receipt.private_facade.glue_path,
    receipt.private_facade.wasm_brotli_path,
  ]) {
    assert.ok(assetRequests.has(path), 'browser requested packaged asset ' + path);
  }
  t.diagnostic(
    `Chromium ${browser.version()}, ${benchmark ? `${offOriginAttempts.length} off-origin attempts` : 'ordinary fonts'}, worker ${receipt.worker_path}, ${receipt.axon_commit}`,
  );
});
