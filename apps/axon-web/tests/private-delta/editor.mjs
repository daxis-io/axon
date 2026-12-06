// Run from apps/axon-web against its production dist. Only the broker and private storage are fixtures.
import { chromium, firefox, webkit, expect } from '@playwright/test';
import { preview } from 'vite';
import { createHash } from 'node:crypto';
import { brotliDecompressSync } from 'node:zlib';
import { readFileSync, readdirSync, mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import assert from 'node:assert/strict';
import { privateFixture, fullName } from './broker.mjs';

const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
const dist = resolve('dist');
const assets = readdirSync(dist + '/assets').sort();
const files = readdirSync(dist, { recursive: true, withFileTypes: true })
  .filter((f) => f.isFile())
  .map((f) => resolve(f.parentPath, f.name).slice(dist.length + 1))
  .sort();
const hashes = Object.fromEntries(files.map((p) => [p, digest(readFileSync(resolve(dist, p)))]));
const moduleAsset = assets.find((a) => a.endsWith('.wasm.br'));
const compressed = readFileSync(dist + '/assets/' + moduleAsset);
assert.equal(
  digest(brotliDecompressSync(compressed)),
  '26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a',
);
assert(compressed.length <= 6 * 1024 * 1024);
const output = resolve(process.env.AXON_RECEIPTS ?? '../../.proof/editor-private');
mkdirSync(output, { recursive: true });
writeFileSync(resolve(output, 'bundle-manifest.json'), JSON.stringify(hashes) + '\n');
for (const [name, engine] of Object.entries({ chromium, firefox, webkit })) {
  if (process.argv[2] && !['chromium', 'firefox', 'webkit'].includes(process.argv[2]))
    throw new Error('Unknown browser.');
  if (process.argv[2] && process.argv[2] !== name) continue;
  const { control, handle, storage, close } = await privateFixture();
  const resources = [];
  const server = await preview({
    logLevel: 'error',
    preview: { host: '127.0.0.1', port: 0 },
    plugins: [
      {
        name: 'loopback-private-project',
        enforce: 'pre',
        configurePreviewServer(vite) {
          vite.middlewares.use((req, res, next) => {
            if (!req.url.startsWith('/object-grants/') && !req.url.startsWith('/v1/catalog/')) {
              const phase = control.phase;
              const asset = req.url.slice(1).split('?')[0];
              const hash = createHash('sha256');
              let bytes = 0;
              const record = (chunk) => {
                if (chunk) {
                  hash.update(chunk);
                  bytes += Buffer.byteLength(chunk);
                }
              };
              const write = res.write.bind(res),
                end = res.end.bind(res);
              res.write = (chunk, ...args) => {
                record(chunk);
                return write(chunk, ...args);
              };
              res.end = (chunk, ...args) => {
                record(chunk);
                return end(chunk, ...args);
              };
              res.on('finish', () =>
                resources.push({
                  phase,
                  status: res.statusCode,
                  asset,
                  bytes,
                  sha256: hash.digest('hex'),
                  encoding: res.getHeader('content-encoding'),
                }),
              );
            }
            handle(req, res, next).catch(next);
          });
        },
      },
    ],
  });
  const base = 'https://127.0.0.1:' + server.httpServer.address().port;
  const browser = await engine.launch();
  try {
    const ctx = await browser.newContext({
      ignoreHTTPSErrors: true,
      viewport: { width: 1600, height: 1000 },
    });
    const denied = await ctx.request.post(base + '/v1/catalog/read-access-plan', {
      data: { fullName },
    });
    assert.equal(denied.status(), 401);
    control.records.length = 0;
    await ctx.addCookies([
      {
        name: 'private_session',
        value: control.session,
        url: base,
        httpOnly: true,
        secure: true,
        sameSite: 'Strict',
      },
    ]);
    // Negative controls use a separate execution before the measured Connect.
    const requestId = 'scope-control';
    const headers = { 'x-daxis-request-id': requestId };
    const planUrl = base + '/v1/catalog/read-access-plan';
    const grant = await ctx.request.post(planUrl, {
      headers,
      data: { fullName, snapshotVersion: 6 },
    });
    assert.equal(grant.status(), 200);
    const { grantId } = await grant.json();
    const headUrl = base + '/object-grants/' + grantId + '/head';
    for (const path of [
      '_delta_log/00000000000000000007.json',
      'test%file%prefix-part-00000-8a3d46e0-9431-4cbd-b97d-6b62a2be1dc8-c000.snappy.parquet',
      '../another-project/private.parquet',
    ]) {
      const outside = await ctx.request.post(headUrl, { headers, data: { path } });
      assert.equal(outside.status(), 403);
    }
    const changedPin = await ctx.request.post(planUrl, {
      headers,
      data: { fullName, snapshotVersion: 7 },
    });
    assert.equal(changedPin.status(), 403);
    const changedName = await ctx.request.post(planUrl, {
      headers,
      data: { fullName: 'other.project.orders', snapshotVersion: 6 },
    });
    assert.equal(changedName.status(), 403);
    const differentRead = await ctx.request.post(headUrl, {
      headers: { 'x-daxis-request-id': 'another-execution' },
      data: { path: '_delta_log/00000000000000000006.json' },
    });
    assert.equal(differentRead.status(), 403);
    const scopeControlStatuses = control.records.map(({ status }) => status);
    control.records.length = 0;
    const page = await ctx.newPage();
    const errors = [];
    page.on('pageerror', (e) => errors.push(e.name));
    async function connect(version) {
      await page.goto(base + '/connect');
      await page.getByRole('button', { name: 'Unity Catalog', exact: true }).click();
      await page.getByLabel('Table name', { exact: true }).fill(fullName);
      await page.getByLabel('Snapshot version', { exact: true }).fill(String(version));
      await page.getByRole('button', { name: 'Test connection' }).click();
      await expect(page.getByRole('dialog')).toContainText('source check passed', {
        timeout: 30000,
      });
      await page.getByRole('button', { name: /Discover tables/ }).click();
      await page.getByRole('button', { name: /Connect catalog/ }).click();
      await expect(page.getByRole('dialog')).toHaveCount(0);
      const catalog = await page.evaluate(() =>
        JSON.parse(localStorage.getItem('axon.connect.catalogs.v1')).find(
          (c) => c.kind === 'unity_catalog',
        ),
      );
      const metadata = catalog.schemas[0].tables[0].catalogMetadataJson;
      assert.deepEqual(
        metadata.columns.map((c) => [c.name, c.type, c.nullable]),
        [
          ['id', 'long', true],
          ['value', 'string', true],
        ],
      );
      assert.equal(Number(metadata.latestSnapshotVersion), version);
      assert(!JSON.stringify(catalog).includes('grantId'));
      await page.getByRole('button', { name: 'Back to workspace', exact: true }).last().click();
      await page.locator('.conn-pill').click({ position: { x: 12, y: 12 } });
      const panel = page.getByRole('dialog', { name: 'Connected catalogs' });
      const expand = panel.getByRole('button', { name: 'Expand workspace', exact: true });
      if (await expand.count()) await expand.click();
      await panel.getByRole('button', { name: 'Activate workspace analytics orders' }).click();
      await expect(page.locator('.queryref-bar .qref')).toContainText('orders');
      await expect(page.locator('.snap-pill')).toHaveText('pinned v' + version);
      return metadata;
    }
    const metadata = await connect(7);
    const query = 'SELECT id, value FROM orders WHERE id >= 4 ORDER BY id';
    const rows = page.locator('table.grid tbody tr');
    const tabs = (text) => page.locator('.res-tab', { hasText: text });
    const observations = {};
    const phaseNames = ['connect', 'approved', 'denied', 'recovery', 'before-connect', 'before'];
    const oracle = (version) =>
      storage.oracle.cases.find((c) => c.selection === 'Version' && c.version === version);
    for (const phase of ['approved', 'denied', 'recovery', 'before']) {
      const version = phase === 'before' ? 6 : 7;
      if (phase === 'before') {
        control.phase = 'before-connect';
        await connect(version);
      }
      control.phase = phase;
      const sql = phase === 'recovery' ? 'SELECT value FROM orders WHERE id = 5' : query;
      const expectedRows = oracle(version)
        .expected_rows.filter(([id]) => Number(id) >= 4)
        .filter(([id]) => phase !== 'recovery' || Number(id) === 5)
        .map((row) => (phase === 'recovery' ? [row[1]] : row));
      await page.locator('.code-input').fill(sql);
      if (phase === 'denied')
        await page.evaluate(() => {
          window.publishedRows = 0;
          window.publicationObserver = new MutationObserver((changes) => {
            for (const change of changes)
              for (const node of change.addedNodes)
                if (node instanceof Element)
                  window.publishedRows +=
                    Number(node.matches('table.grid tbody tr')) +
                    node.querySelectorAll('table.grid tbody tr').length;
          });
          window.publicationObserver.observe(document.body, { childList: true, subtree: true });
        });
      await page.locator('.btn.primary', { hasText: 'Run' }).click();
      if (phase === 'denied') {
        await expect(page.locator('.res-meta')).toContainText('failed', { timeout: 30000 });
        await expect(rows).toHaveCount(0);
        const published = await page.evaluate(() => {
          window.publicationObserver.disconnect();
          return window.publishedRows;
        });
        assert.equal(published, 0);
        observations.denied = { publishedRows: published };
        await tabs('History').click();
        await expect(page.locator('.history-row.error')).toHaveCount(1);
        await tabs('Results').click();
      } else {
        await expect(page.locator('.res-meta')).toContainText(/failed|rejected|browser · wasm/i, {
          timeout: 30000,
        });
        if (!/browser · wasm/i.test(await page.locator('.res-meta').innerText()))
          throw new Error(
            (await page.locator('.res-meta').locator('../..').innerText()).slice(0, 1000),
          );
        await expect(rows).toHaveCount(expectedRows.length);
        for (const [i, values] of expectedRows.entries())
          await expect(rows.nth(i).locator('td')).toContainText(values);
        const actualRows = await rows.evaluateAll((nodes) =>
          nodes.map((node) =>
            [...node.querySelectorAll('td')].slice(1).map((cell) => cell.textContent),
          ),
        );
        assert.deepEqual(actualRows, expectedRows);
        await tabs('Plan').click();
        await expect(page.locator('.plan-tree')).toHaveText(
          'deltalake_core::delta_datafusion::table_provider::next::DeltaScan · snapshot v' +
            version,
        );
        observations[phase] = {
          sql,
          actualRows,
          expectedRows,
          plan: await page.locator('.plan-tree').innerText(),
        };
        await tabs('Results').click();
      }
    }
    assert.deepEqual(errors, []);
    const records = control.records;
    for (const phase of phaseNames) {
      const ops = records.filter((r) => r.phase === phase);
      assert(ops.some((r) => r.action === 'list' && r.status === 200));
      assert(
        ops.some(
          (r) =>
            r.path?.startsWith('_delta_log/00000000000000000005.checkpoint.') && r.status === 206,
        ),
      );
      assert(ops.some((r) => r.path?.includes('/_sidecars/') && r.status === 206));
      const version = phase.startsWith('before') ? 6 : 7;
      assert(ops.every((r) => r.snapshotVersion === version));
      const dataPaths = new Set(
        ops
          .filter(
            (r) => r.action === 'range' && r.status === 206 && !r.path.startsWith('_delta_log/'),
          )
          .map((r) => r.path),
      );
      assert.equal(dataPaths.size, phase.includes('connect') ? 0 : phase === 'approved' ? 2 : 1);
      assert(!ops.some((r) => r.path?.endsWith(String(version + 1).padStart(20, '0') + '.json')));
      assert(
        ops.some(
          (r) => r.path?.endsWith(String(version).padStart(20, '0') + '.json') && r.status === 206,
        ),
      );
      assert(ops.find((r) => r.action === 'list').storageRequests.length > 1);
      if (!phase.includes('connect'))
        assert(
          ops.some(
            (r) =>
              r.path?.includes('test%file%prefix') &&
              r.status === 206 &&
              r.storageRequests.some((s) => s.encodedPath.includes('test%25file%25prefix')),
          ),
        );
      if (phase === 'approved' || phase === 'denied') {
        const expired = ops.findIndex((r) => r.action === 'range' && r.status === 403);
        assert(
          expired > 0 &&
            ops
              .slice(0, expired)
              .some(
                (r) =>
                  r.action === 'range' && !r.path.startsWith('_delta_log/') && r.status === 206,
              ),
        );
        assert.equal(ops.filter((r) => r.action === 'plan' && r.generation === 2).length, 1);
        assert.equal(
          ops.find((r) => r.action === 'plan' && r.generation === 2).status,
          phase === 'approved' ? 200 : 403,
        );
        if (phase === 'approved')
          assert(
            ops.some(
              (r) =>
                r.generation === 2 &&
                r.path === ops[expired].path &&
                r.start === ops[expired].start &&
                r.end === ops[expired].end &&
                r.status === 206,
            ),
          );
      }
    }
    const wire = resources.find(
      (r) => r.asset.endsWith(moduleAsset) && r.bytes === compressed.length,
    );
    assert(wire && wire.sha256 === digest(compressed) && wire.encoding === 'br');
    const totals = Object.fromEntries(
      phaseNames.map((phase) => {
        const ops = records.filter((r) => r.phase === phase);
        const upstream = ops.flatMap((r) => r.storageRequests ?? []);
        const app = resources.filter((r) => r.phase === phase);
        return [
          phase,
          {
            appRequests: app.length,
            appResponseBodies: app.reduce((s, r) => s + r.bytes, 0),
            storageRequests: upstream.length,
            storageResponseBodies: upstream.reduce((s, r) => s + r.bodyBytes, 0),
            requests: ops.length,
            requestBodies: ops.reduce((s, r) => s + r.requestBytes, 0),
            responseBodies: ops.reduce((s, r) => s + r.bodyBytes, 0),
          },
        ];
      }),
    );
    const receipt =
      JSON.stringify(
        {
          browser: name,
          version: browser.version(),
          fixtureRevision: storage.fixtureRevision,
          minio: storage.minio,
          anonymousStorageStatus: storage.anonymousStatus,
          anonymousBrokerStatus: denied.status(),
          scopeControlStatuses,
          runtimeBuild: JSON.parse(readFileSync(dist + '/axon-runtime-build.json', 'utf8')),
          bundleSha256: digest(JSON.stringify(hashes) + '\n'),
          wasmSha256: digest(brotliDecompressSync(compressed)),
          wire,
          schema: metadata.columns,
          observations,
          provider: 'deltalake_core::delta_datafusion::table_provider::next::DeltaScan',
          snapshot: 7,
          deniedHistoryFailures: 1,
          deniedVisibleRows: 0,
          totals,
          operations: records,
          resources,
        },
        null,
        2,
      ) + '\n';
    control.assertRedacted(receipt);
    writeFileSync(output + '/' + name + '.json', receipt);
    console.log(name, browser.version(), JSON.stringify(totals));
  } catch (error) {
    console.error('Failed at', control.phase, control.records.slice(-8), resources.slice(-3));
    throw error;
  } finally {
    await browser.close();
    await server.close();
    await close();
  }
}
