// Run from apps/axon-web against its production dist. Only the broker and private storage are fixtures.
import { chromium, firefox, webkit, expect } from '@playwright/test';
import { preview } from 'vite';
import { execFileSync } from 'node:child_process';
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
const workerAsset = assets.filter((a) => /^brokered-delta-worker-.*\.js$/.test(a));
assert.equal(workerAsset.length, 1);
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
    // An independent v6 grant can really list and GET both later commits. The same
    // server-side table scope applies to all six measured phases, including v6.
    control.scope = 'table';
    const tableHeaders = { 'x-daxis-request-id': 'table-scope-control' };
    const tablePlan = await ctx.request.post(planUrl, {
      headers: tableHeaders,
      data: { fullName, snapshotVersion: 6 },
    });
    assert.equal(tablePlan.status(), 200);
    const tableRoot = base + '/object-grants/' + (await tablePlan.json()).grantId;
    const listed = await ctx.request.post(tableRoot + '/list', {
      headers: tableHeaders,
      data: { prefix: '_delta_log/' },
    });
    assert.equal(listed.status(), 200);
    const inventory = (await listed.json()).objects;
    const laterReadable = [];
    for (const [version, sha256] of [
      [7, 'd37f36419c4fe4ea41d1eeb5c563856694cdec476dbdf32fc1cfbbed64747cc5'],
      [8, 'd3589581bb6fb75ec68bba7967e870596bcaa40fbc53590549088a986f6049ba'],
    ]) {
      const path = '_delta_log/' + String(version).padStart(20, '0') + '.json';
      const entry = inventory.find((o) => o.path === path);
      assert(entry);
      const read = await ctx.request.get(tableRoot + '/range', {
        headers: tableHeaders,
        params: { path, start: 0, end: entry.sizeBytes },
      });
      assert.equal(read.status(), 206);
      assert.equal(digest(await read.body()), sha256);
      laterReadable.push({ version, bytes: entry.sizeBytes, sha256 });
    }
    assert.equal(
      (
        await ctx.request.post(tableRoot + '/head', {
          headers: tableHeaders,
          data: { path: '../another-project/private.parquet' },
        })
      ).status(),
      403,
    );
    control.records.length = 0;
    const page = await ctx.newPage();
    const errors = [];
    page.on('pageerror', (e) => errors.push(e.name));
    const oracle = (version) =>
      storage.oracle.cases.find((c) => c.selection === 'Version' && c.version === version);
    async function connect(version) {
      if (version === 7) {
        await page.goto(base + '/connect');
        await page.getByRole('button', { name: 'Unity Catalog', exact: true }).click();
      } else {
        // Reconnect inside the same mounted editor with the v7 result still visible.
        await expect.poll(() => page.locator('table.grid tbody tr').count()).toBe(1);
        await page.locator('.conn-pill').click({ position: { x: 12, y: 12 } });
        await page.getByRole('button', { name: 'Connect new source' }).click();
        await page.getByRole('radio', { name: /Unity Catalog/ }).click();
        await page.getByRole('button', { name: 'Continue' }).click();
      }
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
        oracle(version).logical_schema.map(([name, type]) => [name, type, true]),
      );
      assert.equal(Number(metadata.latestSnapshotVersion), version);
      assert(!JSON.stringify(catalog).includes('grantId'));
      if (version === 6) {
        await expect(page.locator('.snap-pill')).toHaveText('pinned v6');
        await expect.poll(() => page.locator('table.grid tbody tr').count()).toBe(0);
        return metadata;
      }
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
    for (const phase of ['approved', 'denied', 'recovery', 'before']) {
      const version = phase === 'before' ? 6 : 7;
      if (phase === 'before') {
        control.phase = 'before-connect';
        const stale = await page.evaluateHandle(() => {
          let staleRows = 0;
          const observer = new MutationObserver(() => {
            if (document.querySelector('.snap-pill')?.textContent?.trim() === 'pinned v6')
              staleRows += document.querySelectorAll('table.grid tbody tr').length;
          });
          observer.observe(document.body, { subtree: true, childList: true, characterData: true });
          return () => {
            observer.disconnect();
            return staleRows;
          };
        });
        await connect(version);
        observations.reconnect = { staleRows: await stale.evaluate((finish) => finish()) };
        assert.equal(observations.reconnect.staleRows, 0);
        await stale.dispose();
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
      // One Playwright handle observes only the next private Run worker. No app hook,
      // extra query, or global containing the result bytes is needed.
      const capture = await page.evaluateHandle((path) => {
        const messages = [];
        const NativeWorker = window.Worker;
        window.Worker = class extends NativeWorker {
          constructor(url, options) {
            super(url, options);
            if (new URL(url, location.href).href !== new URL(path, location.origin).href) return;
            window.Worker = NativeWorker;
            this.addEventListener('message', ({ data }) => {
              if (data.bytes instanceof Uint8Array)
                messages.push(data.bytes.length <= 65536 ? Array.from(data.bytes) : null);
            });
          }
        };
        return messages;
      }, '/assets/' + workerAsset[0]);
      await page.locator('.btn.primary', { hasText: 'Run' }).click();
      if (phase === 'denied') {
        await expect(page.locator('.res-meta')).toContainText('failed', { timeout: 30000 });
        await expect.poll(() => rows.count()).toBe(0);
        const published = await page.evaluate(() => {
          window.publicationObserver.disconnect();
          return window.publishedRows;
        });
        assert.equal(published, 0);
        assert.equal((await capture.jsonValue()).length, 0);
        observations.denied = { publishedRows: published, ipcMessages: 0 };
        await tabs('History').click();
        await expect(page.locator('.history-row.error')).toHaveCount(1);
        await tabs('Results').click();
      } else {
        await expect(page.locator('.res-meta')).toContainText(/failed|rejected|browser · wasm/i, {
          timeout: 30000,
        });
        if (!/browser · wasm/i.test(await page.locator('.res-meta').innerText()))
          throw new Error('Private Run did not complete in the browser');
        await expect.poll(() => rows.count()).toBe(expectedRows.length);
        const expectedColumns = oracle(version).expected_columns.filter(
          (_, i) => phase !== 'recovery' || i === 1,
        );
        const gridHeaders = await page.locator('table.grid thead th').evaluateAll((cells) =>
          cells.slice(1).map((cell) => ({
            name: cell.firstChild.textContent,
            type: cell.querySelector('.type').textContent,
          })),
        );
        assert.deepEqual(
          gridHeaders,
          expectedColumns.map((name) => {
            const [, logical] = oracle(version).logical_schema.find(([n]) => n === name);
            return { name, type: { long: 'integer', string: 'string' }[logical] };
          }),
        );
        const actualRows = await rows.evaluateAll((nodes) =>
          nodes.map((node) =>
            [...node.querySelectorAll('td')].slice(1).map((cell) => cell.textContent),
          ),
        );
        assert(
          JSON.stringify(actualRows) === JSON.stringify(expectedRows),
          'Grid differs from pinned oracle',
        );
        const captured = await capture.jsonValue();
        assert(
          captured.length === 1 && Array.isArray(captured[0]),
          'Expected one bounded Run IPC message',
        );
        const ipc = JSON.parse(
          execFileSync('uv', ['run', '--python', '3.11', 'tests/private-delta/check_ipc.py'], {
            input: JSON.stringify({
              version,
              phase,
              ipc: Buffer.from(captured[0]).toString('base64'),
            }),
            encoding: 'utf8',
          }),
        );
        await tabs('Plan').click();
        await expect(page.locator('.plan-tree')).toHaveText(
          'deltalake_core::delta_datafusion::table_provider::next::DeltaScan · snapshot v' +
            version,
        );
        observations[phase] = {
          sql,
          gridHeaders,
          ipc,
          gridRowsMatched: actualRows.length,
          plan: await page.locator('.plan-tree').innerText(),
        };
        await tabs('Results').click();
      }
      await capture.dispose();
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
      assert(ops.every((op) => op.scope === 'table'));
      assert.deepEqual(ops.find((op) => op.action === 'list').listedCommits, [6, 7, 8]);
      for (const future of [7, 8].filter((v) => v > version)) {
        const key = '_delta_log/' + String(future).padStart(20, '0') + '.json';
        assert(
          !ops.some((r) => r.path === key),
          phase + ' read later commit v' + future + ' at pin v' + version,
        );
        assert(
          !ops
            .flatMap((r) => r.storageRequests ?? [])
            .some((r) => r.method === 'GET' && r.encodedPath.endsWith('/' + key)),
        );
      }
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
          v6TableScopeReadableCommits: laterReadable,
          moduleDownloadPhases: resources
            .filter((r) => r.asset.endsWith(moduleAsset) && r.sha256 === wire.sha256)
            .map((r) => r.phase),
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
