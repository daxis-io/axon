// Run from apps/axon-web against its production dist. Only the broker and private storage are fixtures.
import { chromium, firefox, webkit } from '@playwright/test';
import { preview } from 'vite';
import { verifyRenewal } from './staging-evidence.mjs';
import { exerciseEditor } from './editor-flow.mjs';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { brotliDecompressSync } from 'node:zlib';
import { readFileSync, readdirSync, mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import assert from 'node:assert/strict';
import { FACADE_MODULE_SHA256 } from '../../src/services/facade-assets.ts';
import { privateFixture, fullName } from './broker.mjs';
import { exerciseCpuCancellation, cpuProbeModule, LATE_IPC } from './cpu-cancellation.mjs';
import { phaseCosts, sampleChromiumRss, verifyFullScanCoverage } from './scale-costs.mjs';

const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
const dist = resolve('dist');
const assets = readdirSync(dist + '/assets').sort();
const entries = readdirSync(dist, { recursive: true, withFileTypes: true });
const files = entries
  .filter((f) => f.isFile())
  .map((f) => resolve(f.parentPath, f.name).slice(dist.length + 1))
  .sort();
const hashes = Object.fromEntries(files.map((p) => [p, digest(readFileSync(resolve(dist, p)))]));
const workerAsset = assets.filter((a) => /^brokered-delta-worker-.*\.js$/.test(a));
assert.equal(workerAsset.length, 1);
const workerPath = '/assets/' + workerAsset[0];
const cpuMode = process.argv.includes('--cpu-cancellation');
const scaleMode = process.argv.includes('--scale');
assert(!(cpuMode && scaleMode), 'Run scale and CPU cancellation separately');
const withoutTermination = process.argv.includes('--without-worker-termination');
const [selectedBrowser, ...extraArgs] = process.argv
  .slice(2)
  .filter((a) => !['--cpu-cancellation', '--without-worker-termination', '--scale'].includes(a));
assert(
  !extraArgs.length &&
    (!selectedBrowser || ['chromium', 'firefox', 'webkit'].includes(selectedBrowser)),
  'Unknown browser or extra argument.',
);
assert(
  !withoutTermination || (cpuMode && selectedBrowser === 'chromium'),
  '--without-worker-termination requires --cpu-cancellation chromium',
);
const moduleAsset = assets.find((a) => a.endsWith('.wasm.br'));
const compressed = readFileSync(dist + '/assets/' + moduleAsset);
const wasm = brotliDecompressSync(compressed);
const wasmSha256 = digest(wasm);
assert(compressed.length <= 6 * 1024 * 1024);
const manifestBytes = JSON.stringify(hashes) + '\n';
let harnessCommit, runtimeBuild;
if (cpuMode || scaleMode) {
  const { BUILD_SOURCE, CHECKSUM_SOURCE, MANIFEST_SHA256, WASM_SHA256, expectedManifest } =
    await import('./build-pin.mjs');
  const historicalCpu = cpuMode && BUILD_SOURCE === '77d5c5fdac6ded0b2edd170047a36458b5166368';
  assert(historicalCpu || BUILD_SOURCE === CHECKSUM_SOURCE, 'Expected a pinned opt-in editor');
  assert.equal(wasmSha256, WASM_SHA256);
  if (!historicalCpu) assert.equal(wasmSha256, FACADE_MODULE_SHA256);
  assert(entries.every((entry) => entry.isFile() || entry.isDirectory()));
  assert.equal(files.length, 56);
  assert.deepEqual(hashes, expectedManifest());
  assert.equal(digest(manifestBytes), MANIFEST_SHA256);
  runtimeBuild = JSON.parse(readFileSync(dist + '/axon-runtime-build.json', 'utf8'));
  assert.equal(runtimeBuild.source_commit, BUILD_SOURCE);
  assert.equal(runtimeBuild.source_dirty, false);
  for (const pattern of [/^brokered-query-.*\.js$/, /^delta-facade-.*\.js$/, /\.wasm\.br$/]) {
    assert.equal(assets.filter((name) => pattern.test(name)).length, 1, String(pattern));
  }
  assert.equal(
    execFileSync('git', ['status', '--porcelain', '--untracked-files=all'], { encoding: 'utf8' }),
    '',
    'Qualification requires a clean committed harness',
  );
  harnessCommit = execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
  if (!historicalCpu) {
    execFileSync('git', [
      'diff',
      '--exit-code',
      BUILD_SOURCE,
      'HEAD',
      '--',
      ':(top)Cargo.toml',
      ':(top)Cargo.lock',
      ':(top).cargo',
      ':(top)crates',
      ':(top)apps/axon-web',
      ':(exclude,top)apps/axon-web/tests/private-delta/**',
      ':(top)poc/roeap-browser',
      ':(top)vercel.json',
    ]);
  }
} else {
  assert.equal(wasmSha256, FACADE_MODULE_SHA256);
}
const output = resolve(
  process.env.AXON_RECEIPTS ??
    '../../.proof/editor-private' + (cpuMode ? '/cpu-cancellation' : scaleMode ? '/scale' : ''),
);
mkdirSync(output, { recursive: true });
writeFileSync(resolve(output, 'bundle-manifest.json'), manifestBytes);
for (const [name, engine] of Object.entries({ chromium, firefox, webkit })) {
  if (selectedBrowser && selectedBrowser !== name) continue;
  const { control, handle, storage, close } = await privateFixture({ scale: scaleMode });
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
            if (
              cpuMode &&
              new URL(req.url, 'https://127.0.0.1').pathname === '/__private_cpu_probe.mjs'
            ) {
              res.setHeader('Content-Type', 'text/javascript');
              res.setHeader('Cache-Control', 'no-store');
              return res.end(cpuProbeModule(workerPath));
            }
            if (!req.url.startsWith('/object-grants/') && !req.url.startsWith('/v1/catalog/')) {
              const phase = control.phase;
              assert(!req.headers['transfer-encoding'] && !Number(req.headers['content-length']));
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
                  ...(scaleMode && { method: req.method }),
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
  let browserServer, browser, stopSampling;
  try {
    if (scaleMode && name === 'chromium') {
      browserServer = await engine.launchServer();
      browser = await engine.connect(browserServer.wsEndpoint());
    } else {
      browser = await engine.launch();
    }
    const ctx = await browser.newContext({
      ignoreHTTPSErrors: true,
      ...((cpuMode || scaleMode) && { locale: 'en-US' }),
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
    if (cpuMode) {
      const receipt = {
        schema: 1,
        harnessCommit,
        mode: withoutTermination ? 'without-worker-termination' : 'normal',
        browser: name,
        version: browser.version(),
        runtimeBuild,
        bundleFiles: files.length,
        bundleSha256: digest(manifestBytes),
        wasmSha256,
        fixtureRevision: storage.fixtureRevision,
        minio: storage.minio,
        anonymousStorageStatus: storage.anonymousStatus,
        anonymousBrokerStatus: denied.status(),
      };
      await exerciseCpuCancellation({
        page: await ctx.newPage(),
        base,
        fullName,
        storage,
        workerPath,
        control,
        assets,
        receipt,
        withoutTermination,
      });
      const wire = resources.find((r) => r.asset.endsWith(moduleAsset) && r.encoding === 'br');
      assert(wire?.sha256 === digest(compressed) && wire.bytes === compressed.length);
      receipt.wire = wire;
      const filename = withoutTermination ? 'chromium-without-terminate.json' : name + '.json';
      const data = JSON.stringify(receipt, null, 2) + '\n';
      control.assertRedacted(data);
      writeFileSync(resolve(output, filename), data, { flag: 'wx' });
      assert.equal(receipt.attempts.cancel.ipc.length, 0, LATE_IPC);
      console.log(name, browser.version(), 'CPU cancellation passed');
      continue;
    }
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
      storage.scale?.activeData['7'].at(-1) ??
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
    const tails = storage.scale
      ? [
          [
            7,
            storage.scale.manifest.find((o) => o.path === '_delta_log/00000000000000000007.json')
              .sha256,
          ],
        ]
      : [
          [7, 'd37f36419c4fe4ea41d1eeb5c563856694cdec476dbdf32fc1cfbbed64747cc5'],
          [8, 'd3589581bb6fb75ec68bba7967e870596bcaa40fbc53590549088a986f6049ba'],
        ];
    for (const [version, sha256] of tails) {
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
    const queryPhases = [
      ...(scaleMode ? ['selective', 'scan'] : []),
      'approved',
      'denied',
      'recovery',
      'before',
    ];
    const phaseNames = ['connect', ...queryPhases.slice(0, -1), 'before-connect', 'before'];
    const page = await ctx.newPage();
    const blockedOrigins = {};
    if (scaleMode) {
      await ctx.route(
        (url) => ['https:', 'http:'].includes(url.protocol) && url.origin !== base,
        (route) => {
          const origin = new URL(route.request().url()).origin;
          blockedOrigins[origin] = (blockedOrigins[origin] ?? 0) + 1;
          return route.abort();
        },
      );

      if (browserServer) {
        control.phase = 'idle';
        stopSampling = sampleChromiumRss(browserServer.process().pid, () => control.phase);
      }
      control.phase = 'connect';
    }
    const { metadata, observations } = await exerciseEditor({
      page,
      base,
      fullName,
      fixtureOracle: storage.oracle,
      workerPath,
      phases: queryPhases,
      setPhase: (phase) => {
        control.phase = phase;
      },
      ...(scaleMode && {
        retainIpc: (_version, bytes, sha256, phase) => {
          assert.equal(digest(bytes), sha256);
          writeFileSync(resolve(output, name + '-' + phase + '.arrow'), bytes, { flag: 'wx' });
        },
      }),
    });
    const memory = stopSampling ? await stopSampling() : null;
    stopSampling = undefined;
    const records = control.records;
    assert(
      Object.keys(blockedOrigins).every(
        (origin) =>
          origin === 'https://fonts.googleapis.com' || origin === 'https://fonts.gstatic.com',
      ),
      'Unexpected foreign HTTP request',
    );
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
      if (scaleMode) {
        const active = storage.scale.activeData[version];
        assert([...dataPaths].every((path) => active.includes(path)));
        if (phase.includes('connect')) assert.equal(dataPaths.size, 0);
        else assert(dataPaths.size > 0);
        if (memory) assert(memory.phases[phase]?.samples > 0, 'No RSS samples for ' + phase);
      } else {
        assert.equal(dataPaths.size, phase.includes('connect') ? 0 : phase === 'approved' ? 2 : 1);
      }
      assert(ops.every((op) => op.scope === 'table'));
      const commits = [6, ...tails.map(([version]) => version)];
      assert.deepEqual(ops.find((op) => op.action === 'list').listedCommits, commits);
      for (const future of commits.filter((v) => v > version)) {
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
              r.path?.includes(scaleMode ? 'scale%part' : 'test%file%prefix') &&
              r.status === 206 &&
              r.storageRequests.some((s) =>
                s.encodedPath.includes(scaleMode ? 'scale%25part' : 'test%25file%25prefix'),
              ),
          ),
        );
      if (phase === 'approved' || phase === 'denied') verifyRenewal(ops, phase);
    }
    const wire = resources.find(
      (r) => r.asset.endsWith(moduleAsset) && r.bytes === compressed.length,
    );
    assert(wire && wire.sha256 === digest(compressed) && wire.encoding === 'br');
    const totals = Object.fromEntries(
      phaseNames.map((phase) => {
        const ops = records.filter((r) => r.phase === phase);
        const app = resources.filter((r) => r.phase === phase);
        if (scaleMode)
          return [phase, phaseCosts(ops, app, observations[phase], storage.scale.data)];
        const upstream = ops.flatMap((r) => r.storageRequests ?? []);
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
    if (scaleMode) {
      const scan = totals.scan;
      const selective = totals.selective;
      assert.deepEqual(scan.preFooterPaths, [...storage.scale.activeData['7']].sort());
      verifyFullScanCoverage(
        records.filter((op) => op.phase === 'scan'),
        storage.scale,
        scan.preFooterResponseBytes,
      );
      assert(
        selective.preFooterPaths.length > 0 &&
          selective.preFooterPaths.length < scan.preFooterPaths.length,
      );
      assert(selective.preFooterResponseBytes < scan.preFooterResponseBytes);
    }
    const receipt =
      JSON.stringify(
        {
          browser: name,
          version: browser.version(),
          fixtureRevision: storage.fixtureRevision,
          ...(scaleMode && {
            harnessCommit,
            blockedOrigins,
            bundleFiles: files.length,
            decodedWasmBytes: wasm.length,
            fixture: storage.scale,
            oracleSha256: digest(JSON.stringify(storage.oracle)),
            memory,
          }),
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
          wasmSha256,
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
    writeFileSync(output + '/' + name + '.json', receipt, scaleMode ? { flag: 'wx' } : undefined);
    console.log(name, browser.version(), JSON.stringify(totals));
  } catch (error) {
    console.error('Failed at', control.phase, control.records.slice(-8), resources.slice(-3));
    throw error;
  } finally {
    await stopSampling?.();
    await browser?.close();
    await browserServer?.close();
    await server.close();
    await close();
  }
}
