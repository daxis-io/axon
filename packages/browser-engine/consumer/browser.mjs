import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { copyFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { extname, join, resolve, sep } from 'node:path';
import { chromium, firefox, webkit } from 'playwright';

const name = process.argv[2] ?? 'chromium';
const browserType = { chromium, firefox, webkit }[name];

const json = (file) => JSON.parse(readFileSync(file));
const { assets, source } = json('dist/runtime/asset-manifest.json');
const receipt = json('install-receipt.json');
const snapshot = json('snapshot.json');
mkdirSync('dist/runtime/missing/assets', { recursive: true });
for (const role of ['coordinator', 'child']) {
  copyFileSync(
    join('dist/runtime', assets[role].path),
    join('dist/runtime/missing', assets[role].path),
  );
}

const root = resolve('dist');
const mime = {
  '.html': 'text/html',
  '.js': 'text/javascript',
  '.json': 'application/json',
  '.wasm': 'application/wasm',
};
const served = [];
const server = createServer((request, response) => {
  const path = new URL(request.url, 'http://localhost').pathname;
  const file = resolve(root, path.slice('/preview/'.length) || 'index.html');
  const contentType = mime[extname(file)];
  let bytes;
  if (path.startsWith('/preview/') && file.startsWith(root + sep) && contentType) {
    try {
      bytes = readFileSync(file);
    } catch (error) {
      if (error.code !== 'ENOENT') {
        response.writeHead(500).end();
        return;
      }
    }
  }
  const status = bytes ? 200 : 404;
  served.push({
    path,
    status,
    ...(bytes && path.startsWith('/preview/runtime/')
      ? { sha256: createHash('sha256').update(bytes).digest('hex'), contentType }
      : {}),
  });
  if (bytes) response.writeHead(status, { 'content-type': contentType }).end(bytes);
  else response.writeHead(status).end();
});
server.listen(0, '127.0.0.1');
await once(server, 'listening');
const origin = `http://127.0.0.1:${server.address().port}`;
const url = `${origin}/preview/`;
let browser;
try {
  browser = await browserType.launch();
  const context = await browser.newContext({
    ignoreHTTPSErrors: receipt.fixtureOrigin === 'loopback',
  });
  const page = await context.newPage();
  const pageErrors = [];
  const external = [];
  const responses = [];
  page.on('pageerror', (error) => pageErrors.push(error.message));
  context.on('request', (request) => {
    if (new URL(request.url()).origin !== origin) external.push(request);
  });
  context.on('response', (response) => responses.push(response));
  await page.goto(url);
  await page.waitForFunction(() => window.proof !== undefined);

  await page.evaluate(() => window.proof.openIpcSeed());
  const beforeLocal = served.length;
  const localIpc = await page.evaluate(() => window.proof.localIpc());
  assert.equal(
    served.length,
    beforeLocal,
    'local IPC queries must not request local assets or data',
  );
  assert.equal(
    external.length,
    0,
    'local IPC queries must not request external assets or data',
  );
  assert.equal(localIpc.callerBytes, localIpc.inputLength);
  assert.equal(localIpc.registered.input_bytes, localIpc.inputLength);
  assert.equal(localIpc.registered.row_count, 2);
  assert(localIpc.registered.retained_bytes > 0);
  assert.deepEqual(localIpc.reopened, localIpc.registered);
  for (const refusal of [
    localIpc.malformed,
    localIpc.duplicate,
    localIpc.scoped,
    localIpc.disposed,
  ]) {
    assert.equal(refusal.kind, 'AxonWorkerError');
    assert.equal(refusal.code, 'invalid_request');
  }
  for (const result of localIpc.results) {
    assert.deepEqual(result, {
      types: ['Decimal[38e+2]', 'Date32<DAY>'],
      amount: '900719925474099325',
      day: Date.UTC(2024, 1, 29),
      rows: 2,
      target: 'browser_wasm',
      fetched: 0,
      fallback: null,
    });
  }
  console.log(
    `PASS ${name} packaged local Arrow IPC round trip without network reads`,
  );

  const opened = await page.evaluate(() => window.proof.open());
  assert.deepEqual(opened, { name: 'table', request_id: 'open-v10' });
  const start = responses.length;
  const first = await page.evaluate(() => window.proof.query('aggregate-v10'));
  const assertResult = (result, requestId) => {
    assert.equal(result.requestId, requestId);
    assert.equal(result.executedOn, 'browser_wasm');
    assert.equal(result.fallbackReason, null);
    assert(result.complete);
    assert.equal(result.rowCount, 1);
    assert.deepEqual(result.columns, ['row_count', 'first_id', 'last_id', 'id_offset_sum']);
    assert.deepEqual(result.row, ['1048576', '20000000000', '20001048575', '549755289600']);
    assert.equal(result.digest, '2ba8cf341ff449c72530427c88fda79aa17e47fd51a958b296d549ef52e7fdc5');
    assert.equal(result.ipc.format, 'stream');
    assert.equal(result.ipc.contentType, 'application/vnd.apache.arrow.stream');
    assert(result.ipc.byteLength > 0);
    assert.equal(result.ipc.decodedBytes, result.ipc.byteLength);
  };
  assertResult(first, 'aggregate-v10');
  assert(first.scanDataRangeReads > 0);

  const sizes = new Map(snapshot.active_files.map(({ url, size_bytes }) => [url, size_bytes]));
  const partialRanges = [];
  for (const response of responses.slice(start)) {
    const request = response.request();
    const size = sizes.get(response.url());
    if (!size || request.method() !== 'GET' || response.status() !== 206) continue;
    const range = (await request.allHeaders()).range;
    const contentRange = response.headers()['content-range'];
    const match = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(contentRange ?? '');
    if (!match) continue;
    const [firstByte, lastByte, total] = match.slice(1).map(Number);
    if (
      range === `bytes=${firstByte}-${lastByte}` &&
      total === size &&
      firstByte <= lastByte &&
      lastByte < total &&
      lastByte - firstByte + 1 < total
    ) {
      partialRanges.push({ url: response.url(), status: 206, range, contentRange });
    }
  }
  assert(partialRanges.length > 0, 'expected genuinely partial S3 206 during aggregate');

  const beforeRefusals = external.length;
  const wrongSnapshot = await page.evaluate(() => window.proof.wrongSnapshot());
  const invalidSql = await page.evaluate(() => window.proof.invalidSql());
  assert.equal(external.length, beforeRefusals, 'refused requests must not read objects');
  for (const [result, requestId, code, message] of [
    [wrongSnapshot, 'wrong-snapshot', 'invalid_request', /snapshot version 9.*snapshot version 10/],
    [invalidSql, 'invalid-sql', 'invalid_request', /read-only SELECT/],
  ]) {
    assert.equal(result.kind, 'AxonWorkerError');
    assert.equal(result.requestId, requestId);
    assert.equal(result.code, code);
    assert.equal(result.target, 'browser_wasm');
    assert.match(result.message, message);
  }
  const reused = await page.evaluate(() => window.proof.query('after-refusals'));
  assertResult(reused, 'after-refusals');
  const firstBinding = await page.evaluate(() =>
    window.proof.filtered('2026-01-01', 'us-east', 'first-binding', true),
  );
  assert.deepEqual(firstBinding, {
    count: 131072,
    day: '2026-01-01',
    region: 'us-east',
    target: 'browser_wasm',
  });
  const invalidBinding = await page.evaluate(() => window.proof.invalidParameter());
  assert.deepEqual(
    [
      invalidBinding.kind,
      invalidBinding.requestId,
      invalidBinding.code,
      invalidBinding.target,
      invalidBinding.fallback_reason,
    ],
    ['AxonWorkerError', 'invalid-binding', 'invalid_request', 'browser_wasm', undefined],
  );
  const nextBinding = await page.evaluate(() =>
    window.proof.filtered('2026-01-02', 'eu-west', 'next-binding', false),
  );
  assert.deepEqual(nextBinding, {
    count: 131072,
    day: '2026-01-02',
    region: 'eu-west',
    target: 'browser_wasm',
  });
  const disposed = await page.evaluate(() => window.proof.dispose());
  assert.deepEqual(disposed, { name: 'table', request_id: 'dispose-v10' });
  const afterDispose = await page.evaluate(() => window.proof.afterDispose());
  assert.equal(afterDispose.kind, 'AxonWorkerError');
  assert.equal(afterDispose.code, 'invalid_request');
  assert.match(afterDispose.message, /does not have an open table named 'table'/i);
  // A second descriptor can evict the first, so exercise the capability gate after disposal.
  const beforeCapability = external.length;
  const capability = await page.evaluate(() => window.proof.capability());
  assert.deepEqual(
    [capability.kind, capability.requestId, capability.code, capability.target],
    ['AxonWorkerError', 'unsupported', 'unsupported_feature', 'browser_wasm'],
  );
  assert.match(capability.message, /DeletionVectors/i);
  assert.equal(external.length, beforeCapability, 'capability refusal must not read objects');
  await page.evaluate(() => window.proof.terminate());

  const events = await page.evaluate(() => window.proof.events());
  assert(!events.some((event) => 'fallback' in event), 'no native fallback events');
  const instantiations = events.filter(
    ({ progress }) => progress?.context.phase === 'instantiate' && progress.stage === 'started',
  );
  assert.deepEqual(
    instantiations.map(({ progress }) => progress.context.request_id),
    ['open-local-ipc-seed'],
    'local IPC and snapshot queries must reuse the same worker session',
  );
  const refusedIds = new Set([
    'wrong-snapshot',
    'invalid-sql',
    'unsupported',
    'after-dispose',
    'invalid-binding',
  ]);
  assert(
    !events.some(
      ({ progress }) =>
        progress &&
        refusedIds.has(progress.context.request_id) &&
        ['executing', 'arrow_ipc_ready'].includes(progress.stage),
    ),
  );
  for (const id of ['aggregate-v10', 'after-refusals']) {
    assert(
      events.some(
        ({ progress }) => progress?.context.request_id === id && progress.stage === 'executing',
      ),
    );
  }

  const absent = await page.evaluate(() => window.proof.absentAsset());
  assert.equal(absent.kind, 'AxonWorkerError');
  assert.equal(absent.code, 'execution_failed');
  assert.match(absent.message, /wasm module failed to instantiate/i);
  assert(
    served.some(
      ({ path, status }) =>
        path === `/preview/runtime/missing/${assets.wasm.path}` && status === 404,
    ),
  );
  for (const { path, sha256 } of [assets.coordinator, assets.child, assets.wasm]) {
    assert(
      served.some(
        (entry) =>
          entry.path === `/preview/runtime/${path}` &&
          entry.status === 200 &&
          entry.sha256 === sha256,
      ),
    );
  }
  const browserOwnedRequests = new Set();
  if (receipt.fixtureOrigin === 'loopback') {
    const kernel = await page.evaluate(() => window.proof.localKernelProof());
    assert.equal(kernel.exact.snapshot_reader, 'delta_kernel');
    assert.equal(kernel.exact.location.resolved_snapshot_version, 0);
    assert.equal(kernel.exactRows, 131072);
    assert.equal(kernel.latest.snapshot_reader, 'delta_kernel');
    assert.equal(kernel.latest.location.resolved_snapshot_version, 1);
    assert.equal(kernel.latestRows, 262144);
    assert.equal(kernel.malformed.kind, 'AxonWorkerError');
    assert.equal(kernel.afterFailureRows, kernel.latestRows);
    assert.equal(kernel.cancelled.kind, 'AxonWorkerError');
    assert.match(kernel.cancelled.message, /cancel/i);
    assert.equal(kernel.afterCancelRows, kernel.latestRows);
    console.log(`PASS ${name} installed SDK Kernel local replay, exact/latest and rollback`);

    const publicRoot = `${receipt.publicEndpoint}/kernel-table/`;
    for (const path of [
      '_axon/public-delta-log-index.json',
      '_delta_log/00000000000000000000.json',
      '_delta_log/00000000000000000001.json',
      'first.parquet',
      'second.parquet',
    ]) {
      browserOwnedRequests.add(publicRoot + path);
    }
    const publicResult = await page.evaluate(
      ({ publicTable, publicEndpoint }) => window.proof.publicKernelProof(publicTable, publicEndpoint),
      receipt,
    );
    assert.equal(publicResult.exact.snapshot_reader, 'delta_kernel');
    assert.equal(publicResult.exact.location.resolved_snapshot_version, 0);
    assert.equal(publicResult.exactRows, 131072);
    assert.equal(publicResult.latest.snapshot_reader, 'delta_kernel');
    assert.equal(publicResult.latest.location.resolved_snapshot_version, 1);
    assert.equal(publicResult.latestRows, 262144);
    for (const url of browserOwnedRequests) {
      assert(external.some((request) => request.url() === url), `expected browser-owned GET ${url}`);
    }
    assert(responses.some((response) =>
      response.url() === publicRoot + 'second.parquet' && response.status() === 206),
    'browser-owned public scan must use range reads');
    console.log(`PASS ${name} installed SDK Kernel public R2 index, exact/latest and range reads`);

    const invalid = ['nonadditive', 'changed_options', 'duplicate_options', 'duplicate_metadata'];
    const combined = await page.evaluate(
      ([endpoint, cases]) => window.proof.combinedKernelProof(endpoint, cases),
      [receipt.publicEndpoint, invalid],
    );
    const selected = (opened, version) => {
      assert.equal(opened.snapshot_reader, 'delta_kernel');
      assert.equal(opened.location.resolved_snapshot_version, version);
    };
    selected(combined.pinned, 0);
    selected(combined.latest, 38);
    assert.deepEqual(combined.pinnedRows, [['1']]);
    assert.deepEqual(combined.latestRows, [['1']]);
    for (const { base, baseRows, evolved, rows } of combined.legacy) {
      selected(base, 0);
      selected(evolved, 1);
      assert.deepEqual(baseRows, [['1'], ['2']]);
      assert.deepEqual(rows, [['1', null], ['3', '30']]);
    }
    for (const [index, table] of invalid.entries()) {
      assert.equal(combined.refused[index].kind, 'AxonWorkerError');
      assert.equal(combined.refused[index].code, 'unsupported_feature');
      assert.match(combined.refused[index].message, /metadata evolution/);
      assert(!external.some((request) => request.url().startsWith(
        `${receipt.publicEndpoint}/kernel-review/${table}/`,
      ) && request.url().endsWith('.parquet')), `${table} read a data file before refusal`);
    }
    assert.deepEqual(combined.after, [['1', null], ['3', '30']]);
    const reviewRoot = `${receipt.publicEndpoint}/kernel-review/`;
    for (const request of external) {
      if (!request.url().startsWith(reviewRoot)) continue;
      const [table, ...path] = request.url().slice(reviewRoot.length).split('/');
      assert(['large', 'writer-4', 'writer-5', 'writer-6', ...invalid].includes(table));
      const object = path.join('/');
      assert(/^_delta_log\/\d{20}\.json$|^_axon\/public-delta-log-index\.json$|^(?:data|a|b|c)\.parquet$/.test(object));
      browserOwnedRequests.add(request.url());
    }
    const logResponses = responses.filter((response) =>
      response.url().startsWith(`${reviewRoot}large/_delta_log/`) &&
      response.request().method() === 'GET' && response.status() === 200,
    );
    const logBytes = logResponses.reduce((sum, response) =>
      sum + Number(response.headers()['content-length']), 0);
    assert(logBytes >= 35_023_392, 'large fixture must read its full JSON history');
    assert(responses.some((response) =>
      response.url() === `${reviewRoot}large/data.parquet` && response.status() === 206),
    'large table SQL scan must use ranges');
    console.log(`PASS ${name} installed SDK Kernel v38 and evolution: ${logResponses.length} log GETs, ${logBytes} log bytes`);
  }
  for (const request of external) {
    assert(sizes.has(request.url()) || browserOwnedRequests.has(request.url()),
      `unexpected off-origin request: ${request.url()}`);
    const headers = await request.allHeaders();
    assert(!headers.authorization && !headers.cookie, 'S3 requests must be anonymous');
  }
  assert.deepEqual(pageErrors, []);
  const ua = await page.evaluate(() => navigator.userAgent);
  const proof = {
    ...receipt,
    source,
    assets,
    url,
    browser: { version: browser.version(), ua },
    opened,
    snapshot: { uri: snapshot.table_uri, version: snapshot.snapshot_version },
    first,
    localIpc,
    partialRanges,
    capability,
    wrongSnapshot,
    invalidSql,
    firstBinding,
    invalidBinding,
    nextBinding,
    reused,
    disposed,
    afterDispose,
    absent,
    served,
    progress: events.flatMap(({ progress }) => (progress ? [progress] : [])),
    fallbackEvents: 0,
  };
  const file = name === 'chromium' ? 'browser-receipt.json' : `browser-receipt-${name}.json`;
  writeFileSync(file, JSON.stringify(proof, null, 2) + '\n');
  console.log(
    `PASS ${name} ${browser.version()} at ${url}: v10 ${first.digest}, ${partialRanges.length} partial 206s`,
  );
} finally {
  await browser?.close();
  server.close();
}
