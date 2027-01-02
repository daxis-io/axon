import { expect, test, type Page, type Route } from '@playwright/test';
import { cpSync, readFileSync, readdirSync, statSync, utimesSync, writeFileSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

import { commitPath, indexPath, largeR2History, r2Index } from './fixtures/browser-kernel-r2/tables.ts';

const fixtureRoot = fileURLToPath(
  new URL('./fixtures/canonical-checkpoint-v2-json-sidecar-tail/table/', import.meta.url),
);
const fixture = new Map(
  readdirSync(fixtureRoot, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map(({ parentPath, name }) => {
      const path = join(parentPath, name);
      return [relative(fixtureRoot, path), readFileSync(path)];
    }),
);
const allowCrossOrigin = {
  'access-control-allow-origin': '*',
  'access-control-allow-headers': 'range,if-match,if-range',
  'access-control-expose-headers': 'etag,content-range,last-modified,content-length',
};

async function fulfillObject(route: Route, bytes: Buffer, etag?: string): Promise<void> {
  const headers = { ...allowCrossOrigin, ...(etag ? { etag } : {}) };
  if (route.request().method() === 'OPTIONS') {
    await route.fulfill({ status: 204, headers });
    return;
  }
  const range = /^bytes=(\d+)-(\d*)$/.exec(route.request().headers().range ?? '');
  if (!range) {
    await route.fulfill({ body: bytes, headers });
    return;
  }
  const first = Number(range[1]);
  const last = range[2] ? Number(range[2]) : bytes.length - 1;
  await route.fulfill({
    status: 206,
    headers: { ...headers, 'content-range': `bytes ${first}-${last}/${bytes.length}` },
    body: bytes.subarray(first, last + 1),
  });
}

test('explicit public checkpoint opens through the log prefix and range reads data', async ({ page }) => {
  const endpoint = 'https://axon-review.s3.us-east-1.amazonaws.com';
  const table = new Map(fixture);
  // Replay a V2 checkpoint in the admitted feature set. The original checkpoint is
  // exercised separately with its deletion-vector requirements intact.
  for (const [path, bytes] of table) {
    if (!path.includes('.checkpoint.') || !path.endsWith('.json')) continue;
    const actions = bytes.toString().trimEnd().split('\n').map((line) => {
      const action = JSON.parse(line);
      if (action.protocol) {
        action.protocol.readerFeatures = action.protocol.readerFeatures.filter(
          (name: string) => name !== 'deletionVectors',
        );
        action.protocol.writerFeatures = action.protocol.writerFeatures.filter(
          (name: string) => name !== 'deletionVectors',
        );
      }
      if (action.metaData) delete action.metaData.configuration['delta.enableDeletionVectors'];
      return JSON.stringify(action);
    });
    table.set(path, Buffer.from(actions.join('\n') + '\n'));
  }

  for (let index = 0; index < 66; index++) {
    table.set(`unused/part-${index}.parquet`, Buffer.from([0]));
  }
  const prefixes: string[] = [];
  const reads: Array<{ path: string; range?: string }> = [];
  await page.context().route(`${endpoint}/**`, async (route) => {
    const url = new URL(route.request().url());
    const prefix = url.searchParams.get('prefix');
    const etag = '"checkpoint-fixture"';
    if (prefix !== null) {
      prefixes.push(prefix);
      const entries = [...table].filter(([path]) => `table/${path}`.startsWith(prefix));
      const contents = entries.slice(0, 65).map(([path, bytes]) =>
        `<Contents><Key>table/${path}</Key><Size>${bytes.length}</Size><ETag>${etag}</ETag></Contents>`,
      ).join('');
      await route.fulfill({
        headers: allowCrossOrigin,
        body: `<ListBucketResult><IsTruncated>${entries.length > 65}</IsTruncated>${contents}</ListBucketResult>`,
      });
      return;
    }
    const path = decodeURIComponent(url.pathname.slice('/table/'.length));
    const bytes = table.get(path);
    if (!bytes) throw new Error(`unexpected object ${path}`);
    if (route.request().method() === 'GET') {
      reads.push({ path, range: route.request().headers().range });
    }
    await fulfillObject(route, bytes, etag);
  });

  await page.goto('/');
  const proof = await page.evaluate(async (endpoint) => {
    const { createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
    const sdk = createAxonBrowserClient({
      workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
    });
    try {
      const opened = await sdk.openDeltaTable('events', {
        table_uri: `${endpoint}/table/`,
        public_storage: {
          provider: 's3',
          region: 'us-east-1',
          table_uri: 's3://axon-review/table',
        },
        snapshot_selection: { version: 7 },
      });
      const result = await sdk.query('events', 'SELECT id, value FROM events ORDER BY id');
      return { opened, rows: result.preview?.rows };
    } finally {
      sdk.terminate();
    }
  }, endpoint);
  expect(proof.opened).toEqual({ name: 'events', request_id: expect.any(String) });
  expect(proof.rows).toEqual([1, 2, 3, 4, 5].map((id) => [String(id), `value_${id}`]));
  expect(prefixes).toEqual(['table/_delta_log/']);
  expect(reads.some(({ path }) => path.startsWith('_delta_log/_sidecars/'))).toBe(true);
  expect(reads.filter(({ path }) => !path.startsWith('_delta_log/')).every(({ range }) => range)).toBe(true);
});

test('an unmodified DV-enabled V2 checkpoint is refused on the ordinary editor and SDK paths', async ({ page }) => {
  await page.goto('/');
  const results = await page.evaluate(async (entries) => {
    const { openLocalDeltaTableFromFileList } = await import('../src/services/local-delta.ts');
    const { createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
    const sdk = createAxonBrowserClient({
      workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
    });
    const files = entries.map(([path, text]) => {
      const bytes = Uint8Array.from(atob(text), (char) => char.charCodeAt(0));
      const file = new File([bytes], path.split('/').at(-1)!);
      Object.defineProperty(file, 'webkitRelativePath', { value: `table/${path}` });
      return file;
    });
    const report = async (opening: Promise<unknown>) => {
      try {
        await opening;
        return { opened: true };
      } catch (error) {
        const reason = error as { message: string; code?: string; queryError?: { code: string } };
        return { message: reason.message, code: reason.code ?? reason.queryError?.code };
      }
    };
    try {
      const editor = await report(openLocalDeltaTableFromFileList(files));
      const installedPath = await report(sdk.openDeltaLocation('events', {
        source: { kind: 'local_files', files },
      }));
      return { editor, installedPath };
    } finally {
      sdk.terminate();
    }
  }, [...fixture].map(([path, bytes]) => [path, bytes.toString('base64')]));
  expect(results.editor).toMatchObject({
    code: 'unsupported_delta_feature',
    message: /deletion vectors/i,
  });
  expect(results.installedPath).toMatchObject({
    code: 'unsupported_feature',
    message: /deletion_vectors/i,
  });
});

test('ordinary local folders open, pin and refuse through Kernel alone', async ({ page }) => {
  const root = fileURLToPath(new URL('../public/fixtures/prod-like/table/', import.meta.url));
  const table = readdirSync(root, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map(({ parentPath, name }) => {
      const path = join(parentPath, name);
      return [relative(root, path), readFileSync(path).toString('base64')];
    });
  const isCommit = ([path]: string[]) => /^_delta_log\/\d{20}\.json$/.test(path);
  const upToCheckpoint = table.filter((file) => !isCommit(file));
  // A later commit that Kernel refuses must not affect an earlier pinned version.
  const unsupported = [
    ...table,
    [
      commitPath(4),
      Buffer.from(
        JSON.stringify({
          protocol: {
            minReaderVersion: 3,
            minWriterVersion: 7,
            readerFeatures: ['rowTracking'],
            writerFeatures: ['rowTracking'],
          },
        }),
      ).toString('base64'),
    ],
  ];
  await page.goto('/');
  const results = await page.evaluate(
    async (cases) => {
      const { openLocalDeltaTableFromFileList } = await import('../src/services/local-delta.ts');
      const outcomes = [];
      for (const { entries, snapshotVersion } of cases) {
        const files = entries.map(([path, text]) => {
          const bytes = Uint8Array.from(atob(text), (char) => char.charCodeAt(0));
          const file = new File([bytes], path.split('/').at(-1)!);
          Object.defineProperty(file, 'webkitRelativePath', { value: `folder/${path}` });
          return file;
        });
        try {
          const runtime = await openLocalDeltaTableFromFileList(files, { snapshotVersion });
          const metadata = runtime.catalogMetadata;
          outcomes.push({
            name: runtime.tableName,
            version: Number(runtime.descriptor.snapshotVersion),
            protocol: [metadata.minReaderVersion, metadata.minWriterVersion],
            columns: metadata.columns.map(({ name }) => name),
            partitions: metadata.partitionColumns,
            history: runtime.commits.map(({ v }) => v),
          });
        } catch (error) {
          const { code, message } = error as { code?: string; message: string };
          outcomes.push({ code, message });
        }
      }
      return outcomes;
    },
    [
      { entries: table },
      { entries: upToCheckpoint },
      { entries: unsupported, snapshotVersion: 1 },
      { entries: unsupported },
    ],
  );
  const selected = {
    name: 'axon_prod_like_fixture',
    protocol: [1, 2],
    columns: ['id', 'category', 'value'],
    partitions: ['category'],
  };
  expect(results).toEqual([
    { ...selected, version: 3, history: [3, 2, 1, 0] },
    { ...selected, version: 2, history: [] },
    { ...selected, version: 1, history: [1, 0] },
    {
      code: 'unsupported_delta_feature',
      message: 'table protocol/features are outside JSON operation tasks',
    },
  ]);
});

test('the bundled SDK worker opens a named local table and keeps it after a refusal', async ({ page }) => {
  const root = fileURLToPath(new URL('../public/fixtures/prod-like/table/', import.meta.url));
  const table = readdirSync(root, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map(({ parentPath, name }) => {
      const path = join(parentPath, name);
      return [relative(root, path), readFileSync(path).toString('base64')];
    });
  const unsupported = JSON.stringify({
    protocol: {
      minReaderVersion: 3,
      minWriterVersion: 7,
      readerFeatures: ['rowTracking'],
      writerFeatures: ['rowTracking'],
    },
  });
  await page.goto('/');
  const result = await page.evaluate(
    async ({ table, commit, unsupported }) => {
      const { createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
      const sdk = createAxonBrowserClient({
        workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
      });
      const local = (path: string, body: BlobPart) => {
        const file = new File([body], path.split('/').at(-1)!);
        Object.defineProperty(file, 'webkitRelativePath', { value: `folder/${path}` });
        return file;
      };
      const files = table.map(([path, text]) =>
        local(path, Uint8Array.from(atob(text), (char) => char.charCodeAt(0))),
      );
      const count = async () =>
        (await sdk.query('events', 'SELECT COUNT(*) AS n FROM events')).preview?.rows;
      try {
        await sdk.openDeltaLocation('events', { source: { kind: 'local_files', files } });
        const before = await count();
        const refusal = await sdk
          .openDeltaLocation('events', {
            source: { kind: 'local_files', files: [...files, local(commit, unsupported)] },
          })
          .then(
            () => 'opened',
            (error: { queryError?: { code: string } }) => error.queryError?.code,
          );
        return { before, refusal, after: await count() };
      } finally {
        sdk.terminate();
      }
    },
    { table, commit: commitPath(4), unsupported },
  );
  expect(result).toEqual({ before: [['4']], refusal: 'unsupported_feature', after: [['4']] });
});

// A folder input gives Files that read the disk, so these replace a data file behind an open table.
// The new file also holds `score`, which the old one lacks and the declared schema has. Each file is
// replaced between queries. Nothing here forces a change between the first footer read of a query
// and its scan. An engine test covers the footer check that guards that gap.
for (const queriedBefore of [false, true]) {
  for (const sameTime of [false, true]) {
    const when = queriedBefore ? 'after a query' : 'before the first query';
    const change = sameTime ? 'the same size and modification time' : 'the same size';
    test(`a local data file replaced ${when} with ${change} never reads as nulls`, async ({
      page,
      browserName,
    }, testInfo) => {
      test.skip(browserName !== 'chromium', 'Playwright folder uploads can stall elsewhere.');
      const conformance = new URL('../../../tests/conformance/delta-schema-changes/', import.meta.url);
      const folder = testInfo.outputPath('table');
      cpSync(fileURLToPath(new URL('added-column/', conformance)), folder, { recursive: true });
      const replacement = readFileSync(new URL('hidden-column/part-v0.parquet', conformance));
      // Pad between the data and the footer, which leaves the old file valid at the new size.
      const dataFile = join(folder, 'part-v0.parquet');
      const old = readFileSync(dataFile);
      const footer = old.length - 8 - old.readUInt32LE(old.length - 8);
      const padding = Buffer.alloc(replacement.length - old.length);
      writeFileSync(dataFile, Buffer.concat([old.subarray(0, footer), padding, old.subarray(footer)]));
      const commit = join(folder, commitPath(0));
      const log = readFileSync(commit, 'utf8');
      const resized = log.replace(`"size":${old.length}`, `"size":${replacement.length}`);
      expect(resized).not.toBe(log);
      writeFileSync(commit, resized);
      const modified = new Date('2026-01-01T00:00:00Z');
      utimesSync(dataFile, modified, modified);

      await page.goto('/');
      await page.evaluate(() => {
        const input = document.createElement('input');
        input.type = 'file';
        input.webkitdirectory = true;
        input.id = 'disk-folder';
        document.body.append(input);
      });
      await page.locator('#disk-folder').setInputFiles(folder);
      await page.evaluate(async () => {
        const { createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
        const sdk = createAxonBrowserClient({
          workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
        });
        const files = [...document.querySelector<HTMLInputElement>('#disk-folder')!.files!];
        await sdk.openDeltaLocation('events', { source: { kind: 'local_files', files } });
        Object.assign(window, {
          querySchemaChange: (sql: string) =>
            sdk.query('events', sql).then(
              (result) => ({ rows: result.preview?.rows }),
              (error: Error) => ({ error: error.message }),
            ),
        });
      });
      const query = (sql: string): Promise<{ rows?: unknown[][]; error?: string }> =>
        page.evaluate(
          (text) =>
            (
              window as unknown as {
                querySchemaChange: (sql: string) => Promise<{ rows?: unknown[][]; error?: string }>;
              }
            ).querySchemaChange(text),
          sql,
        );
      const all = 'SELECT id, score FROM events ORDER BY id';
      const added = [['4', 40], ['5', null], ['6', 60]];
      if (queriedBefore) {
        expect(await query(all)).toEqual({ rows: [['1', null], ['2', null], ['3', null], ...added] });
      }

      writeFileSync(dataFile, replacement);
      if (sameTime) utimesSync(dataFile, modified, modified);
      expect(statSync(dataFile).mtimeMs === modified.getTime()).toBe(sameTime);

      const outcomes = [];
      for (const [sql, rows] of [
        [all, [['1', 10], ['2', 20], ['3', 30], ...added]],
        ['SELECT id FROM events WHERE score IS NULL', [['5']]],
        ['SELECT COUNT(score) FROM events', [['5']]],
      ] as const) {
        const outcome = await query(sql);
        outcomes.push(outcome);
        // The browser cannot notice a change that keeps the time, so the query must succeed. It may
        // refuse to read a file with a new time, and no other error is expected.
        if (sameTime || outcome.error === undefined) expect(outcome, sql).toEqual({ rows });
        else expect(outcome.error, sql).toMatch(/^browser fetch for 'blob:[^']+' failed: /);
      }
      testInfo.annotations.push({ type: 'outcome', description: JSON.stringify(outcomes) });
    });
  }
}

async function serveUnversionedR2(
  page: Page,
  tailLength: number,
  options: { largeRecords?: boolean; oversizedObject?: boolean; weightedWork?: boolean; replaceOnReread?: boolean } = {},
) {
  const endpoint = 'https://axon-review-r2.example';
  const tableUri = 'r2://axon-review/table';
  const { logs: log, data } = largeR2History(tailLength, options.largeRecords ?? false);
  if (options.oversizedObject) log.set(commitPath(1), Buffer.from(JSON.stringify({
    commitInfo: { userMetadata: 'x'.repeat(5 * 1024 * 1024) },
  }) + '\n'));
  if (options.weightedWork) {
    // The pinned Kernel charges a slow-path work unit per JSON escape even when
    // commitInfo is projected away. These 4.8M escapes alone exceed 4M units.
    const escaped = Buffer.from(JSON.stringify({
      commitInfo: { userMetadata: '\\'.repeat(400_000) },
    }) + '\n');
    expect(escaped.length).toBeLessThan(1024 * 1024);
    for (let version = 1; version <= tailLength; version++) log.set(commitPath(version), escaped);
  }
  let dataGets = 0;
  let logGets = 0;
  let logBytes = 0;
  const logReads = new Map<string, number>();
  const changed = new Set<string>();
  const fetched = new Set<string>();
  await page.context().route(`${endpoint}/table/**`, async (route) => {
    const path = new URL(route.request().url()).pathname.slice('/table/'.length);
    if (path === indexPath) {
      await route.fulfill({
        json: r2Index(tableUri, log),
        headers: allowCrossOrigin,
      });
      return;
    }
    if (path === 'data.parquet') {
      if (route.request().method() === 'GET') dataGets++;
      await fulfillObject(route, data.get(path)!, '"r2-fixture-data"');
      return;
    }
    let bytes = log.get(path);
    if (!bytes) throw new Error(`unexpected object ${path}`);
    fetched.add(path);
    if (route.request().method() === 'GET') {
      logGets++;
      logBytes += bytes.length;
      const reads = (logReads.get(path) ?? 0) + 1;
      logReads.set(path, reads);
      if (options.replaceOnReread && reads > 1 && path !== commitPath(0)) {
        bytes = Buffer.from(bytes);
        const offset = bytes.indexOf('xxxxxxxx');
        if (offset < 0) throw new Error(`expected projected payload in ${path}`);
        bytes[offset] = 'y'.charCodeAt(0);
        changed.add(path);
      }
    }
    await fulfillObject(route, bytes);
  });
  return {
    endpoint,
    tableUri,
    fetched,
    changed,
    traffic: () => ({ logGets, logBytes, dataGets }),
    totalBytes: [...log.values()].reduce((total, bytes) => total + bytes.length, 0),
  };
}

const staleR2Publication =
  'public R2 Delta log index is stale or incomplete for the requested snapshot; republish the table index after all Delta log objects';
const unavailableLogIdentity =
  'Delta log object identity could not be verified without a valid exposed strong ETag';
const r2IdentityGuidance =
  'public R2 Delta log object identity could not be verified. Ensure the response includes a valid strong ETag and exposes it through CORS.';

for (const scenario of [
  {
    name: 'changed strong ETag',
    headers: { etag: '"v2"' },
    status: 200,
    stream: null,
    pulls: 0,
    raw: 'Delta log object identity changed between manifest and read',
    editor: staleR2Publication,
  },
  {
    name: 'CORS-hidden strong ETag',
    headers: { 'access-control-expose-headers': 'content-length' },
    status: 200,
    stream: 'unread',
    pulls: 0,
    raw: unavailableLogIdentity,
    editor: r2IdentityGuidance,
  },
  {
    name: 'malformed exposed ETag',
    headers: { etag: '"bad tag"' },
    status: 200,
    stream: 'unread',
    pulls: 0,
    raw: unavailableLogIdentity,
    editor: r2IdentityGuidance,
  },
  {
    name: 'body larger than the listed size',
    headers: {},
    status: 200,
    stream: 'oversized',
    pulls: 1,
    raw: 'Delta log object size changed between manifest and read',
    editor: staleR2Publication,
  },
  {
    name: 'partial response with an unreadable body',
    headers: {},
    status: 206,
    stream: 'unread',
    pulls: 0,
    raw: 'Delta log full-object request expected HTTP 200 OK, got 206 Partial Content',
    editor: 'public R2 Delta snapshot resolution failed; verify runtime compatibility and retry',
  },
] as const) {
  test(`R2 Kernel editor rejects a ${scenario.name}`, async ({ page }) => {
    const endpoint = 'https://axon-review-r2.example';
    const tableUri = 'r2://axon-review/table';
    const { logs } = largeR2History(0);
    const commit = commitPath(0);
    const bytes = logs.get(commit)!;
    const index = r2Index(tableUri, logs);
    const requests: Array<{ path: string; range?: string }> = [];
    await page.context().route(`${endpoint}/table/**`, async (route) => {
      const path = new URL(route.request().url()).pathname.slice('/table/'.length);
      requests.push({ path, range: route.request().headers().range });
      if (path === indexPath) {
        await route.fulfill({
          headers: allowCrossOrigin,
          json: { ...index, objects: index.objects.map((object) => ({ ...object, etag: '"v1"' })) },
        });
        return;
      }
      expect(path).toBe(commit);
      await route.fulfill({
        status: scenario.status,
        headers: { ...allowCrossOrigin, etag: '"v1"', ...scenario.headers },
        body: bytes,
      });
    });

    await page.goto('/');
    const proof = await page.evaluate(
      async ({ endpoint, tableUri, commit, size, stream }) => {
        const { default: init, resolve_delta_snapshot_from_manifest: resolve } =
          await import('../src/wasm/axon_web_wasm.js');
        const { resolveKernelSnapshot } = await import('../src/kernel-snapshot.ts');
        const { resolvePublicObjectStorageDescriptor } =
          await import('../src/services/object-storage.ts');
        await init();
        const originalFetch = globalThis.fetch;
        let pulls = 0;
        let raw: unknown;
        globalThis.fetch = async (input, init) => {
          const response = await originalFetch(input, init);
          if (!stream || response.url !== `${endpoint}/table/${commit}`) return response;
          const body = new ReadableStream<Uint8Array>(
            {
              pull(controller) {
                pulls++;
                if (stream === 'oversized' && pulls === 1) {
                  controller.enqueue(new Uint8Array(size + 1));
                } else {
                  controller.error(new Error('unexpected bounded log body read'));
                }
              },
            },
            { highWaterMark: 0 },
          );
          const instrumented = new Response(body, {
            status: response.status,
            headers: response.headers,
          });
          Object.defineProperty(instrumented, 'url', { value: response.url });
          return instrumented;
        };
        try {
          const editor = await resolvePublicObjectStorageDescriptor({
            provider: 'r2',
            endpoint,
            tableUri,
            resolveDeltaSnapshotFromManifest: async (...args) => {
              try {
                return await resolveKernelSnapshot(resolve, ...args);
              } catch (error) {
                raw = JSON.parse(String(error));
                throw error;
              }
            },
          }).then(
            () => null,
            (error: { code: string; message: string }) => ({
              code: error.code,
              message: error.message,
            }),
          );
          return { raw, editor, pulls };
        } finally {
          globalThis.fetch = originalFetch;
        }
      },
      { endpoint, tableUri, commit, size: bytes.length, stream: scenario.stream },
    );
    expect(proof).toEqual({
      raw: { code: 'object_store_protocol', target: 'browser_wasm', message: scenario.raw },
      editor: { code: 'public_storage_access_failed', message: scenario.editor },
      pulls: scenario.pulls,
    });
    expect(requests).toEqual([{ path: indexPath }, { path: commit }]);
  });
}

test('R2 index without ETags opens and scans the latest snapshot', async ({ page }) => {
  const { endpoint, tableUri, fetched } = await serveUnversionedR2(page, 1);
  await page.goto('/');
  const proof = await page.evaluate(async ({ endpoint, tableUri }) => {
    const { createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
    const sdk = createAxonBrowserClient({
      workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
    });
    try {
      const opened = await sdk.openDeltaLocation('events', {
        source: { kind: 'public_object_storage', provider: 'r2', tableUri, endpoint },
      });
      const query = await sdk.query('events', 'SELECT COUNT(*) AS n FROM events');
      return { opened, rows: query.preview?.rows };
    } finally {
      sdk.terminate();
    }
  }, { endpoint, tableUri });
  expect(proof.opened.snapshot_reader).toBe('delta_kernel');
  expect(proof.opened.location.resolved_snapshot_version).toBe(1);
  expect(proof.rows).toEqual([['1']]);
  expect(fetched.size).toBe(2);
});

test('R2 no-ETag v38 replays under the shipping Kernel limits', async ({ page }) => {
  test.setTimeout(90_000);
  const { endpoint, tableUri, totalBytes, traffic } = await serveUnversionedR2(page, 38, { largeRecords: true });
  expect(totalBytes).toBe(35_023_392);
  await page.goto('/');
  const proof = await page.evaluate(async ({ endpoint, tableUri }) => {
    const { createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
    const sdk = createAxonBrowserClient({
      workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
    });
    const source = { kind: 'public_object_storage', provider: 'r2', tableUri, endpoint } as const;
    const count = async () => (await sdk.query('events', 'SELECT COUNT(*) AS n FROM events')).preview?.rows;
    try {
      const initial = await sdk.openDeltaLocation('events', { source, snapshotVersion: 0 });
      const pinnedRows = await count();
      const latest = await sdk.openDeltaLocation('events', { source });
      return { initial, pinnedRows, latest, rows: await count() };
    } finally {
      sdk.terminate();
    }
  }, { endpoint, tableUri });
  expect(proof.initial.snapshot_reader).toBe('delta_kernel');
  expect(proof.initial.location.resolved_snapshot_version).toBe(0);
  expect(proof.pinnedRows).toEqual([['1']]);
  expect(proof.latest.snapshot_reader).toBe('delta_kernel');
  expect(proof.latest.location.resolved_snapshot_version).toBe(38);
  expect(proof.rows).toEqual([['1']]);
  expect(traffic().logBytes).toBeGreaterThanOrEqual(totalBytes);
  console.log('R2 v38 source worker traffic', traffic());
});


for (const input of ['oversized object', 'weighted work', 'changed log identity'] as const) {
test(`R2 ${input} refusal preserves the pinned registration`, async ({ page }) => {
  test.setTimeout(90_000);
  const { endpoint, tableUri, traffic, changed, totalBytes } = await serveUnversionedR2(
    page,
    input === 'oversized object' ? 1 : input === 'weighted work' ? 12 : 38,
    {
      largeRecords: input === 'changed log identity',
      oversizedObject: input === 'oversized object',
      weightedWork: input === 'weighted work',
      replaceOnReread: input === 'changed log identity',
    },
  );
  if (input === 'weighted work') expect(totalBytes).toBeLessThan(10 * 1024 * 1024);
  await page.goto('/');
  const proof = await page.evaluate(async ({ endpoint, tableUri }) => {
    const { AxonWorkerError, createAxonBrowserClient } = await import('../src/axon-browser-sdk.ts');
    const sdk = createAxonBrowserClient({
      workerUrl: new URL('/src/sandbox-query-worker.ts', location.href),
    });
    const source = { kind: 'public_object_storage', provider: 'r2', tableUri, endpoint } as const;
    try {
      const initial = await sdk.openDeltaLocation('events', { source, snapshotVersion: 0 });
      let refusal;
      try {
        await sdk.openDeltaLocation('events', { source });
      } catch (error) {
        if (!(error instanceof AxonWorkerError)) throw error;
        refusal = error.queryError;
      }
      return { initial, refusal };
    } finally {
      (window as unknown as { retainedR2: typeof sdk }).retainedR2 = sdk;
    }
  }, { endpoint, tableUri });
  expect(proof.initial.location.resolved_snapshot_version).toBe(0);
  if (input === 'changed log identity') {
    expect(proof.refusal).toMatchObject({
      code: 'object_store_protocol',
      message: 'Delta log content changed between reads without a strong ETag',
    });
    expect(changed.size).toBeGreaterThan(0);
  } else {
    expect(proof.refusal).toMatchObject({
      code: 'resource_exhausted',
      resource_details: { resource: 'snapshot_resolution', reason: 'quota_exceeded' },
    });
    const message = proof.refusal?.message;
    if (input === 'weighted work') {
      const charge = /^WorkUnits exhausted: limit 4000000, observed (\d+)$/.exec(message ?? '');
      expect(charge).not.toBeNull();
      expect(Number(charge?.[1])).toBeGreaterThan(4_000_000);
      expect(traffic().logGets).toBeGreaterThan(1);
    } else {
      expect(message).toMatch(/^ReadPayloadBytes exhausted: limit 4194304, observed \d+$/);
    }
  }
  expect(traffic().dataGets).toBe(0);
  const rows = await page.evaluate(async () => {
    const { retainedR2 } = window as unknown as { retainedR2: import('../src/axon-browser-sdk.ts').AxonBrowserClient };
    try {
      return (await retainedR2.query('events', 'SELECT COUNT(*) AS n FROM events')).preview?.rows;
    } finally {
      retainedR2.terminate();
    }
  });
  expect(rows).toEqual([['1']]);
});
}
