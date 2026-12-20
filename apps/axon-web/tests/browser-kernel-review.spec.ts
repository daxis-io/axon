import { expect, test, type Page, type Route } from '@playwright/test';
import { readFileSync, readdirSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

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

async function serveUnversionedR2(page: Page, tailLength: number, oversizedRecord = false) {
  const endpoint = 'https://axon-review-r2.example';
  const tableUri = 'r2://axon-review/table';
  const parquet = [...fixture].find(([path]) => !path.startsWith('_delta_log/'))![1];
  const json = (...actions: object[]) => Buffer.from(actions.map((a) => JSON.stringify(a)).join('\n') + '\n');
  const commitPath = (version: number) => `_delta_log/${String(version).padStart(20, '0')}.json`;
  const tail = json({
    commitInfo: { operation: 'WRITE', userMetadata: oversizedRecord ? 'x'.repeat(900 * 1024) : 'fixture' },
  });
  const log = new Map([
    [commitPath(0), json(
      { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
      { metaData: {
        id: '4d563966-0d74-453c-b5e1-e3a27fbb6345',
        format: { provider: 'parquet', options: {} },
        configuration: {},
        partitionColumns: [],
        schemaString: JSON.stringify({ type: 'struct', fields: [
          { name: 'id', type: 'long', nullable: true, metadata: {} },
          { name: 'value', type: 'string', nullable: true, metadata: {} },
        ] }),
      } },
      { add: { path: 'data.parquet', size: parquet.length, modificationTime: 1, partitionValues: {}, dataChange: true } },
    )],
    ...Array.from({ length: tailLength }, (_, index): [string, Buffer] => [commitPath(index + 1), tail]),
  ]);
  const fetched = new Set<string>();
  await page.context().route(`${endpoint}/table/**`, async (route) => {
    const path = new URL(route.request().url()).pathname.slice('/table/'.length);
    if (path === '_axon/public-delta-log-index.json') {
      await route.fulfill({
        json: {
          schema_version: 1,
          table_uri: tableUri,
          objects: [...log].map(([relative_path, bytes]) => ({ relative_path, size_bytes: bytes.length })),
        },
        headers: allowCrossOrigin,
      });
      return;
    }
    if (path === 'data.parquet') {
      await fulfillObject(route, parquet, '"r2-fixture-data"');
      return;
    }
    const bytes = log.get(path);
    if (!bytes) throw new Error(`unexpected object ${path}`);
    fetched.add(path);
    await fulfillObject(route, bytes);
  });
  return {
    endpoint,
    tableUri,
    fetched,
    totalBytes: [...log.values()].reduce((total, bytes) => total + bytes.length, 0),
  };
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

test('R2 opening beyond Kernel replay limits returns a typed refusal and retains the open table', async ({ page }) => {
  const { endpoint, tableUri, totalBytes } = await serveUnversionedR2(page, 38, true);
  expect(totalBytes).toBeGreaterThan(32 * 1024 * 1024);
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
      const query = await sdk.query('events', 'SELECT COUNT(*) AS n FROM events');
      return { initial, refusal, rows: query.preview?.rows };
    } finally {
      sdk.terminate();
    }
  }, { endpoint, tableUri });
  expect(proof.initial.location.resolved_snapshot_version).toBe(0);
  expect(proof.refusal).toMatchObject({
    code: 'resource_exhausted',
    message: expect.stringMatching(/(?:WorkUnits|MetadataAllocatedBytes) exhausted/),
    resource_details: { resource: 'snapshot_resolution', reason: 'quota_exceeded' },
  });
  expect(proof.rows).toEqual([['1']]);
});
