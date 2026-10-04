import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, test } from '@playwright/test';

const fixtureRoot = fileURLToPath(
  new URL('./fixtures/canonical-checkpoint-tail/', import.meta.url),
);
const manifest = JSON.parse(readFileSync(join(fixtureRoot, 'fixture-manifest.json'), 'utf8')) as {
  objects: Array<{ relative_path: string; sha256: string; size_bytes: number }>;
  oracle_sha256: string;
};
const oracleBytes = readFileSync(join(fixtureRoot, 'independent-oracle.json'));
const oracle = JSON.parse(oracleBytes.toString('utf8')) as {
  cases: Array<{
    id: string;
    expected_columns: string[];
    expected_rows: string[][];
    selection: 'Latest' | 'Version';
    sql: string;
    version: number;
  }>;
};
const objects = new Map(manifest.objects.map((object) => [object.relative_path, object] as const));

test('opens checkpoint-required Latest and exact versions through the served browser worker', async ({
  page,
  playwright,
}, testInfo) => {
  test.setTimeout(120_000);
  expect(createHash('sha256').update(oracleBytes).digest('hex')).toBe(manifest.oracle_sha256);
  for (const object of manifest.objects) {
    const bytes = readFileSync(join(fixtureRoot, 'table', object.relative_path));
    expect(bytes.byteLength, object.relative_path).toBe(object.size_bytes);
    expect(createHash('sha256').update(bytes).digest('hex'), object.relative_path).toBe(
      object.sha256,
    );
  }

  const persistentContext =
    testInfo.project.name === 'webkit'
      ? await playwright.webkit.launchPersistentContext(
          join(testInfo.outputDir, 'webkit-profile'),
          {
            baseURL: process.env.PLAYWRIGHT_BASE_URL ?? 'https://127.0.0.1:5173',
            ignoreHTTPSErrors: true,
          },
        )
      : undefined;
  const browserPage = persistentContext
    ? (persistentContext.pages()[0] ?? (await persistentContext.newPage()))
    : page;
  try {
    await browserPage.context().route('**/__canonical_checkpoint_fixture__/**', async (route) => {
      const path = new URL(route.request().url()).pathname;
      const missingPrefix = '/__canonical_checkpoint_fixture__/missing-tail/';
      const prefix = path.startsWith(missingPrefix)
        ? missingPrefix
        : '/__canonical_checkpoint_fixture__/table/';
      if (path === `${prefix}fixture-manifest.json`) {
        await route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify(
            prefix === missingPrefix
              ? {
                  ...manifest,
                  objects: manifest.objects.filter(
                    (object) => object.relative_path !== '_delta_log/00000000000000000006.json',
                  ),
                }
              : manifest,
          ),
        });
        return;
      }
      const relativePath = decodeURIComponent(path.slice(prefix.length));
      const object = objects.get(relativePath);
      if (!path.startsWith(prefix) || !object) {
        await route.fulfill({ status: 404 });
        return;
      }
      const bytes = readFileSync(join(fixtureRoot, 'table', relativePath));
      const requestedRange = route.request().headers()['range'];
      const range = requestedRange?.match(/^bytes=(\d+)-(\d*)$/);
      const start = range ? Number(range[1]) : 0;
      const end = range && range[2] ? Number(range[2]) : bytes.byteLength - 1;
      if ((requestedRange && !range) || start > end || end >= bytes.byteLength) {
        await route.fulfill({ status: 416 });
        return;
      }
      await route.fulfill({
        status: range ? 206 : 200,
        headers: {
          'accept-ranges': 'bytes',
          'content-length': String(end - start + 1),
          ...(range ? { 'content-range': `bytes ${start}-${end}/${bytes.byteLength}` } : {}),
          etag: `"${object.sha256}"`,
          'last-modified': 'Mon, 01 Jan 2024 00:00:00 GMT',
        },
        body: route.request().method() === 'HEAD' ? undefined : bytes.subarray(start, end + 1),
      });
    });

    await browserPage.goto('/');
    const latest = oracle.cases.find((item) => item.id === 'checkpoint-tail-latest-7');
    if (!latest) throw new Error('checkpoint-tail-latest-7 is missing from the oracle');
    const dataFile = manifest.objects.find(
      (object) => !object.relative_path.startsWith('_delta_log/'),
    );
    if (!dataFile) throw new Error('fixture has no ordinary Parquet file');
    const cases = [latest, ...oracle.cases.filter((item) => item !== latest)];
    const result = await browserPage.evaluate(
      async ({ cases, dataFile }) => {
        const sdk = await import(new URL('/src/axon-browser-sdk.ts', location.href).href);
        const worker = new Worker(new URL('/src/sandbox-query-worker.ts', location.href), {
          type: 'module',
        });
        const postedCommands: unknown[] = [];
        const client = sdk.createAxonBrowserClient({
          worker: {
            addEventListener: worker.addEventListener.bind(worker),
            removeEventListener: worker.removeEventListener.bind(worker),
            terminate: worker.terminate.bind(worker),
            postMessage(message: unknown): void {
              postedCommands.push(message);
              worker.postMessage(message);
            },
          },
        });
        const tableUri = new URL('/__canonical_checkpoint_fixture__/table/', location.href).href;
        const results = [];
        let missingTailError: string | null = null;
        let missingTailCode: string | null = null;
        let recoveredCount: string | null = null;
        try {
          for (const item of cases) {
            try {
              await client.openDeltaTable(
                'fixture',
                {
                  table_uri: tableUri,
                  snapshot_selection:
                    item.selection === 'Latest' ? 'latest' : { version: item.version },
                },
                { requestId: `checkpoint-open-${item.id}` },
              );
              const query = await client.query('fixture', item.sql, {
                requestId: `checkpoint-query-${item.id}`,
              });
              results.push({
                id: item.id,
                error: null,
                executedOn: query.response.executed_on,
                contentType: query.result.content_type,
                byteLength: query.result.bytes.byteLength,
                ipcBytes: Array.from(query.result.bytes),
                preview: query.preview,
              });
            } catch (error) {
              results.push({ id: item.id, error: String(error) });
              break;
            }
          }
          if (results.length === cases.length) {
            try {
              const encoded = dataFile.relative_path.split('/').map(encodeURIComponent).join('/');
              await client.openParquetDataset(
                'ordinary',
                {
                  table_uri: tableUri,
                  partition_column_types: {},
                  browser_compatibility: { capabilities: {} },
                  required_capabilities: { capabilities: {} },
                  files: [
                    {
                      path: dataFile.relative_path,
                      url: new URL(encoded, tableUri).href,
                      size_bytes: dataFile.size_bytes,
                      partition_values: {},
                    },
                  ],
                },
                { requestId: 'ordinary-parquet-open' },
              );
              const query = await client.query(
                'ordinary',
                'SELECT COUNT(*) AS row_count FROM ordinary',
                {
                  requestId: 'ordinary-parquet-query',
                },
              );
              results.push({
                id: 'ordinary-parquet',
                error: null,
                executedOn: query.response.executed_on,
                contentType: query.result.content_type,
                byteLength: query.result.bytes.byteLength,
                preview: query.preview,
              });
            } catch (error) {
              results.push({ id: 'ordinary-parquet', error: String(error) });
            }
          }
          if (results.length === cases.length + 1 && results[cases.length].error === null) {
            await client.dispose('fixture', { requestId: 'checkpoint-dispose' });
            try {
              await client.openDeltaTable(
                'fixture',
                {
                  table_uri: new URL(
                    '/__canonical_checkpoint_fixture__/missing-tail/',
                    location.href,
                  ).href,
                  snapshot_selection: 'latest',
                },
                { requestId: 'missing-tail-open' },
              );
              missingTailError = 'unexpected success';
            } catch (error) {
              missingTailError = String(error);
              missingTailCode =
                error instanceof sdk.AxonWorkerError
                  ? (error as { queryError: { code: string } }).queryError.code
                  : null;
            }
            if (missingTailError !== 'unexpected success') {
              await client.openDeltaTable(
                'fixture',
                { table_uri: tableUri, snapshot_selection: 'latest' },
                { requestId: 'checkpoint-reopen' },
              );
              const query = await client.query(
                'fixture',
                'SELECT COUNT(*) AS row_count FROM fixture',
                {
                  requestId: 'checkpoint-recovery-query',
                },
              );
              recoveredCount = String(query.preview?.rows[0]?.[0]);
            }
          }
        } finally {
          client.terminate();
        }
        return {
          postedCommands,
          tableUri,
          results,
          missingTailError,
          missingTailCode,
          recoveredCount,
        };
      },
      { cases, dataFile },
    );

    expect(result.results).toHaveLength(cases.length + 1);
    for (const [index, expected] of cases.entries()) {
      const open = result.postedCommands.find((command) =>
        JSON.stringify(command).includes(`checkpoint-open-${expected.id}`),
      );
      expect(open).toBeDefined();
      expect(JSON.stringify(open)).toContain(result.tableUri);
      expect(JSON.stringify(open)).not.toContain('active_files');
      expect(JSON.stringify(open)).not.toContain('activeFiles');
      const actual = result.results[index];
      expect(actual.id).toBe(expected.id);
      expect(actual.error).toBeNull();
      expect(actual.executedOn).toBe('browser_wasm');
      expect(actual.contentType).toBe('application/vnd.apache.arrow.stream');
      expect(actual.byteLength).toBeGreaterThan(0);
      expect(actual.preview?.columns).toEqual(expected.expected_columns);
      expect(
        actual.preview?.rows.map((row: Array<string | number | boolean | null>) => row.map(String)),
      ).toEqual(expected.expected_rows);
    }
    const ordinary = result.results[cases.length];
    expect(ordinary.id).toBe('ordinary-parquet');
    expect(ordinary.error).toBeNull();
    expect(ordinary.executedOn).toBe('browser_wasm');
    expect(ordinary.preview?.columns).toEqual(['row_count']);
    expect(ordinary.preview?.rows).toEqual([['1']]);
    await testInfo.attach('checkpoint-results', {
      body: Buffer.from(JSON.stringify(result)),
      contentType: 'application/json',
    });
    expect(result.missingTailError).toMatch(/^AxonWorkerError:/);
    expect(result.missingTailCode).toBe('execution_failed');
    expect(result.recoveredCount).toBe('4');
  } finally {
    await persistentContext?.close();
  }
});

for (const invalidAuthority of ['negative-version', 'off-root-url', 'oversized-object'] as const) {
  test(`rejects checkpoint ${invalidAuthority} before reading objects`, async ({
    page,
    playwright,
  }, testInfo) => {
    const persistentContext =
      testInfo.project.name === 'webkit'
        ? await playwright.webkit.launchPersistentContext(
            join(testInfo.outputDir, 'webkit-profile'),
            {
              baseURL: process.env.PLAYWRIGHT_BASE_URL ?? 'https://127.0.0.1:5173',
              ignoreHTTPSErrors: true,
            },
          )
        : undefined;
    const browserPage = persistentContext
      ? (persistentContext.pages()[0] ?? (await persistentContext.newPage()))
      : page;
    const prefix = `/__checkpoint_authority_boundary__/${invalidAuthority}/`;
    let objectRequests = 0;
    let escapedRequests = 0;
    try {
      await browserPage
        .context()
        .route('**/__checkpoint_authority_boundary__/**', async (route) => {
          const url = new URL(route.request().url());
          if (url.pathname === `${prefix}fixture-manifest.json`) {
            await route.fulfill({
              status: 200,
              contentType: 'application/json',
              body: JSON.stringify({
                ...manifest,
                objects: manifest.objects.map((object) => ({
                  ...object,
                  ...(invalidAuthority === 'off-root-url'
                    ? {
                        url: new URL(
                          `/__checkpoint_authority_boundary__/escaped/${object.relative_path
                            .split('/')
                            .map(encodeURIComponent)
                            .join('/')}`,
                          url.origin,
                        ).href,
                      }
                    : {}),
                  ...(invalidAuthority === 'oversized-object'
                    ? { size_bytes: 8 * 1024 * 1024 }
                    : {}),
                })),
              }),
            });
            return;
          }
          objectRequests++;
          const escaped = '/__checkpoint_authority_boundary__/escaped/';
          if (url.pathname.startsWith(escaped)) escapedRequests++;
          const relativePath = decodeURIComponent(
            url.pathname.slice(url.pathname.startsWith(escaped) ? escaped.length : prefix.length),
          );
          const object = objects.get(relativePath);
          await route.fulfill(
            object
              ? {
                  status: 200,
                  headers: { 'last-modified': 'Mon, 01 Jan 2024 00:00:00 GMT' },
                  body: readFileSync(join(fixtureRoot, 'table', relativePath)),
                }
              : { status: 404 },
          );
        });
      await browserPage.goto('/');
      const result = await browserPage.evaluate(
        async ({ tableUri, invalidAuthority }) => {
          const sdk = await import(new URL('/src/axon-browser-sdk.ts', location.href).href);
          const worker = new Worker(new URL('/src/sandbox-query-worker.ts', location.href), {
            type: 'module',
          });
          const client = sdk.createAxonBrowserClient({ worker });
          try {
            await client.openDeltaTable(
              'fixture',
              {
                table_uri: tableUri,
                snapshot_selection:
                  invalidAuthority === 'negative-version' ? { version: -1 } : 'latest',
              },
              { requestId: `invalid-authority-${invalidAuthority}` },
            );
            return { status: 'opened' };
          } catch (error) {
            return {
              status: 'error',
              code:
                error instanceof sdk.AxonWorkerError
                  ? (error as { queryError: { code: string } }).queryError.code
                  : null,
              message: String(error),
            };
          } finally {
            client.terminate();
          }
        },
        { tableUri: new URL(prefix, browserPage.url()).href, invalidAuthority },
      );
      expect(result).toMatchObject({ status: 'error', code: 'execution_failed' });
      expect(objectRequests).toBe(0);
      expect(escapedRequests).toBe(0);
    } finally {
      await persistentContext?.close();
    }
  });
}

test('rejects a V2 sidecar checkpoint with a present inline action and null path', async ({
  page,
  playwright,
}, testInfo) => {
  const persistentContext =
    testInfo.project.name === 'webkit'
      ? await playwright.webkit.launchPersistentContext(
          join(testInfo.outputDir, 'webkit-profile'),
          {
            baseURL: process.env.PLAYWRIGHT_BASE_URL ?? 'https://127.0.0.1:5173',
            ignoreHTTPSErrors: true,
          },
        )
      : undefined;
  const browserPage = persistentContext
    ? (persistentContext.pages()[0] ?? (await persistentContext.newPage()))
    : page;
  try {
    const malformedRoot = fileURLToPath(
      new URL('./fixtures/canonical-checkpoint-v2-malformed-inline/', import.meta.url),
    );
    const malformedManifest = JSON.parse(
      readFileSync(join(malformedRoot, 'fixture-manifest.json'), 'utf8'),
    ) as typeof manifest;
    const prefix = '/__checkpoint_malformed_inline__/';
    await browserPage.context().route('**/__checkpoint_malformed_inline__/**', async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path === `${prefix}fixture-manifest.json`) {
        await route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify(malformedManifest),
        });
        return;
      }
      const relativePath = decodeURIComponent(path.slice(prefix.length));
      const object = malformedManifest.objects.find(
        (entry) => entry.relative_path === relativePath,
      );
      await route.fulfill(
        object
          ? {
              status: 200,
              headers: { 'last-modified': 'Mon, 01 Jan 2024 00:00:00 GMT' },
              body: readFileSync(join(malformedRoot, 'table', relativePath)),
            }
          : { status: 404 },
      );
    });
    await browserPage.goto('/');
    const result = await browserPage.evaluate(async (tableUri) => {
      const sdk = await import(new URL('/src/axon-browser-sdk.ts', location.href).href);
      const worker = new Worker(new URL('/src/sandbox-query-worker.ts', location.href), {
        type: 'module',
      });
      const client = sdk.createAxonBrowserClient({ worker });
      try {
        await client.openDeltaTable(
          'fixture',
          { table_uri: tableUri, snapshot_selection: 'latest' },
          { requestId: 'malformed-inline-open' },
        );
        return { status: 'opened' };
      } catch (error) {
        return {
          status: 'error',
          code:
            error instanceof sdk.AxonWorkerError
              ? (error as { queryError: { code: string } }).queryError.code
              : null,
        };
      } finally {
        client.terminate();
      }
    }, new URL(prefix, browserPage.url()).href);
    expect(result).toMatchObject({ status: 'error', code: 'execution_failed' });
  } finally {
    await persistentContext?.close();
  }
});
