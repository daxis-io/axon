import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, test } from '@playwright/test';

for (const fixtureName of [
  'canonical-checkpoint-multipart',
  'canonical-checkpoint-partitioned',
  'canonical-checkpoint-v2-classic',
  'canonical-checkpoint-v2-inline',
  'canonical-checkpoint-v2-json-inline',
  'canonical-checkpoint-v2-sidecar',
  'canonical-checkpoint-v2-json-sidecar',
  'canonical-checkpoint-v2-json-sidecar-uuid',
  'canonical-checkpoint-v2-parquet-sidecar-tail',
  'canonical-checkpoint-v2-json-sidecar-tail',
  'canonical-checkpoint-v2-json-multi-sidecar-tail',
] as const) {
  const source = fixtureName.replace(/-uuid$/, '');
  const fixtureRoot = fileURLToPath(new URL(`./fixtures/${source}/`, import.meta.url));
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
  const overrides = new Map<string, Buffer>();
  const readObject = (path: string) =>
    overrides.get(path) ?? readFileSync(join(fixtureRoot, 'table', path));
  if (fixtureName.endsWith('-uuid')) {
    const sidecar = manifest.objects.find((o) =>
      o.relative_path.startsWith('_delta_log/_sidecars/'),
    )!;
    const checkpoint = manifest.objects.find((o) => o.relative_path.endsWith('.json'))!;
    const oldName = sidecar.relative_path.split('/').pop()!;
    const name = 'aec23d5c-e86d-4012-adcc-d4f08ad67230.parquet';
    overrides.set(`_delta_log/_sidecars/${name}`, readObject(sidecar.relative_path));
    sidecar.relative_path = `_delta_log/_sidecars/${name}`;
    const bytes = Buffer.from(
      readObject(checkpoint.relative_path).toString().replace(oldName, name),
    );
    overrides.set(checkpoint.relative_path, bytes);
    checkpoint.size_bytes = bytes.length;
    checkpoint.sha256 = createHash('sha256').update(bytes).digest('hex');
  }
  const objects = new Map(
    manifest.objects.map((object) => [object.relative_path, object] as const),
  );
  const routeRoot = `/__canonical_checkpoint_fixture__/${fixtureName}/`;
  const omittedRequiredObject = fixtureName.includes('multi-sidecar')
    ? manifest.objects
        .filter((object) => object.relative_path.startsWith('_delta_log/_sidecars/'))
        .at(-1)?.relative_path
    : fixtureName.endsWith('sidecar-tail')
      ? '_delta_log/00000000000000000006.json'
      : manifest.objects
          .filter(
            (object) =>
              object.relative_path.includes('.checkpoint.') ||
              object.relative_path.startsWith('_delta_log/_sidecars/'),
          )
          .at(-1)?.relative_path;
  const corruptRequiredPath = omittedRequiredObject;
  const corruptRequiredBytes = corruptRequiredPath
    ? Buffer.from(readObject(corruptRequiredPath))
    : undefined;
  if (corruptRequiredBytes) {
    const index = corruptRequiredPath?.endsWith('.parquet') ? corruptRequiredBytes.length - 1 : 0;
    corruptRequiredBytes[index] ^= 0xff;
  }
  const corruptRequiredSha256 = corruptRequiredBytes
    ? createHash('sha256').update(corruptRequiredBytes).digest('hex')
    : undefined;

  test(`opens ${fixtureName} without earlier JSON commits in the served worker`, async ({
    page,
    playwright,
  }, testInfo) => {
    test.setTimeout(120_000);
    let corruptObjectRequests = 0;
    let driftObjectRequests = 0;
    expect(createHash('sha256').update(oracleBytes).digest('hex')).toBe(manifest.oracle_sha256);
    for (const object of manifest.objects) {
      const bytes = readObject(object.relative_path);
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
      await browserPage.context().route(`**${routeRoot}**`, async (route) => {
        const missingPrefix = `${routeRoot}missing-checkpoint/`;
        const corruptPrefix = `${routeRoot}corrupt-required/`;
        const driftPrefix = `${routeRoot}drift-required/`;
        const tablePrefix = `${routeRoot}table/`;
        const path = new URL(route.request().url()).pathname;
        const prefix = path.startsWith(missingPrefix)
          ? missingPrefix
          : path.startsWith(corruptPrefix)
            ? corruptPrefix
            : path.startsWith(driftPrefix)
              ? driftPrefix
              : tablePrefix;
        if (path === `${prefix}fixture-manifest.json`) {
          await route.fulfill({
            status: 200,
            contentType: 'application/json',
            body: JSON.stringify(
              prefix === missingPrefix
                ? {
                    ...manifest,
                    objects: manifest.objects.filter(
                      (object) => object.relative_path !== omittedRequiredObject,
                    ),
                  }
                : prefix === corruptPrefix
                  ? {
                      ...manifest,
                      objects: manifest.objects.map((object) =>
                        object.relative_path === corruptRequiredPath
                          ? { ...object, sha256: corruptRequiredSha256 }
                          : object,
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
        const bytes =
          (prefix === corruptPrefix || prefix === driftPrefix) &&
          relativePath === corruptRequiredPath
            ? corruptRequiredBytes!
            : readObject(relativePath);
        if (
          prefix === corruptPrefix &&
          relativePath === corruptRequiredPath &&
          route.request().method() !== 'HEAD'
        )
          corruptObjectRequests++;
        if (
          prefix === driftPrefix &&
          relativePath === corruptRequiredPath &&
          route.request().method() !== 'HEAD'
        )
          driftObjectRequests++;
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
            etag: `"${(prefix === corruptPrefix || prefix === driftPrefix) && relativePath === corruptRequiredPath ? corruptRequiredSha256 : object.sha256}"`,
            'last-modified': 'Mon, 01 Jan 2024 00:00:00 GMT',
          },
          body: route.request().method() === 'HEAD' ? undefined : bytes.subarray(start, end + 1),
        });
      });

      await browserPage.goto('/');
      const result = await browserPage.evaluate(
        async ({ cases, routeRoot }) => {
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
          const tableUri = new URL(`${routeRoot}table/`, location.href).href;
          const results = [];
          let missingCheckpointCode: string | null = null;
          let recoveredCount: string | null = null;
          let corruptRequiredCode: string | null = null;
          let driftRequiredCode: string | null = null;
          let driftRequiredMessage: string | null = null;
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
                  { requestId: `multipart-open-${item.id}` },
                );
                const query = await client.query('fixture', item.sql, {
                  requestId: `multipart-query-${item.id}`,
                });
                results.push({
                  id: item.id,
                  error: null,
                  executedOn: query.response.executed_on,
                  contentType: query.result.content_type,
                  ipcBytes: Array.from(query.result.bytes),
                  preview: query.preview,
                });
              } catch (error) {
                results.push({ id: item.id, error: String(error) });
                break;
              }
            }
            if (results.length === cases.length) {
              await client.dispose('fixture', { requestId: 'multipart-dispose' });
              try {
                await client.openDeltaTable(
                  'fixture',
                  {
                    table_uri: new URL(`${routeRoot}missing-checkpoint/`, location.href).href,
                    snapshot_selection: 'latest',
                  },
                  { requestId: 'multipart-missing-part-open' },
                );
                missingCheckpointCode = 'unexpected_success';
              } catch (error) {
                missingCheckpointCode =
                  error instanceof sdk.AxonWorkerError
                    ? (error as { queryError: { code: string } }).queryError.code
                    : String(error);
              }
              if (missingCheckpointCode !== 'unexpected_success') {
                await client.openDeltaTable(
                  'fixture',
                  { table_uri: tableUri, snapshot_selection: 'latest' },
                  { requestId: 'multipart-reopen' },
                );
                const query = await client.query(
                  'fixture',
                  'SELECT COUNT(*) AS row_count FROM fixture',
                  {
                    requestId: 'multipart-recovery-query',
                  },
                );
                recoveredCount = String(query.preview?.rows[0]?.[0]);
              }
              await client.dispose('fixture', { requestId: 'multipart-corrupt-dispose' });
              try {
                await client.openDeltaTable(
                  'fixture',
                  {
                    table_uri: new URL(`${routeRoot}corrupt-required/`, location.href).href,
                    snapshot_selection: 'latest',
                  },
                  { requestId: 'multipart-corrupt-open' },
                );
                await client.query('fixture', 'SELECT id, value FROM fixture ORDER BY id', {
                  requestId: 'multipart-corrupt-query',
                });
                corruptRequiredCode = 'unexpected_success';
              } catch (error) {
                corruptRequiredCode =
                  error instanceof sdk.AxonWorkerError
                    ? (error as { queryError: { code: string } }).queryError.code
                    : String(error);
              }
              try {
                await client.openDeltaTable(
                  'drift_fixture',
                  {
                    table_uri: new URL(`${routeRoot}drift-required/`, location.href).href,
                    snapshot_selection: 'latest',
                  },
                  { requestId: 'multipart-drift-open' },
                );
                driftRequiredCode = 'unexpected_success';
              } catch (error) {
                driftRequiredCode =
                  error instanceof sdk.AxonWorkerError
                    ? (error as { queryError: { code: string } }).queryError.code
                    : String(error);
                driftRequiredMessage = String(error);
              }
            }
          } finally {
            client.terminate();
          }
          return {
            postedCommands,
            tableUri,
            results,
            missingCheckpointCode,
            recoveredCount,
            corruptRequiredCode,
            driftRequiredCode,
            driftRequiredMessage,
          };
        },
        { cases: oracle.cases, routeRoot },
      );

      expect(result.results).toHaveLength(oracle.cases.length);
      for (const [index, expected] of oracle.cases.entries()) {
        const open = result.postedCommands.find((command) =>
          JSON.stringify(command).includes(`multipart-open-${expected.id}`),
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
        expect(actual.preview?.columns).toEqual(expected.expected_columns);
        expect(
          actual.preview?.rows.map((row: Array<string | number | boolean | null>) =>
            row.map(String),
          ),
        ).toEqual(expected.expected_rows);
      }
      expect(result.missingCheckpointCode).toBe(
        fixtureName === 'canonical-checkpoint-multipart' ||
          fixtureName === 'canonical-checkpoint-partitioned' ||
          fixtureName.includes('sidecar')
          ? 'execution_failed'
          : 'invalid_request',
      );
      expect(result.recoveredCount).toBe(
        String(oracle.cases.find((item) => item.selection === 'Latest')?.expected_rows.length),
      );
      expect(result.corruptRequiredCode).toBe('execution_failed');
      expect(result.driftRequiredCode).toBe('execution_failed');
      expect(result.driftRequiredMessage).toContain('checkpoint object failed its pinned digest');
      expect(corruptObjectRequests).toBeGreaterThan(0);
      expect(driftObjectRequests).toBeGreaterThan(0);
      await testInfo.attach('checkpoint-results', {
        body: Buffer.from(JSON.stringify(result)),
        contentType: 'application/json',
      });
    } finally {
      await persistentContext?.close();
    }
  });
}

test('cancels a checkpoint open while a sidecar fetch is pending', async ({
  page,
  playwright,
}, testInfo) => {
  const fixtureRoot = fileURLToPath(
    new URL('./fixtures/canonical-checkpoint-v2-json-sidecar/', import.meta.url),
  );
  const manifest = JSON.parse(readFileSync(join(fixtureRoot, 'fixture-manifest.json'), 'utf8')) as {
    objects: Array<{ relative_path: string; sha256: string; size_bytes: number }>;
  };
  const sidecar = manifest.objects.find((object) =>
    object.relative_path.startsWith('_delta_log/_sidecars/'),
  );
  expect(sidecar).toBeDefined();
  const prefix = '/__canonical_checkpoint_cancel__/table/';
  let sidecarRequested!: () => void;
  const requestPending = new Promise<void>((resolve) => {
    sidecarRequested = resolve;
  });
  let releaseSidecar!: () => void;
  const sidecarGate = new Promise<void>((resolve) => {
    releaseSidecar = resolve;
  });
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
  let open: Promise<{ status: string; code?: string }> | undefined;
  try {
    await browserPage.context().route('**/__canonical_checkpoint_cancel__/**', async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path === `${prefix}fixture-manifest.json`) {
        await route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify(manifest),
        });
        return;
      }
      const relativePath = decodeURIComponent(path.slice(prefix.length));
      const object = manifest.objects.find((entry) => entry.relative_path === relativePath);
      if (!path.startsWith(prefix) || !object) {
        await route.fulfill({ status: 404 });
        return;
      }
      if (object.relative_path === sidecar!.relative_path) {
        sidecarRequested();
        await sidecarGate;
      }
      await route.fulfill({
        status: 200,
        headers: { 'last-modified': 'Mon, 01 Jan 2024 00:00:00 GMT' },
        body: readFileSync(join(fixtureRoot, 'table', relativePath)),
      });
    });
    await browserPage.goto('/');
    open = browserPage.evaluate(async (tableUri) => {
      const sdk = await import(new URL('/src/axon-browser-sdk.ts', location.href).href);
      const worker = new Worker(new URL('/src/sandbox-query-worker.ts', location.href), {
        type: 'module',
      });
      const terminals: Array<{ opened?: { request_id: string }; error?: { request_id: string } }> =
        [];
      worker.addEventListener('message', (event) => {
        if (event.data.opened || event.data.error) terminals.push(event.data);
      });
      const client = sdk.createAxonBrowserClient({ worker });
      const scope = globalThis as typeof globalThis & {
        cancelCheckpointOpen?: () => void;
        finishCheckpointCancellation?: () => Promise<{
          lateOpened: number;
          errorTerminals: number;
          recoveredCount: string;
        }>;
        cleanupCheckpointCancellation?: () => void;
      };
      scope.cancelCheckpointOpen = () => client.cancelQuery('blocked-sidecar-open');
      scope.cleanupCheckpointCancellation = () => {
        client.terminate();
        delete scope.cancelCheckpointOpen;
        delete scope.finishCheckpointCancellation;
        delete scope.cleanupCheckpointCancellation;
      };
      scope.finishCheckpointCancellation = async () => {
        try {
          await client.openDeltaTable(
            'recovered',
            { table_uri: tableUri, snapshot_selection: 'latest' },
            { requestId: 'recovered-sidecar-open' },
          );
          const query = await client.query('recovered', 'SELECT COUNT(*) FROM recovered', {
            requestId: 'recovered-sidecar-query',
          });
          return {
            lateOpened: terminals.filter(
              (event) => event.opened?.request_id === 'blocked-sidecar-open',
            ).length,
            errorTerminals: terminals.filter(
              (event) => event.error?.request_id === 'blocked-sidecar-open',
            ).length,
            recoveredCount: String(query.preview?.rows[0]?.[0]),
          };
        } finally {
          scope.cleanupCheckpointCancellation?.();
        }
      };
      try {
        await client.openDeltaTable(
          'fixture',
          { table_uri: tableUri, snapshot_selection: 'latest' },
          { requestId: 'blocked-sidecar-open' },
        );
        return { status: 'opened' };
      } catch (error) {
        return {
          status: 'error',
          code:
            error instanceof sdk.AxonWorkerError
              ? (error as { queryError: { code: string } }).queryError.code
              : String(error),
        };
      }
    }, new URL(prefix, browserPage.url()).href);
    await requestPending;
    await browserPage.evaluate(() => {
      (
        globalThis as typeof globalThis & { cancelCheckpointOpen: () => void }
      ).cancelCheckpointOpen();
    });
    const result = await Promise.race([
      open,
      new Promise<{ status: string }>((resolve) =>
        setTimeout(() => resolve({ status: 'timed_out' }), 5000),
      ),
    ]);
    expect(result).toMatchObject({ status: 'error', code: 'execution_failed' });
    releaseSidecar();
    const recovery = await browserPage.evaluate(() =>
      (
        globalThis as typeof globalThis & {
          finishCheckpointCancellation: () => Promise<{
            lateOpened: number;
            errorTerminals: number;
            recoveredCount: string;
          }>;
        }
      ).finishCheckpointCancellation(),
    );
    expect(recovery).toEqual({ lateOpened: 0, errorTerminals: 1, recoveredCount: '5' });
    await testInfo.attach('checkpoint-cancellation', {
      body: Buffer.from(JSON.stringify({ result, recovery })),
      contentType: 'application/json',
    });
  } finally {
    releaseSidecar();
    await open?.catch(() => undefined);
    await browserPage
      .evaluate(() =>
        (
          globalThis as typeof globalThis & { cleanupCheckpointCancellation?: () => void }
        ).cleanupCheckpointCancellation?.(),
      )
      .catch(() => undefined);
    await persistentContext?.close();
  }
});
