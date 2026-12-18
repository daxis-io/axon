import { createHash, randomBytes } from 'node:crypto';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, readFile, rename, symlink, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { expect, test, type TestInfo } from '@playwright/test';
import { Type, tableFromIPC } from '@uwdata/flechette';
import { createServer } from 'vite';

const path = '/private/v1/authorized-count';
const sql = 'SELECT COUNT(*) AS row_count FROM axon_table';
const nativeBinary = process.env.AXON_HANDOFF_BIN;
if (!nativeBinary)
  throw new Error('Set AXON_HANDOFF_BIN to the built axon-orders-revenue executable.');
const binary = resolve(nativeBinary);
const browserModule = '/tests/authorized-handoff/browser.ts' as './browser.ts';
const commit0 = '_delta_log/00000000000000000000.json';
const commit1 = '_delta_log/00000000000000000001.json';
const part0 = 'part-00000-517f5d32-9c95-48e8-82b4-0229cc194867-c000.snappy.parquet';

function sha(bytes: Buffer | string) {
  return createHash('sha256').update(bytes).digest('hex');
}

async function capture(testInfo: TestInfo) {
  const dir = testInfo.outputPath('delta');
  await mkdir(resolve(dir, '_delta_log'), { recursive: true });
  const original = resolve('../../dist-exec/crates/scan-leaf/tests/data/table-without-dv-small');
  const log = await readFile(resolve(original, commit0));
  const part = await readFile(resolve(original, part0));
  await writeFile(resolve(dir, commit0), log);
  await writeFile(resolve(dir, part0), part);
  const active = sha(JSON.stringify([0, [[part0, part.length, sha(part)]]]));
  const manifestJson = JSON.stringify([
    { byte_size: log.length, path: commit0, sha256: sha(log) },
    { byte_size: part.length, path: part0, sha256: sha(part) },
  ]);
  return { dir, log, part, active, manifest: sha(manifestJson), manifestJson };
}

async function advance({ dir, log, part }: Awaited<ReturnType<typeof capture>>) {
  const part1 = 'new-data.parquet';
  const add = log
    .toString()
    .split('\n')
    .find((line) => line.startsWith('{"add":'))!
    .replace(part0, part1);
  const next = Buffer.from(add + '\n');
  await writeFile(resolve(dir, commit1), next);
  await writeFile(resolve(dir, part1), part);
  return [
    [commit0, [...log]],
    [commit1, [...next]],
    [part0, [...part]],
    [part1, [...part]],
  ] satisfies [string, number[]][];
}

async function provision(
  testInfo: TestInfo,
  fixture: Awaited<ReturnType<typeof capture>>,
  name: string,
  caps: { max_scan_bytes?: number; max_arrow_ipc_bytes?: number } = {},
) {
  const dir = testInfo.outputPath(name);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const bearer = randomBytes(32).toString('hex');
  const profile = {
    port: 0,
    bearer_sha256: sha(bearer),
    source_directory: fixture.dir,
    manifest_json: fixture.manifestJson,
    binding: {
      execution_id: 'authorized-count',
      enforcement_owner: 'test-owner',
      scope_id: 'principal-in-workspace-1',
      policy_decision_id: 'decision-1',
      resource: {
        connection_id: 'axon-connection://brokered-delta/test',
        provider_namespace: 'axon.brokered-delta/v1',
        provider_object_id: 'count-fixture',
      },
      table_uri: 's3://owner/fixture',
      delta_version: 0,
      active_snapshot_sha256: fixture.active,
      manifest_sha256: fixture.manifest,
    },
    deadline_at_ms: Date.now() + 40_000,
    max_scan_bytes: 64 * 1024,
    max_arrow_ipc_bytes: 1024,
    ...caps,
  };
  const bytes = JSON.stringify(profile);
  const file = resolve(dir, 'profile.json');
  await writeFile(file, bytes, { mode: 0o600 });
  return { file, sha256: sha(bytes), profile, bearer };
}

async function start({ file, sha256 }: Awaited<ReturnType<typeof provision>>) {
  const child = spawn(binary, ['--authorized-handoff', file, sha256]);
  const lines = createInterface({ input: child.stdout });
  const abort = AbortSignal.timeout(5000);
  const [address] = (await Promise.race([
    once(lines, 'line', { signal: abort }),
    once(child, 'exit').then(([code]) => {
      throw new Error('Ingress exited with status ' + code);
    }),
  ])) as [string];
  const endpoint = 'http://' + address;
  return {
    endpoint,
    async close() {
      const exited = once(child, 'close');
      child.kill();
      await exited;
    },
  };
}

function requestFor({ profile }: Awaited<ReturnType<typeof provision>>) {
  return {
    binding: structuredClone(profile.binding),
    deadline_at_ms: Date.now() + 8000,
    sql,
    max_scan_bytes: 65536,
    max_arrow_ipc_bytes: 1024,
  };
}

async function post(endpoint: string, bearer: string, request: ReturnType<typeof requestFor>) {
  return fetch(endpoint + path, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json' },
    body: JSON.stringify(request),
    redirect: 'error',
  });
}

test('browser provider and native placement return the same pinned count after v1 commits', async ({
  page,
}, testInfo) => {
  const fixture = await capture(testInfo);
  const grant = await provision(testInfo, fixture, 'owner');
  const objects = await advance(fixture);
  const ingress = await start(grant);
  const web = await createServer({
    configFile: false,
    server: { host: '127.0.0.1', port: 0, proxy: { [path]: ingress.endpoint } },
    plugins: [
      {
        name: 'authorized-handoff-test-page',
        configureServer(server) {
          server.middlewares.use('/handoff-test', (_req, res) => {
            res.setHeader('Content-Type', 'text/html');
            res.end('<!doctype html><title>Authorized count</title>');
          });
        },
      },
    ],
  });
  try {
    await web.listen();
    await page.goto(web.resolvedUrls!.local[0] + 'handoff-test');
    const local = await page.evaluate(
      async ({ module, objects }) => (await import(module)).browserCounts(objects),
      { module: browserModule, objects },
    );
    expect(local.current).toMatchObject({
      status: 'done',
      executed_on: 'browser_wasm',
      snapshot_version: 1,
      result: { rows: [['20']] },
    });
    expect(local.pinned).toMatchObject({
      status: 'done',
      executed_on: 'browser_wasm',
      snapshot_version: 0,
      result: { rows: [['10']] },
    });
    expect(local.schema).toEqual({
      name: 'row_count',
      typeId: Type.Int,
      bitWidth: 64,
      signed: true,
      nullable: false,
    });

    const args = {
      endpoint: path,
      deadline: Date.now() + 8000,
      bearer: grant.bearer,
      active: fixture.active,
      manifest: fixture.manifest,
    };
    const run = (
      input: typeof args & { reason?: 'denied' | 'other_owner'; snapshotVersion?: number },
    ) =>
      page.evaluate(async ({ module, input }) => (await import(module)).handoffCount(input), {
        module: browserModule,
        input,
      });
    const sent: string[] = [];
    page.on('request', (request) => {
      if (request.url().endsWith(path) && request.method() === 'POST') sent.push(request.url());
    });
    expect(await run({ ...args, reason: 'denied' })).toEqual({
      code: 'access_denied',
      resolutions: 1,
    });
    expect(await run({ ...args, reason: 'other_owner' })).toEqual({
      code: 'access_denied',
      resolutions: 1,
    });
    expect(await run({ ...args, endpoint: '/absent' })).toEqual({
      code: 'route_unavailable',
      resolutions: 1,
    });
    expect(await run({ ...args, snapshotVersion: 1 })).toEqual({
      code: 'snapshot_mismatch',
      resolutions: 1,
    });
    expect(sent).toEqual([]);
    const response = page.waitForResponse((response) => response.url().endsWith(path));
    expect(await run(args)).toMatchObject({
      resolutions: 1,
      outcome: {
        status: 'done',
        executed_on: 'native',
        snapshot_version: 0,
        result: { columns: [{ name: 'row_count', type: 'int64' }], rows: [['10']] },
      },
    });
    expect(sent).toHaveLength(1);
    const wire = await response;
    const raw = tableFromIPC(new Uint8Array(await wire.body()), { useBigInt: true });
    const [{ name, type, nullable }] = raw.schema.fields;
    expect(type.typeId).toBe(Type.Int);
    if (type.typeId !== Type.Int) throw new Error('Expected an integer count');
    expect({
      name,
      nullable,
      typeId: type.typeId,
      bitWidth: type.bitWidth,
      signed: type.signed,
    }).toEqual(local.schema);
    expect(raw.getChildAt(0)?.at(0)).toBe(10n);
    expect(Number(wire.headers()['x-axon-leaf-invocations'])).toBeGreaterThan(0);
    expect(Number(wire.headers()['x-axon-native-invocations'])).toBeGreaterThan(0);
    expect(wire.headers()['x-axon-snapshot-version']).toBe('0');
    expect(wire.headers()['x-axon-snapshot-manifest']).toBe(fixture.manifest);
    expect(Number(wire.headers()['x-axon-scan-bytes'])).toBeGreaterThan(
      fixture.log.length + fixture.part.length,
    );
  } finally {
    await web.close();
    await ingress.close();
  }

  const restarted = await start(grant);
  try {
    const replay = await post(restarted.endpoint, grant.bearer, requestFor(grant));
    expect(await replay.json()).toEqual({ error: 'execution_used' });
  } finally {
    await restarted.close();
  }
});

test('receiver refuses forged scope, snapshot, unsupported SQL and an expired transit deadline before work', async () => {
  const testInfo = test.info();
  const fixture = await capture(testInfo);
  const grant = await provision(testInfo, fixture, 'owner');
  const ingress = await start(grant);
  try {
    const send = (request: ReturnType<typeof requestFor>, bearer = grant.bearer) =>
      post(ingress.endpoint, bearer, request);
    expect(await (await send(requestFor(grant), '0'.repeat(64))).json()).toEqual({
      error: 'access_denied',
    });
    const scope = requestFor(grant);
    scope.binding.scope_id = 'another-workspace';
    expect(await (await send(scope)).json()).toEqual({ error: 'scope_mismatch' });
    const pin = requestFor(grant);
    pin.binding.delta_version = 1;
    expect(await (await send(pin)).json()).toEqual({ error: 'snapshot_mismatch' });
    const unsupported = requestFor(grant);
    unsupported.sql = 'SELECT * FROM axon_table';
    expect(await (await send(unsupported)).json()).toEqual({ error: 'unsupported_shape' });
    const expired = requestFor(grant);
    expired.deadline_at_ms = Date.now() - 1;
    expect(await (await send(expired)).json()).toEqual({ error: 'deadline_exceeded' });
    expect((await send(requestFor(grant))).ok).toBe(true);
  } finally {
    await ingress.close();
  }
});

for (const scenario of ['read', 'owner-read', 'changed-source', 'symlink'] as const) {
  test('receiver enforces ' + scenario + ' before releasing a result', async () => {
    const testInfo = test.info();
    const fixture = await capture(testInfo);
    const grant = await provision(
      testInfo,
      fixture,
      'owner',
      scenario === 'owner-read'
        ? { max_scan_bytes: fixture.log.length + fixture.part.length + 1 }
        : {},
    );
    if (scenario === 'symlink') {
      const outside = testInfo.outputPath('outside.parquet');
      await rename(resolve(fixture.dir, part0), outside);
      await symlink(outside, resolve(fixture.dir, part0));
    }
    if (scenario === 'changed-source') {
      fixture.part[10] ^= 1;
      await writeFile(resolve(fixture.dir, part0), fixture.part);
    }
    const ingress = await start(grant);
    try {
      const request = requestFor(grant);
      if (scenario === 'read') {
        request.max_scan_bytes = fixture.log.length + fixture.part.length + 1;
      }
      const result = await post(ingress.endpoint, grant.bearer, request);
      expect(result.ok).toBe(false);
      expect(await result.json()).toEqual({
        error: {
          read: 'read_limit_exceeded',
          'owner-read': 'read_limit_exceeded',
          'changed-source': 'snapshot_mismatch',
          symlink: 'snapshot_mismatch',
        }[scenario],
      });
    } finally {
      await ingress.close();
    }
  });
}

test('impossible output caps are refused before the grant is consumed', async () => {
  const testInfo = test.info();
  const fixture = await capture(testInfo);
  const grant = await provision(testInfo, fixture, 'owner');
  const ingress = await start(grant);
  try {
    for (const cap of [
      { max_arrow_ipc_bytes: 64 },
      { max_preview_string_bytes: 0 },
      { max_result_rows: 0 },
    ]) {
      const response = await post(ingress.endpoint, grant.bearer, { ...requestFor(grant), ...cap });
      expect(await response.json()).toEqual({ error: 'output_limit_exceeded' });
    }
    expect((await post(ingress.endpoint, grant.bearer, requestFor(grant))).ok).toBe(true);
  } finally {
    await ingress.close();
  }
});
