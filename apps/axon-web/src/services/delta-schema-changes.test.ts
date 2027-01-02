import { createHash } from 'node:crypto';
import { resolveObjectURL } from 'node:buffer';
import { readFileSync } from 'node:fs';
import { clone, create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { IDBFactory } from 'fake-indexeddb';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

// How the standard browser engine reads Delta tables whose columns change partway through their
// history, through the two paths the web app uses.
//
// Covered: the app's own table resolution (`resolveBrowserExecuteInput`), which replays the log in
// the compiled WASM; the descriptor its query session sends to the worker (`getSession`); and the
// open and query calls of the compiled WASM session. Bypassed: the worker threads and their
// messages (`openTable` below repeats the one call the child worker makes), the editor, and real
// storage (fetch is answered from memory).
//
// The fixtures are described in tests/conformance/delta-schema-changes/README.md.
vi.mock('../wasm/axon_web_wasm.js', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../wasm/axon_web_wasm.js')>();
  actual.initSync({
    module: readFileSync(new URL('../wasm/axon_web_wasm_bg.wasm', import.meta.url)),
  });
  return { ...actual, default: async () => actual };
});

import type { BrowserHttpSnapshotDescriptor } from '../axon-browser-sdk.ts';
import {
  BrowserHttpSnapshotDescriptorSchema,
  ResolvedBrowserReadSchema,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { ExecutionTarget } from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import { previewRows, runSqlStream } from '../wasm-query-session-test-harness.ts';
import { SandboxQuerySession } from '../wasm/axon_web_wasm.js';
import { canonicalTableForQuerySource } from './canonical-table-identity.ts';
import {
  SCHEMA_CHANGE_ROOT,
  comparableRows,
  schemaChangeFiles,
  schemaChangeVersions,
  scoreQueries,
} from './delta-schema-changes-fixture.ts';
import { openLocalDeltaTableFromFileList, releaseLocalDeltaObjectUrls } from './local-delta.ts';
import { clearPublicObjectStorageRuntimeCache } from './object-storage.ts';
import { browserQueryRequest } from './query-pagination.ts';
import type { QueryTableSource } from './query-source.ts';
import {
  deriveCatalogTable,
  discardQuerySession,
  getCurrentSession,
  getSession,
  resolveBrowserExecuteInput,
} from './query.ts';

const ORIGIN = 'https://axon-fixture.s3.us-east-1.amazonaws.com/';
const TABLE_URI = 's3://axon-fixture/table';
const STRONG_ETAG = '"fixture"';
const PUBLISHED_SOURCE = {
  kind: 'object_store_table_root',
  provider: 's3',
  catalogName: 'public',
  schemaName: 'default',
  tableName: 't',
  tableUri: TABLE_URI,
  storage: TABLE_URI,
  region: 'us-east-1',
} as const;
const MAPPED_REFUSAL = 'table protocol/features are outside JSON operation tasks';
const NO_SCORE = /No field named score/;
// The versions to open, and the expected.json entry that each must match.
const ALL_VERSIONS = [
  [0, 0],
  [1, 1],
  [2, 2],
  [undefined, 2],
] as const;

let published = new Map<string, Buffer<ArrayBuffer>>();
let dataEtag: string | undefined;
const openSessions: SandboxQuerySession[] = [];

beforeEach(() => {
  dataEtag = STRONG_ETAG;
  vi.stubGlobal('indexedDB', new IDBFactory());
  vi.stubGlobal('localStorage', { getItem: () => null, setItem() {}, removeItem() {} });
  vi.stubGlobal('location', { search: '', href: 'https://axon.invalid/' });
  // The WASM takes its timers from `window` and needs a browser's numeric timer IDs.
  const nodeSetTimeout = setTimeout;
  vi.stubGlobal('setTimeout', (run: () => void, ms?: number) => Number(nodeSetTimeout(run, ms)));
  vi.stubGlobal('window', globalThis);
  vi.stubGlobal(
    'Worker',
    class {
      addEventListener() {}
      removeEventListener() {}
      postMessage() {}
      terminate() {}
    },
  );
  vi.stubGlobal('fetch', fetchFromMemory);
});

afterEach(() => {
  for (const session of openSessions.splice(0)) session.free();
  discardQuerySession();
  releaseLocalDeltaObjectUrls();
  clearPublicObjectStorageRuntimeCache();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

it('has fixture files that match their recorded SHA-256', () => {
  const sums = readFileSync(new URL('SHA256SUMS', SCHEMA_CHANGE_ROOT), 'utf8').trimEnd();
  const lines = sums.split('\n').map((line) => line.split('  '));
  expect(lines).toHaveLength(34);
  for (const [sha256, file] of lines) {
    const bytes = readFileSync(new URL(file!, SCHEMA_CHANGE_ROOT));
    expect(createHash('sha256').update(bytes).digest('hex'), file).toBe(sha256);
  }
});

describe('published Delta tables in the standard browser engine', () => {
  it.each([false, true])(
    'fill an added column with nulls for old rows (log statistics: %s)',
    async (withStats) => {
      const versions = schemaChangeVersions('added-column');
      for (const [version, expected] of ALL_VERSIONS) {
        const descriptor = await publishedDescriptor('added-column', version, withStats);
        expect(descriptor.kernel_schema).toBeDefined();
        const query = await openTable(descriptor);
        await expectAllRows(query, versions[expected]!.schema, versions[expected]!.rows);
        if (expected === 0) await expect(query('SELECT score FROM t')).rejects.toThrow(NO_SCORE);
        else await expectScoreQueries(query, versions[expected]!.rows);
      }
    },
  );

  it('hide a physical column at version 0 that the table does not declare', async () => {
    for (const withStats of [false, true])
      await expectHidesUndeclaredColumn(
        await openTable(await publishedDescriptor('hidden-column', 0, withStats)),
      );
  });

  // Delta resolves an unmapped column by name, so the values already in the old file are correct
  // once the table declares `score`.
  it('read existing values by name once their column is declared', async () => {
    const versions = schemaChangeVersions('hidden-column');
    for (const [version, expected] of ALL_VERSIONS.slice(1)) {
      const query = await openTable(await publishedDescriptor('hidden-column', version));
      await expectAllRows(query, versions[expected]!.schema, versions[expected]!.rows);
      await expectScoreQueries(query, versions[expected]!.rows);
    }
  });

  it.each(['name', 'id'])('refuse every version of a %s-mapped table', async (mode) => {
    const resolve = vi.spyOn(
      await import('../wasm/axon_web_wasm.js'),
      'resolve_delta_snapshot_from_manifest',
    );
    for (const version of [0, 1, 2, 3, 4, 5, 6, undefined]) {
      await expect(publishedDescriptor(`column-mapping-${mode}`, version)).rejects.toThrow(
        'Public object-storage resolution was unavailable.',
      );
      expect(resolve.mock.lastCall![2]).toBe(version);
      // The app hides the reason, so read it from the resolver.
      await expect(resolve.mock.results.at(-1)!.value).rejects.toContain(MAPPED_REFUSAL);
    }
  });
});

describe('conditions for filling in an added column', () => {
  const version = 2;

  it.each([
    ['no ETag', undefined],
    ['a weak ETag', 'W/"fixture"'],
  ])('refuses old files with %s', async (_name, etag) => {
    dataEtag = etag;
    for (const added of [1, 2]) {
      const query = await openTable(await publishedDescriptor('added-column', added));
      for (const [sql] of scoreQueries('t', []))
        await expect(query(sql)).rejects.toThrow('requires a strong identity');
    }
  });

  it('refuses a column that is not at the end of the schema', async () => {
    const query = await openTable(
      await withSchema(version, ([id, name, score]) => [id!, score!, name!]),
    );
    for (const [sql] of scoreQueries('t', []))
      await expect(query(sql)).rejects.toThrow('does not match the selected Kernel schema');
  });

  it('refuses an added column that is not nullable', async () => {
    const query = await openTable(
      await withSchema(version, ([id, name, score]) => [
        id!,
        name!,
        { ...score!, nullable: false },
      ]),
    );
    for (const [sql] of scoreQueries('t', []))
      await expect(query(sql)).rejects.toThrow('does not match the selected Kernel schema');
  });

  it('refuses mixed old and new files without the Kernel schema', async () => {
    const descriptor = await publishedDescriptor('added-column', 2);
    const query = await openTable({ ...descriptor, kernel_schema: undefined });
    for (const [sql] of scoreQueries('t', []))
      await expect(query(sql)).rejects.toThrow('contained a schema mismatch');
  });

  // This describes the engine, not the app, which refuses to open a table without the Kernel schema.
  // Without it the engine can only take the columns from the Parquet files.
  it('uses only the columns of the old files if the caller omits the Kernel schema', async () => {
    const descriptor = await publishedDescriptor('added-column', 1);
    const query = await openTable({ ...descriptor, kernel_schema: undefined });
    const { schema, rows } = schemaChangeVersions('added-column')[0]!;
    await expectAllRows(query, schema, rows);
    await expect(query('SELECT score FROM t')).rejects.toThrow(NO_SCORE);
  });

  it('is not left to the files if the app has no Kernel schema', async () => {
    await publishedDescriptor('added-column', version);
    const source = { ...PUBLISHED_SOURCE, snapshot: version };
    const state = getCurrentSession(source)!;
    const unregistered = clone(BrowserHttpSnapshotDescriptorSchema, state.contractDescriptor!);
    const read = create(ResolvedBrowserReadSchema, {
      descriptor: { descriptor: { case: 'snapshot', value: unregistered } },
    });
    await expect(getSession(source, read)).rejects.toThrow('omitted its Kernel schema');
  });

  // A blob URL has no ETag, so the engine relies on the browser's file snapshot and on reading the
  // footer again. The other conditions hold.
  it('applies to local files, except for the ETag', async () => {
    const local = await localDescriptor('added-column', version);
    const schema = JSON.parse(local.kernel_schema!) as { fields: SchemaField[] };
    const [id, name, score] = schema.fields;
    for (const fields of [
      [id, score, name],
      [id, name, { ...score, nullable: false }],
    ]) {
      const query = await openTable({
        ...local,
        kernel_schema: JSON.stringify({ ...schema, fields }),
      });
      for (const [sql] of scoreQueries('t', []))
        await expect(query(sql)).rejects.toThrow('does not match the selected Kernel schema');
    }
  });
});

describe('local Delta folders in the standard browser engine', () => {
  it('read the version before the added column', async () => {
    const { schema, rows } = schemaChangeVersions('added-column')[0]!;
    const query = await openTable(await localDescriptor('added-column', 0));
    await expectAllRows(query, schema, rows);
    await expect(query('SELECT score FROM t')).rejects.toThrow(NO_SCORE);
  });

  it('fill an added column with nulls for old rows', async () => {
    const versions = schemaChangeVersions('added-column');
    for (const [version, expected] of ALL_VERSIONS.slice(1)) {
      const query = await openTable(await localDescriptor('added-column', version));
      await expectAllRows(query, versions[expected]!.schema, versions[expected]!.rows);
      await expectScoreQueries(query, versions[expected]!.rows);
    }
  });

  it('hide a physical column at version 0 that the table does not declare', async () => {
    await expectHidesUndeclaredColumn(await openTable(await localDescriptor('hidden-column', 0)));
  });

  // Delta resolves an unmapped column by name, so the values already in the old file are correct
  // once the table declares `score`.
  it('read existing values by name once their column is declared', async () => {
    const versions = schemaChangeVersions('hidden-column');
    for (const [version, expected] of ALL_VERSIONS.slice(1)) {
      const query = await openTable(await localDescriptor('hidden-column', version));
      await expectAllRows(query, versions[expected]!.schema, versions[expected]!.rows);
      await expectScoreQueries(query, versions[expected]!.rows);
    }
  });

  it.each(['name', 'id'])('refuse every version of a %s-mapped table', async (mode) => {
    const resolve = vi.spyOn(
      await import('../wasm/axon_web_wasm.js'),
      'resolve_delta_snapshot_from_manifest',
    );
    for (const version of [0, 1, 2, 3, 4, 5, 6, undefined]) {
      resolve.mockClear();
      await expect(localDescriptor(`column-mapping-${mode}`, version)).rejects.toMatchObject({
        name: 'LocalDeltaError',
        code: 'unsupported_delta_feature',
        message: MAPPED_REFUSAL,
      });
      expect(resolve.mock.calls.map((call) => call[2])).toEqual([version]);
    }
  });
});

type Query = (sql: string) => Promise<{ columns: string[]; rows: unknown[][] }>;

async function openTable(descriptor: BrowserHttpSnapshotDescriptor): Promise<Query> {
  const session = new SandboxQuerySession();
  openSessions.push(session);
  // As `openResolvedSnapshot` in sandbox-query-child-worker.ts.
  const { kernel_schema, ...snapshot } = descriptor;
  await session.open_delta_table('t', JSON.stringify(snapshot), kernel_schema);
  const table = {
    name: 't',
    tableUri: snapshot.table_uri,
    snapshotVersion: snapshot.snapshot_version,
  };
  return async (sql) => {
    const terminal = await runSqlStream(session, table, sql);
    return { rows: previewRows(terminal), columns: terminal.preview!.columns };
  };
}

async function expectAllRows(query: Query, schema: [string, string][], rows: unknown[][]) {
  const actual = await query('SELECT * FROM t');
  expect(actual.columns).toEqual(schema.map(([name]) => name));
  expect(comparableRows(actual.rows)).toEqual(comparableRows(rows));
}

async function expectScoreQueries(query: Query, rows: (number | string | null)[][]) {
  for (const [sql, expected] of scoreQueries('t', rows))
    expect(comparableRows((await query(sql)).rows), sql).toEqual(comparableRows(expected));
}

async function expectHidesUndeclaredColumn(query: Query) {
  const { schema, rows } = schemaChangeVersions('hidden-column')[0]!;
  await expectAllRows(query, schema, rows);
  for (const [sql] of scoreQueries('t', []).slice(1))
    await expect(query(sql), sql).rejects.toThrow(NO_SCORE);
}

async function publishedDescriptor(table: string, version?: number, withStats = false) {
  clearPublicObjectStorageRuntimeCache();
  published = schemaChangeFiles(table, withStats);
  return appDescriptor({ ...PUBLISHED_SOURCE, snapshot: version }, version);
}

async function localDescriptor(table: string, version?: number) {
  const files = [...schemaChangeFiles(table)].map(([path, bytes]) =>
    Object.defineProperty(new File([bytes], path.split('/').at(-1)!), 'webkitRelativePath', {
      value: `table/${path}`,
    }),
  );
  const local = { registryId: 'schema-changes', schemaName: 'default', tableName: 't' };
  // Opening a folder resolves a version of its own, so request the same one here as from the query.
  await openLocalDeltaTableFromFileList(files, { ...local, snapshotVersion: version });
  return appDescriptor(
    {
      kind: 'local_delta',
      catalogName: 'local',
      schemaName: local.schemaName,
      tableName: local.tableName,
      localRegistryId: local.registryId,
      storage: 'Local folder: table',
      region: 'browser-local',
      snapshot: version,
    },
    version,
  );
}

async function appDescriptor(
  source: Exclude<QueryTableSource, { kind: 'manifest' }>,
  version?: number,
) {
  const { request } = await resolveBrowserExecuteInput({
    selection: { kind: 'resource', ref: canonicalTableForQuerySource(source), source },
    query: browserQueryRequest({
      sql: 'SELECT * FROM t',
      preferredTarget: ExecutionTarget.BROWSER_WASM,
    }),
    snapshotVersion: version,
    execution: {
      executionId: 'schema-changes',
      deadline: timestampFromMs(Date.now() + 60_000),
    },
    signal: new AbortController().signal,
  });
  if (request.binding.case !== 'browserRead') throw new Error('expected a browser read');
  const session = await getSession(source, request.binding.value);
  const { descriptor } = session;
  expect(descriptor.snapshot_version).toBe(version ?? 2);
  // The editor lists the declared columns, whatever the files or their statistics hold.
  const { fields } = JSON.parse(descriptor.kernel_schema!) as { fields: SchemaField[] };
  expect(deriveCatalogTable(session).columns.map(({ name }) => name)).toEqual(
    fields.map(({ name }) => name),
  );
  return descriptor;
}

type SchemaField = { name: string; nullable: boolean };

async function withSchema(version: number, change: (fields: SchemaField[]) => SchemaField[]) {
  const descriptor = await publishedDescriptor('added-column', version);
  const schema = JSON.parse(descriptor.kernel_schema!) as { fields: SchemaField[] };
  return {
    ...descriptor,
    kernel_schema: JSON.stringify({ ...schema, fields: change(schema.fields) }),
  };
}

async function fetchFromMemory(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  const request = typeof input === 'object' && 'url' in input ? input : undefined;
  const url = request?.url ?? String(input);
  const range = new Headers(init?.headers ?? request?.headers).get('range');
  if (url.startsWith('blob:')) {
    return objectResponse(url, Buffer.from(await resolveObjectURL(url)!.arrayBuffer()), range);
  }
  if (!url.startsWith(ORIGIN)) throw new Error(`unexpected request for ${url}`);
  if (url.includes('list-type=2')) {
    const entries = [...published]
      .filter(([path]) => path.startsWith('_delta_log/'))
      .map(
        ([path, bytes]) =>
          `<Contents><Key>table/${path}</Key><Size>${bytes.length}</Size><ETag>${STRONG_ETAG}</ETag></Contents>`,
      );
    return objectResponse(
      url,
      Buffer.from(`<ListBucketResult>${entries.join('')}</ListBucketResult>`),
      null,
    );
  }
  const path = url.slice(`${ORIGIN}table/`.length);
  const bytes = published.get(path);
  if (!bytes) return new Response(null, { status: 404 });
  return objectResponse(url, bytes, range, path.startsWith('_delta_log/') ? STRONG_ETAG : dataEtag);
}

function objectResponse(
  url: string,
  bytes: Buffer<ArrayBuffer>,
  range: string | null,
  etag?: string,
): Response {
  const [, first, last] = /^bytes=(\d*)-(\d*)$/.exec(range ?? '') ?? [];
  const start = first === '' ? Math.max(0, bytes.length - Number(last)) : Number(first ?? 0);
  const end = first && last ? Math.min(Number(last) + 1, bytes.length) : bytes.length;
  const body = bytes.subarray(start, end);
  const headers = new Headers({ 'content-length': String(body.length) });
  if (etag) headers.set('etag', etag);
  if (range) headers.set('content-range', `bytes ${start}-${end - 1}/${bytes.length}`);
  const response = new Response(body, { status: range ? 206 : 200, headers });
  return Object.defineProperty(response, 'url', { value: url });
}
