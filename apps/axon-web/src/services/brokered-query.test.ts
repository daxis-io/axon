import { create } from '@bufbuild/protobuf';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { brotliDecompressSync } from 'node:zlib';
import { afterEach, expect, it, vi } from 'vitest';
import { FACADE_GLUE_SHA256 } from '../../scripts/facade-assets.ts';
import { ResolvedBrowserReadSchema } from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { QueryRequestSchema } from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import { runBrokeredQuery } from './brokered-query.ts';
import { FACADE_MODULE_SHA256 } from './facade-assets.ts';

const query = vi.fn();
vi.mock('./brokered-delta.ts', () => ({ brokeredBinding: () => ({ query }) }));

function member(name: string) {
  return execFileSync(
    'tar',
    ['-xOzf', '../../poc/roeap-browser/kernel-candidate/checksum-package.tar.gz', 'pkg/' + name],
    { maxBuffer: 7 * 1024 * 1024 },
  );
}

afterEach(() => vi.unstubAllGlobals());

// Exercise the pinned engine and editor preview without the worker's grant, path or provider checks.
async function readFixture(fixture: string, sql: string, version = 0, enableCdf = false) {
  const glue = member('proof.js');
  const wasm = brotliDecompressSync(member('proof_bg.wasm.br'));
  expect(createHash('sha256').update(glue).digest('hex')).toBe(FACADE_GLUE_SHA256);
  expect(createHash('sha256').update(wasm).digest('hex')).toBe(FACADE_MODULE_SHA256);
  const api = await import(
    /* @vite-ignore */ 'data:text/javascript;base64,' + glue.toString('base64')
  );
  await api.default({ module_or_path: wasm });
  const root = 'https://delta.invalid/table/';
  const dir = '../../dist-exec/crates/scan-coordinator/tests/data/' + fixture + '/';
  const logs = new Map<string, Buffer<ArrayBuffer>>();
  for (let i = 0; i <= version; i++) {
    const path = '_delta_log/' + String(i).padStart(20, '0') + '.json';
    let log = readFileSync(dir + path, 'utf8');
    if (enableCdf) {
      log = log
        .replace('"minWriterVersion":2', '"minWriterVersion":4')
        .replace('"configuration":{}', '"configuration":{"delta.enableChangeDataFeed":"true"}');
      expect(log).toContain('"minWriterVersion":4');
      expect(log).toContain('"delta.enableChangeDataFeed":"true"');
    }
    logs.set(path, Buffer.from(log));
  }
  vi.stubGlobal('fetch', async (request: Request) => {
    const key = request.url.slice(root.length);
    const reply = (response: Response) =>
      Object.defineProperty(response, 'url', { value: request.url });
    if (key === '_delta_log/_last_checkpoint') return reply(new Response(null, { status: 404 }));
    // The NTZ fixture stores literal %3A in its partition directories.
    const bytes = logs.get(key) ?? readFileSync(dir + key.replaceAll('%20', ' '));
    const range = request.headers.get('range');
    const [, first, last] = range?.match(/^bytes=(\d+)-(\d+)$/) ?? [];
    const body = range ? bytes.subarray(Number(first), Number(last) + 1) : bytes;
    const headers = new Headers({
      'content-length': String(body.length),
      'last-modified': new Date(0).toUTCString(),
      etag: '"fixture"',
    });
    if (range) headers.set('content-range', `bytes ${first}-${last}/${bytes.length}`);
    return reply(new Response(body, { headers, status: range ? 206 : 200 }));
  });
  query.mockImplementationOnce(async ({ sql }) => {
    const chunks: Uint8Array[] = [];
    const receipt = await api.facade_query(
      root,
      BigInt(version),
      Array.from(logs, ([path, bytes]) => ({ path, size: bytes.length })),
      sql,
      (chunk: Uint8Array) => chunks.push(chunk),
    );
    return { ...receipt, bytes: Buffer.concat(chunks) };
  });
  return runBrokeredQuery(
    create(ResolvedBrowserReadSchema),
    create(QueryRequestSchema, {
      sql,
      options: { resultPage: { limit: 11n } },
    }),
    'demo',
    new AbortController().signal,
  );
}

it.each(['name', 'id'])('reads logical columns with the pinned %s-mode facade', async (mode) => {
  const result = await readFixture(
    'table-with-columnmapping-mode-' + mode,
    'SELECT "IntegerType", "StringType" FROM demo ORDER BY "IntegerType"',
  );
  expect(result.preview?.rows).toEqual([
    [0, '0'],
    [1, '1'],
    [2, '2'],
    [3, '3'],
    [4, '4'],
    [null, null],
  ]);
  expect(result.response.capabilities.capabilities).toEqual({ column_mapping: 'supported' });
});

it('reads timestamp NTZ as text and preserves nulls', async () => {
  const result = await readFixture(
    'data-reader-timestamp_ntz',
    'SELECT id, CAST("tsNtz" AS VARCHAR) FROM demo ORDER BY id',
    1,
  );
  const a = '2021-11-18T02:30:00.123456';
  const b = '2013-07-05T17:01:00.123456';
  expect(result.preview?.rows).toEqual([
    [0, a],
    [1, b],
    [2, null],
    [3, a],
    [4, b],
    [5, null],
    [6, a],
    [7, b],
    [8, null],
  ]);
  expect(result.response.capabilities.capabilities).toEqual({ column_mapping: 'supported' });
  await expect(
    readFixture('data-reader-timestamp_ntz', 'SELECT "tsNtz" FROM demo', 1),
  ).rejects.toThrow('Cast other output columns to text');
});

it('reads a CDF-enabled snapshot but cannot query change rows', async () => {
  const read = (sql: string) => readFixture('table-without-dv-small', sql, 0, true);
  const result = await read('SELECT value FROM demo ORDER BY value');
  expect(result.preview?.rows).toEqual(Array.from({ length: 10 }, (_, i) => [i]));
  await expect(read("SELECT * FROM table_changes('fixture', 0, 0)")).rejects.toThrow(
    "table function 'table_changes' not found",
  );
});
