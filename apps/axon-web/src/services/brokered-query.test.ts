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

it.each(['name', 'id'])('reads logical columns with the pinned %s-mode facade', async (mode) => {
  const glue = member('proof.js');
  const wasm = brotliDecompressSync(member('proof_bg.wasm.br'));
  expect(createHash('sha256').update(glue).digest('hex')).toBe(FACADE_GLUE_SHA256);
  expect(createHash('sha256').update(wasm).digest('hex')).toBe(FACADE_MODULE_SHA256);
  const api = await import(
    /* @vite-ignore */ 'data:text/javascript;base64,' + glue.toString('base64')
  );
  await api.default({ module_or_path: wasm });
  const root = 'https://delta.invalid/table/';
  const dir =
    '../../dist-exec/crates/scan-leaf/tests/data/table-with-columnmapping-mode-' + mode + '/';
  const path = '_delta_log/00000000000000000000.json';
  vi.stubGlobal('fetch', async (request: Request) => {
    const key = request.url.slice(root.length);
    const reply = (response: Response) =>
      Object.defineProperty(response, 'url', { value: request.url });
    if (key === '_delta_log/_last_checkpoint') return reply(new Response(null, { status: 404 }));
    const bytes = readFileSync(dir + key);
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
      0n,
      [{ path, size: readFileSync(dir + path).length }],
      sql,
      (chunk: Uint8Array) => chunks.push(chunk),
    );
    return { ...receipt, bytes: Buffer.concat(chunks) };
  });
  const result = await runBrokeredQuery(
    create(ResolvedBrowserReadSchema),
    create(QueryRequestSchema, {
      sql: 'SELECT "IntegerType", "StringType" FROM demo ORDER BY "IntegerType"',
      options: { resultPage: { limit: 11n } },
    }),
    'demo',
    new AbortController().signal,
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
