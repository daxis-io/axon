import {
  createDaxisObjectGrantClient,
  DaxisObjectGrantError,
  type DaxisObjectGrantObject,
} from '../examples/daxis-object-grant-adapter.ts';
import { readGrant, requireSameTable, validFacadeSelection } from './services/brokered-grant.ts';
import { assertFacadeMode, CONNECTOR_FEATURES } from './services/connector-features.ts';
import {
  compileDeltaModule,
  prepareDeltaRead,
  startDeltaExecutor,
} from './services/delta-startup.ts';
import { FACADE_GLUE, FACADE_MODULE } from './services/facade-assets.ts';
import type { FacadeOpen, FacadeQuery, FacadeResult } from './services/facade-client.ts';
import type { BrokeredDeltaReadAccessPlan } from './axon-browser-sdk.ts';

// The reviewed module opens one registered store per worker. Only this logical root
// is routable. Every object operation goes through the service-owned session proxy.
const root = 'https://delta.invalid/table/';
const network = globalThis.fetch.bind(globalThis);
const scan = 'deltalake_core::delta_datafusion::table_provider::next::DeltaScan';

function loadExecutor() {
  return startDeltaExecutor(
    () => import(/* @vite-ignore */ FACADE_GLUE),
    async () => compileDeltaModule(await network(FACADE_MODULE)),
  );
}

async function execute(
  input: FacadeOpen,
  query: FacadeQuery,
  initial: BrokeredDeltaReadAccessPlan,
  assets: ReturnType<typeof loadExecutor>,
): Promise<FacadeResult> {
  const objects = new Map<string, DaxisObjectGrantObject>();
  const dataFiles = new Set<string>();
  let bytesFetched = 0;
  const client = createDaxisObjectGrantClient({
    requestId: input.requestId,
    fetch: async (url, options) => {
      const response = await network(url, {
        ...options,
        ...(input.mode === 'turntable_preview' && { mode: 'same-origin' }),
        redirect: 'error',
        cache: 'no-store',
      });
      const params = new URL(String(url), location.origin).searchParams;
      if (response.ok && params.has('start')) {
        const obj = objects.get(params.get('path')!);
        const expected = `bytes ${params.get('start')}-${Number(params.get('end')) - 1}/${obj?.sizeBytes}`;
        if (
          !obj ||
          response.headers.get('etag') !== obj.etag ||
          response.headers.get('content-range') !== expected
        ) {
          throw new Error('Object identity or byte range changed during read.');
        }
      }
      return response;
    },
  });
  let plan = initial;
  let refresh: Promise<BrokeredDeltaReadAccessPlan> | undefined;
  async function authorized<T>(operation: (grant: BrokeredDeltaReadAccessPlan) => Promise<T>) {
    const original = plan;
    try {
      return await operation(original);
    } catch (err) {
      if (
        !(err instanceof DaxisObjectGrantError) ||
        err.code !== 'grant_expired' ||
        original !== initial
      )
        throw err;
      refresh ??= readGrant(input, network).then((next) => {
        requireSameTable(next, original);
        plan = next;
        return next;
      });
      return operation(await refresh);
    }
  }
  function remember(obj: DaxisObjectGrantObject) {
    if (!/^"[^"]+"$/.test(obj.etag ?? '') || !safePath(obj.path))
      throw new Error('Private object has no stable identity.');
    const previous = objects.get(obj.path);
    if (previous && (previous.etag !== obj.etag || previous.sizeBytes !== obj.sizeBytes))
      throw new Error('Object changed during read.');
    objects.set(obj.path, obj);
    return obj;
  }
  const [api, listing] = await prepareDeltaRead(
    assets,
    (glue, module) => glue.default({ module_or_path: module }),
    () => authorized((p) => client.list(p, '_delta_log/')),
  );
  const manifest = listing.objects.flatMap((obj) => {
    if (!obj.path.startsWith('_delta_log/') || objects.has(obj.path))
      throw new Error('Invalid Delta log listing.');
    remember(obj);
    // #174 eagerly GETs each manifest entry. Keep the complete prefix through the pin,
    // including sidecars whose names do not encode a checkpoint version.
    const version = /^_delta_log\/(\d{20})\./.exec(obj.path)?.[1];
    if (version && BigInt(version) > BigInt(input.version)) return [];
    return [{ path: obj.path, size: obj.sizeBytes }];
  });
  let readFailed = false;
  globalThis.fetch = async (url, options) => {
    try {
      const request = new Request(url, options);
      if (!request.url.startsWith(root) || !['GET', 'HEAD'].includes(request.method))
        throw new Error('Invalid table request.');
      // FetchObjectStore uses Url::set_path on the object key. A percent triplet can
      // denote a literal key or an encoded character. Never guess which object to read.
      const path = request.url.slice(root.length);
      if (/%[\da-f]{2}/i.test(path)) throw new Error('Ambiguous private object key.');
      // reqwest reads Response.url even on a 404; a constructed Response has no URL.
      const reply = (body: BodyInit | null, init: ResponseInit) =>
        Object.defineProperty(new Response(body, init), 'url', { value: request.url });
      if (!safePath(path)) throw new Error('Invalid object path.');
      // A missing checkpoint hint is an ordinary discovery result.
      if (path === '_delta_log/_last_checkpoint' && !objects.has(path))
        return reply(null, { status: 404 });
      const obj = objects.get(path) ?? remember(await authorized((p) => client.head(p, path)));
      if (obj.path !== path) throw new Error('Object metadata identity mismatch.');
      const headers = new Headers({
        'content-length': String(obj.sizeBytes),
        etag: obj.etag!,
        'last-modified': new Date(0).toUTCString(),
      });
      if (request.method === 'HEAD') return reply(null, { headers });
      const range = request.headers.get('range');
      let start = 0,
        end = obj.sizeBytes;
      if (range) {
        const match = /^bytes=(\d*)-(\d*)$/.exec(range);
        if (!match || (!match[1] && !match[2])) throw new Error('Invalid byte range.');
        start = match[1] ? Number(match[1]) : Math.max(0, end - Number(match[2]));
        if (match[1] && match[2]) end = Math.min(end, Number(match[2]) + 1);
        headers.set('content-range', 'bytes ' + start + '-' + (end - 1) + '/' + obj.sizeBytes);
      }
      const bytes =
        end === 0 && !range
          ? new Uint8Array()
          : await authorized((p) => client.range(p, { path, start, end }));
      headers.set('content-length', String(bytes.byteLength));
      bytesFetched += bytes.byteLength;
      if (!path.startsWith('_delta_log/')) dataFiles.add(path);
      return reply(bytes as Uint8Array<ArrayBuffer>, { status: range ? 206 : 200, headers });
    } catch (error) {
      readFailed = true;
      throw error;
    }
  };
  const chunks: Uint8Array[] = [];
  let length = 0;
  const receipt = await api.facade_query(
    root,
    BigInt(input.version),
    manifest,
    query.sql,
    (chunk: Uint8Array) => {
      length += chunk.byteLength;
      if (length > query.maxBytes) throw new Error('Result exceeded Arrow IPC budget.');
      chunks.push(chunk);
    },
  );
  if (readFailed || receipt.provider !== scan || Number(receipt.version) !== input.version)
    throw new Error('Private Delta read did not finish at its selected snapshot.');
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return {
    bytes,
    version: input.version,
    provider: receipt.provider,
    schema: receipt.schema,
    filesTouched: dataFiles.size,
    bytesFetched,
    refreshes: refresh ? 1 : 0,
  };
}
function safePath(path: string) {
  return (
    !/[\\?#\p{Cc}]/u.test(path) &&
    path.split('/').every((segment) => segment && segment !== '.' && segment !== '..')
  );
}
// The worker owns its grant from authorization through its one admitted query.
self.onmessage = async ({ data: open }: MessageEvent<FacadeOpen>) => {
  self.onmessage = null;
  try {
    // Only overlap the reviewed asset pair for a valid opt-in request. Keep
    // legacy opens that do not meet these preconditions on the lazy path.
    assertFacadeMode(open.mode);
    const eager =
      (open.mode === 'turntable_preview' || CONNECTOR_FEATURES.bffAuthServiceConnectors) &&
      validFacadeSelection(open);
    const grant = readGrant(open, network);
    const assets = eager ? loadExecutor() : undefined;
    const initial = await grant;
    const { fullName, tableRoot, tableId, expiresAtEpochMs } = initial;
    self.onmessage = async ({ data: query }: MessageEvent<FacadeQuery>) => {
      self.onmessage = null;
      try {
        const result = await execute(open, query, initial, assets ?? loadExecutor());
        self.postMessage(result, { transfer: [result.bytes.buffer] });
      } catch {
        self.postMessage({
          error: 'Private Delta read failed. Check the table grant, snapshot version, and SQL.',
        });
      }
    };
    self.postMessage({ fullName, tableRoot, tableId, expiresAtEpochMs });
  } catch {
    self.postMessage({ error: 'The broker did not authorize this table and snapshot.' });
  }
};
