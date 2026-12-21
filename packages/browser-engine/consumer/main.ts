import {
  AxonSdkError,
  AxonWorkerError,
  createAxonBrowserClient,
  type BrowserHttpSnapshotDescriptor,
  type BrowserWorkerEventEnvelope,
  type QueryRequest,
  type QueryParameter,
} from '@axon/browser-engine';
import { tableFromArrays, tableFromIPC, tableToIPC } from 'apache-arrow';
import descriptor from './snapshot.json';

const snapshot: BrowserHttpSnapshotDescriptor = {
  ...descriptor,
  partition_column_types: { event_date: 'string', region: 'string' },
};
const request: QueryRequest = {
  table_uri: snapshot.table_uri,
  snapshot_version: snapshot.snapshot_version,
  preferred_target: 'browser_wasm',
  sql: 'SELECT COUNT(*) AS row_count, MIN(event_id) AS first_id, MAX(event_id) AS last_id, SUM(event_id - 20000000000) AS id_offset_sum FROM "table"',
};
const assetManifest = new URL('./runtime/asset-manifest.json', location.href);
const response = await fetch(assetManifest);
if (!response.ok) throw new Error('SDK asset manifest not served');
const { assets } = await response.json();
const workerUrl = new URL(assets.coordinator.path, assetManifest);
const events: BrowserWorkerEventEnvelope[] = [];
const client = createAxonBrowserClient({ workerUrl, onEvent: (event) => events.push(event) });

async function refusal(run: () => Promise<unknown>) {
  try {
    await run();
  } catch (error) {
    if (error instanceof AxonWorkerError) {
      return { kind: error.name, requestId: error.requestId, ...error.queryError };
    }
    if (error instanceof AxonSdkError) return { kind: error.name, message: error.message };
    throw error;
  }
  throw new Error('expected typed SDK refusal');
}

async function query(requestId: string) {
  const outcome = await client.query('table', request, { requestId });
  const { result } = outcome;
  const table = tableFromIPC(result.bytes);
  const columns = table.schema.fields.map(({ name }) => name);
  const row = columns.map((name) => String(table.getChild(name)?.get(0)));
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(row.join(',')));
  const ipcDigest = await crypto.subtle.digest('SHA-256', Uint8Array.from(result.bytes));
  const hex = (buffer: ArrayBuffer) =>
    Array.from(new Uint8Array(buffer), (byte) => byte.toString(16).padStart(2, '0')).join('');
  return {
    requestId: outcome.request_id,
    executedOn: outcome.response.executed_on,
    fallbackReason: outcome.fallbackReason ?? null,
    scanDataRangeReads: outcome.response.metrics.scan_data_range_reads,
    tableReuseCount: outcome.response.metrics.opened_table_reuse_count,
    complete: outcome.rowLimit.complete,
    row,
    columns,
    rowCount: table.numRows,
    digest: hex(digest),
    ipc: {
      format: result.format,
      contentType: result.content_type,
      byteLength: result.byte_length,
      decodedBytes: result.bytes.byteLength,
      sha256: hex(ipcDigest),
    },
  };
}

const filteredSql =
  'SELECT COUNT(*) AS n, MIN(event_date) AS day, MIN(region) AS region FROM "table" WHERE region = $2 AND CAST(event_date AS DATE) = $1 AND region = $2';

async function filtered(day: string, region: string, requestId: string, shorthand: boolean) {
  const parameters: QueryParameter[] = [
    { type: 'date32', value: day },
    { type: 'utf8', value: region },
  ];
  const result = shorthand
    ? await client.query('table', filteredSql, { requestId, parameters })
    : await client.query('table', { ...request, sql: filteredSql, parameters }, { requestId });
  const row = tableFromIPC(result.result.bytes).get(0);
  if (!row) throw new Error('missing aggregate row');
  return {
    count: Number(row.n),
    day: row.day,
    region: row.region,
    target: result.response.executed_on,
  };
}

async function localKernelProof() {
  const first = snapshot.active_files[0]!;
  const response = await fetch(first.url, { credentials: 'omit' });
  if (!response.ok) throw new Error('local Kernel fixture data could not be loaded');
  const bytes = await response.arrayBuffer();
  const file = (path: string, body: BlobPart) => {
    const result = new File([body], path.split('/').at(-1)!);
    Object.defineProperty(result, 'webkitRelativePath', { value: `kernel-fixture/${path}` });
    return result;
  };
  const add = (path: string) => ({
    add: { path, size: bytes.byteLength, modificationTime: 1, partitionValues: {}, dataChange: true },
  });
  const initial = [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
    { metaData: {
      id: 'e2a44521-c400-48f8-aa40-de20631571f9',
      format: { provider: 'parquet', options: {} },
      schemaString: JSON.stringify({ type: 'struct', fields: [
        { name: 'event_id', type: 'long', nullable: false, metadata: {} },
      ] }),
      partitionColumns: [],
      configuration: {},
    } },
    add('first.parquet'),
  ].map((action) => JSON.stringify(action)).join('\n') + '\n';
  const commit0 = '_delta_log/00000000000000000000.json';
  const commit1 = '_delta_log/00000000000000000001.json';
  const source = (last: string) => ({ kind: 'local_files' as const, files: [
    file(commit0, initial), file(commit1, last), file('first.parquet', bytes),
    file('second.parquet', bytes),
  ] });
  const local = createAxonBrowserClient({ workerUrl });
  const count = async () => {
    const result = await local.query('events', 'SELECT COUNT(event_id) AS n FROM events');
    return Number(tableFromIPC(result.result.bytes).get(0)?.n);
  };
  try {
    const valid = JSON.stringify(add('second.parquet')) + '\n';
    const exact = await local.openDeltaLocation('events', { source: source(valid), snapshotVersion: 0 });
    const exactRows = await count();
    const latest = await local.openDeltaLocation('events', { source: source(valid) });
    const latestRows = await count();
    const malformed = await refusal(() =>
      local.openDeltaLocation('events', { source: source('{"add":\n') }),
    );
    const afterFailureRows = await count();
    const cancelled = await refusal(() => {
      const pending = local.openDeltaLocation('events', {
        source: source(valid), snapshotVersion: 0, requestId: 'cancel-kernel-open',
      });
      local.cancelQuery('cancel-kernel-open');
      return pending;
    });
    const afterCancelRows = await count();
    return { exact, exactRows, latest, latestRows, malformed, afterFailureRows, cancelled, afterCancelRows };
  } finally {
    local.terminate();
  }
}

async function publicKernelProof(tableUri: string, endpoint: string) {
  const publicClient = createAxonBrowserClient({ workerUrl });
  const source = { kind: 'public_object_storage', provider: 'r2', tableUri, endpoint } as const;
  const count = async () => {
    const result = await publicClient.query('events', 'SELECT COUNT(event_id) AS n FROM events');
    return Number(tableFromIPC(result.result.bytes).get(0)?.n);
  };
  try {
    const exact = await publicClient.openDeltaLocation('events', { source, snapshotVersion: 0 });
    const exactRows = await count();
    const latest = await publicClient.openDeltaLocation('events', { source });
    return { exact, exactRows, latest, latestRows: await count() };
  } finally {
    publicClient.terminate();
  }
}

async function combinedKernelProof(endpoint: string, invalidCases: string[]) {
  const sdk = createAxonBrowserClient({ workerUrl });
  const open = (table: string, snapshotVersion?: number) => sdk.openDeltaLocation('events', {
    source: {
      kind: 'public_object_storage', provider: 'r2',
      tableUri: `r2://axon-sdk-fixture/kernel-review/${table}`, endpoint,
    },
    snapshotVersion,
  });
  const rows = async (sql: string) => {
    const { result } = await sdk.query('events', sql);
    const table = tableFromIPC(result.bytes);
    return Array.from({ length: table.numRows }, (_, row) => table.schema.fields.map((_, column) => {
      const cell = table.getChildAt(column)?.get(row);
      return cell == null ? null : String(cell);
    }));
  };
  const count = () => rows('SELECT COUNT(*) AS n FROM events');
  try {
    const pinned = await open('large', 0);
    const pinnedRows = await count();
    const latest = await open('large');
    const latestRows = await count();
    const legacy = [];
    for (const writer of [4, 5, 6]) {
      const table = `writer-${writer}`;
      const base = await open(table, 0);
      const baseRows = await rows('SELECT id FROM events ORDER BY id');
      const evolved = await open(table);
      legacy.push({ writer, base, baseRows, evolved,
        rows: await rows('SELECT id, added FROM events ORDER BY id') });
    }
    const refused = [];
    for (const invalid of invalidCases) {
      refused.push(await refusal(() => open(invalid)));
    }
    const after = await rows('SELECT id, added FROM events ORDER BY id');
    return { pinned, pinnedRows, latest, latestRows, legacy, refused, after };
  } finally {
    sdk.terminate();
  }
}

async function localIpc() {
  const projection =
    "SELECT CAST('9007199254740993.25' AS DECIMAL(38,2)) AS amount, DATE '2024-02-29' AS day FROM ipc_seed";
  const produced = await client.query('ipc_seed', projection);
  const bytes = produced.result.bytes;
  const inputLength = bytes.byteLength;
  const malformed = await refusal(() =>
    client.registerArrowIpcTable(
      'ipc_results',
      bytes.subarray(0, inputLength - 1),
    ),
  );
  const registered = await client.registerArrowIpcTable('ipc_results', bytes);
  const duplicate = await refusal(() =>
    client.registerArrowIpcTable('ipc_results', bytes),
  );
  const scoped = await refusal(() =>
    client.query('ipc_results', 'SELECT amount FROM ipc_seed'),
  );
  const results = [];
  for (const delivery of ['single_buffer', 'chunked_buffers'] as const) {
    const result = await client.query(
      'ipc_results',
      'SELECT amount, day FROM ipc_results',
      {
        delivery,
      },
    );
    const decoded = tableFromIPC(result.result.bytes);
    results.push({
      types: decoded.schema.fields.map(({ type }) => type.toString()),
      amount: String(decoded.getChild('amount')?.get(0)),
      day: decoded.getChild('day')?.get(0),
      rows: decoded.numRows,
      target: result.response.executed_on,
      fetched: result.response.metrics.bytes_fetched,
      fallback: result.fallbackReason ?? null,
    });
  }
  await client.dispose('ipc_results');
  const disposed = await refusal(() =>
    client.query('ipc_results', {
      ...request,
      table_uri: 'axon-local:ipc_results',
      snapshot_version: undefined,
      sql: 'SELECT amount FROM ipc_results',
    }),
  );
  const reopened = await client.registerArrowIpcTable('ipc_results', bytes);
  await client.dispose('ipc_results');
  await client.dispose('ipc_seed');
  return {
    inputLength,
    callerBytes: bytes.byteLength,
    registered,
    reopened,
    malformed,
    duplicate,
    scoped,
    disposed,
    results,
  };
}

Object.assign(window, {
  proof: {
    openIpcSeed: () =>
      client.registerArrowIpcTable(
        'ipc_seed',
        tableToIPC(tableFromArrays({ id: Int32Array.from([1, 2]) }), 'stream'),
        { requestId: 'open-local-ipc-seed' },
      ),
    localIpc,
    open: () => client.openDeltaTable('table', snapshot, { requestId: 'open-v10' }),
    query,
    filtered,
    localKernelProof,
    publicKernelProof,
    combinedKernelProof,
    invalidParameter: () =>
      refusal(() => filtered('2026-02-30', 'us-east', 'invalid-binding', true)),
    capability: async () => {
      await client.openDeltaTable('unsupported', {
        ...snapshot,
        browser_compatibility: { capabilities: { deletion_vectors: 'unsupported' } },
        required_capabilities: { capabilities: { deletion_vectors: 'supported' } },
      });
      try {
        return await refusal(() =>
          client.query('unsupported', 'SELECT event_id FROM unsupported LIMIT 1', {
            requestId: 'unsupported',
          }),
        );
      } finally {
        await client.dispose('unsupported');
      }
    },
    wrongSnapshot: () =>
      refusal(() =>
        client.query('table', { ...request, snapshot_version: 9 }, { requestId: 'wrong-snapshot' }),
      ),
    invalidSql: () =>
      refusal(() =>
        client.query(
          'table',
          {
            ...request,
            sql: 'CREATE TABLE copied AS SELECT * FROM "table"',
          },
          { requestId: 'invalid-sql' },
        ),
      ),
    dispose: () => client.dispose('table', { requestId: 'dispose-v10' }),
    afterDispose: () =>
      refusal(() => client.query('table', request, { requestId: 'after-dispose' })),
    terminate: () => client.terminate(),
    events: () => events,
    absentAsset: async () => {
      const missingClient = createAxonBrowserClient({
        workerUrl: new URL(assets.coordinator.path, new URL('./missing/', assetManifest)),
      });
      try {
        return await refusal(() =>
          missingClient.openDeltaTable('table', snapshot, {
            requestId: 'missing-wasm',
          }),
        );
      } finally {
        missingClient.terminate();
      }
    },
  },
});
