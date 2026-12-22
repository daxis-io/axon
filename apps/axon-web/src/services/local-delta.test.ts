import { create, toJson } from '@bufbuild/protobuf';
import { IDBFactory } from 'fake-indexeddb';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { HandleStore, type LocalDeltaHandleStoreRecord } from '../persistence/handle-store.ts';
import {
  hasLocalDeltaRuntime,
  isCurrentLocalDeltaObjectUrl,
  loadLocalDeltaRuntime,
  openLocalDeltaTableFromDirectoryHandle,
  openLocalDeltaTableFromFileList,
  releaseLocalDeltaObjectUrls,
  unregisterLocalDeltaRuntime,
  type LocalFileSystemDirectoryHandle,
  type LocalDeltaPersistenceMode,
} from './local-delta.ts';
import {
  loadConnectedCatalogs,
  saveConnectedCatalogs,
  SAMPLE_CONNECTED_CATALOG,
} from '../editor/connect/store.ts';
import type { ConnectedCatalog } from '../editor/connect/types.ts';
import { TableMetadataSchema } from '../generated/contracts/protobuf/axon/catalog/v1/catalog_pb.ts';
import {
  CapabilityKey,
  CapabilityState,
  PartitionColumnType,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import {
  createLocalDeltaCanonicalTable,
  localDeltaConnectionId,
} from './canonical-table-identity.ts';
import { resolve_delta_snapshot_from_manifest } from '../wasm/axon_web_wasm.js';

vi.mock('../wasm/axon_web_wasm.js', () => ({
  default: vi.fn(async () => undefined),
  resolve_delta_snapshot_from_manifest: vi.fn(
    async (_manifestJson: string, tableUri: string, snapshotVersion?: number) =>
      JSON.stringify({
        snapshot_reader: 'delta_kernel',
        kernel_schema: JSON.stringify({
          type: 'struct',
          fields: [{ name: 'value', type: 'long', nullable: true, metadata: {} }],
        }),
        partition_columns: [],
        table_name: 'table_from_kernel',
        min_reader_version: 1,
        min_writer_version: 2,
        table_uri: tableUri,
        snapshot_version: snapshotVersion ?? 0,
        active_files: [
          {
            path: 'part-00001.parquet',
            size_bytes: 7,
            partition_values: {},
            stats: JSON.stringify({ numRecords: 1 }),
          },
        ],
      }),
  ),
}));

const EMPTY_SCHEMA = '{"type":"struct","fields":[]}';
const KERNEL_FACTS = {
  snapshot_reader: 'delta_kernel',
  kernel_schema: EMPTY_SCHEMA,
  partition_columns: [],
  min_reader_version: 1,
  min_writer_version: 2,
};
const ACTIVE_LOCAL_DELTA_ID_KEY = 'axon-local-delta-active-id';
const LOCAL_DELTA_DB_NAME = 'axon-local-delta-registry';
const LOCAL_DELTA_STORE = 'tables';

class MemoryStorage implements Pick<Storage, 'getItem' | 'setItem' | 'removeItem'> {
  private readonly records = new Map<string, string>();

  getItem(key: string): string | null {
    return this.records.get(key) ?? null;
  }

  setItem(key: string, value: string): void {
    this.records.set(key, value);
  }

  removeItem(key: string): void {
    this.records.delete(key);
  }
}

let indexedDB: IDBFactory;
let storage: MemoryStorage;
let createObjectUrl: ReturnType<typeof vi.fn>;
let revokeObjectUrl: ReturnType<typeof vi.fn>;

beforeEach(() => {
  vi.clearAllMocks();
  indexedDB = new IDBFactory();
  storage = new MemoryStorage();
  createObjectUrl = vi.fn((file: File) => `blob:${file.name}:${file.size}`);
  revokeObjectUrl = vi.fn();

  Object.defineProperty(globalThis, 'indexedDB', {
    configurable: true,
    value: indexedDB,
  });
  Object.defineProperty(globalThis, 'localStorage', {
    configurable: true,
    value: storage,
  });
  Object.defineProperty(URL, 'createObjectURL', {
    configurable: true,
    value: createObjectUrl,
  });
  Object.defineProperty(URL, 'revokeObjectURL', {
    configurable: true,
    value: revokeObjectUrl,
  });
});

afterEach(async () => {
  await unregisterLocalDeltaRuntime('metadata-only').catch(() => undefined);
  await unregisterLocalDeltaRuntime('session-only').catch(() => undefined);
  await unregisterLocalDeltaRuntime('directory-access').catch(() => undefined);
  await unregisterLocalDeltaRuntime('cancelled-open').catch(() => undefined);
  releaseLocalDeltaObjectUrls();
  vi.restoreAllMocks();
});

describe('local Delta registry persistence', () => {
  it('does not register a runtime or retain Blob URLs when acquisition is cancelled', async () => {
    let resolveSnapshot!: (snapshot: string) => void;
    vi.mocked(resolve_delta_snapshot_from_manifest).mockImplementationOnce(
      () =>
        new Promise<string>((resolve) => {
          resolveSnapshot = resolve;
        }),
    );
    const controller = new AbortController();
    const pending = openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
      signal: controller.signal,
    });
    await vi.waitFor(() => expect(resolve_delta_snapshot_from_manifest).toHaveBeenCalled());

    controller.abort();
    resolveSnapshot(
      JSON.stringify({
        ...KERNEL_FACTS,
        table_uri: 'browser-local://delta-table/table-root',
        snapshot_version: 0,
        partition_column_types: {},
        active_files: [
          {
            path: 'part-00001.parquet',
            size_bytes: 7,
            partition_values: {},
            stats: JSON.stringify({ numRecords: 1 }),
          },
        ],
      }),
    );

    await expect(pending).rejects.toMatchObject({ name: 'AbortError' });
    expect(hasLocalDeltaRuntime('cancelled-open')).toBe(false);
    expect(storage.getItem(ACTIVE_LOCAL_DELTA_ID_KEY)).toBeNull();
    expect(revokeObjectUrl).toHaveBeenCalled();
  });

  it('does not revoke a pre-existing runtime when a replacement with the same ID is cancelled', async () => {
    const current = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
    });
    const currentUrl = current.descriptor.activeFiles[0]?.url;
    expect(currentUrl).toBeDefined();
    createObjectUrl.mockImplementation(
      (file: File) => `blob:replacement:${file.name}:${file.size}`,
    );

    let resolveSnapshot!: (snapshot: string) => void;
    vi.mocked(resolve_delta_snapshot_from_manifest).mockImplementationOnce(
      () =>
        new Promise<string>((resolve) => {
          resolveSnapshot = resolve;
        }),
    );
    const controller = new AbortController();
    const replacement = openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
      signal: controller.signal,
    });
    await vi.waitFor(() => expect(resolve_delta_snapshot_from_manifest).toHaveBeenCalledTimes(2));

    controller.abort();
    resolveSnapshot(
      JSON.stringify({
        ...KERNEL_FACTS,
        table_uri: 'browser-local://delta-table/table-root',
        snapshot_version: 0,
        partition_column_types: {},
        active_files: [
          {
            path: 'part-00001.parquet',
            size_bytes: 7,
            partition_values: {},
            stats: JSON.stringify({ numRecords: 1 }),
          },
        ],
      }),
    );

    await expect(replacement).rejects.toMatchObject({ name: 'AbortError' });
    expect(hasLocalDeltaRuntime('cancelled-open')).toBe(true);
    expect(isCurrentLocalDeltaObjectUrl('cancelled-open', currentUrl!)).toBe(true);
    expect(revokeObjectUrl).not.toHaveBeenCalledWith(currentUrl);
  });

  it('does not traverse an already-cancelled directory acquisition', async () => {
    const entries = vi.fn(async function* () {
      yield* [];
    });
    const directory: LocalFileSystemDirectoryHandle = {
      kind: 'directory',
      name: 'table-root',
      entries,
    };
    const controller = new AbortController();
    controller.abort();

    await expect(
      openLocalDeltaTableFromDirectoryHandle(directory, {
        registryId: 'cancelled-open',
        signal: controller.signal,
      }),
    ).rejects.toMatchObject({ name: 'AbortError' });
    expect(entries).not.toHaveBeenCalled();
  });

  it('restores a pre-existing durable record when replacement persistence is cancelled', async () => {
    await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
    });
    const store = new HandleStore({
      databaseName: LOCAL_DELTA_DB_NAME,
      version: 1,
      storeName: LOCAL_DELTA_STORE,
      indexedDB,
    });
    const previous = await store.get('cancelled-open');
    let finishPut!: () => void;
    const putSpy = vi.spyOn(HandleStore.prototype, 'put').mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          finishPut = resolve;
        }),
    );
    createObjectUrl.mockImplementation(
      (file: File) => `blob:replacement:${file.name}:${file.size}`,
    );
    const controller = new AbortController();
    const replacement = openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
      signal: controller.signal,
    });
    await vi.waitFor(() => expect(putSpy).toHaveBeenCalledTimes(1));

    controller.abort();
    finishPut();

    await expect(replacement).rejects.toMatchObject({ name: 'AbortError' });
    await expect(store.get('cancelled-open')).resolves.toEqual(previous);
  });

  it('revokes only new Blob URLs when a cache-miss reload is cancelled', async () => {
    const current = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
    });
    const currentUrl = current.descriptor.activeFiles[0]?.url;
    createObjectUrl.mockImplementation((file: File) => `blob:reload:${file.name}:${file.size}`);
    let resolveSnapshot!: (snapshot: string) => void;
    vi.mocked(resolve_delta_snapshot_from_manifest).mockImplementationOnce(
      () =>
        new Promise<string>((resolve) => {
          resolveSnapshot = resolve;
        }),
    );
    const controller = new AbortController();
    const reload = loadLocalDeltaRuntime('cancelled-open', {
      snapshotVersion: 12,
      signal: controller.signal,
    });
    await vi.waitFor(() => expect(resolve_delta_snapshot_from_manifest).toHaveBeenCalledTimes(2));

    controller.abort();
    resolveSnapshot(
      JSON.stringify({
        ...KERNEL_FACTS,
        table_uri: 'browser-local://delta-table/table-root',
        snapshot_version: 12,
        partition_column_types: {},
        active_files: [
          {
            path: 'part-00001.parquet',
            size_bytes: 7,
            partition_values: {},
            stats: JSON.stringify({ numRecords: 1 }),
          },
        ],
      }),
    );

    await expect(reload).rejects.toMatchObject({ name: 'AbortError' });
    expect(isCurrentLocalDeltaObjectUrl('cancelled-open', currentUrl!)).toBe(true);
    expect(revokeObjectUrl).not.toHaveBeenCalledWith(currentUrl);
    expect(revokeObjectUrl).toHaveBeenCalledWith(expect.stringContaining('blob:reload:'));
  });

  it('rejects an aborted loader after it waits behind a successful loader for the same key', async () => {
    await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'cancelled-open',
    });
    let resolveSnapshot!: (snapshot: string) => void;
    vi.mocked(resolve_delta_snapshot_from_manifest).mockImplementationOnce(
      () =>
        new Promise<string>((resolve) => {
          resolveSnapshot = resolve;
        }),
    );
    const first = loadLocalDeltaRuntime('cancelled-open', { snapshotVersion: 12 });
    await vi.waitFor(() => expect(resolve_delta_snapshot_from_manifest).toHaveBeenCalledTimes(2));
    const controller = new AbortController();
    const second = loadLocalDeltaRuntime('cancelled-open', {
      snapshotVersion: 12,
      signal: controller.signal,
    });
    controller.abort();
    resolveSnapshot(
      JSON.stringify({
        ...KERNEL_FACTS,
        table_uri: 'browser-local://delta-table/table-root',
        snapshot_version: 12,
        partition_column_types: {},
        active_files: [
          {
            path: 'part-00001.parquet',
            size_bytes: 7,
            partition_values: {},
            stats: JSON.stringify({ numRecords: 1 }),
          },
        ],
      }),
    );

    await expect(first).resolves.toMatchObject({ descriptor: { snapshotVersion: 12n } });
    await expect(second).rejects.toMatchObject({ name: 'AbortError' });
  });

  it('materializes capability-free catalog metadata from the Kernel snapshot', async () => {
    const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'metadata-only',
    });

    expect(runtime.tableName).toBe('table_from_kernel');
    expect(runtime.catalogMetadata.table).toBeUndefined();
    expect(runtime.catalogMetadata).toMatchObject({
      columns: [{ name: 'value', type: 'long', nullable: true }],
      partitionColumns: [],
      rowCount: 1n,
      sizeBytes: 7n,
      fileCount: 1n,
      latestSnapshotVersion: 0n,
      minReaderVersion: 1,
      minWriterVersion: 2,
      protocolFeatures: [],
      storageLocation: 'browser-local://delta-table/table-root',
    });
    const serialized = JSON.stringify(runtime.catalogMetadata, (_key, value) =>
      typeof value === 'bigint' ? value.toString() : value,
    );
    expect(serialized).not.toContain('blob:');
    expect(serialized).not.toContain('descriptor');
    expect(serialized).not.toContain('metadata-only');
  });

  it('carries the resolver capability report into the generated local descriptor', async () => {
    mockResolvedCapabilities({ range_reads: 'supported' });

    const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'session-only',
    });

    const expected = [{ key: CapabilityKey.RANGE_READS, state: CapabilityState.SUPPORTED }];
    expect(runtime.descriptor.requiredCapabilities?.capabilities).toMatchObject(expected);
    expect(runtime.descriptor.browserCompatibility?.capabilities).toMatchObject(expected);
  });

  it('fails a local open when the resolver requires a native-only capability', async () => {
    mockResolvedCapabilities({ timestamp_ntz: 'native_only', column_mapping: 'native_only' });

    await expect(
      openLocalDeltaTableFromFileList(deltaTableFiles(), { registryId: 'session-only' }),
    ).rejects.toMatchObject({
      name: 'LocalDeltaError',
      code: 'unsupported_delta_feature',
      message:
        'Selected local Delta table requires unsupported features: column_mapping, timestamp_ntz.',
    });
    expect(hasLocalDeltaRuntime('session-only')).toBe(false);
    expect(revokeObjectUrl).toHaveBeenCalledTimes(createObjectUrl.mock.calls.length);
  });

  it('rejects a resolver capability report it cannot map', async () => {
    mockResolvedCapabilities({ row_tracking: 'supported' });

    await expect(
      openLocalDeltaTableFromFileList(deltaTableFiles(), { registryId: 'session-only' }),
    ).rejects.toMatchObject({ name: 'LocalDeltaError', code: 'invalid_delta_log' });
  });

  it.each([
    ['reader marker', { snapshot_reader: undefined }],
    ['reader version', { min_reader_version: undefined }],
    ['writer version', { min_writer_version: 1.5 }],
  ])('rejects a snapshot without a valid Kernel %s', async (_case, fields) => {
    mockKernelSnapshot(fields);
    await expect(
      openLocalDeltaTableFromFileList(deltaTableFiles(), { registryId: 'session-only' }),
    ).rejects.toMatchObject({
      name: 'LocalDeltaError',
      code: 'invalid_delta_log',
      message: 'Local Delta snapshot was not resolved by Kernel.',
    });
    expect(revokeObjectUrl).toHaveBeenCalledTimes(createObjectUrl.mock.calls.length);
  });

  it('names an unnamed Kernel table after the selected folder', async () => {
    mockKernelSnapshot({ table_name: undefined });
    const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'session-only',
    });
    expect(runtime.tableName).toBe('table_root');
  });

  it.each([
    ['unusable JSON', 'invalid JSON'],
    ['wrong root type', '{"type":"array","fields":[]}'],
    ['invalid field', '{"type":"struct","fields":[{"name":"id","nullable":true}]}'],
    ['null schema', null],
    ['no value', undefined],
  ])('rejects a present Kernel schema with %s', async (_case, kernelSchema) => {
    mockKernelCatalogSchema(kernelSchema, []);
    await expect(
      openLocalDeltaTableFromFileList(deltaTableFiles(), { registryId: 'session-only' }),
    ).rejects.toMatchObject({
      code: 'invalid_delta_log',
      message: 'Resolved Delta snapshot reported an invalid Kernel schema.',
    });
  });

  it.each([
    ['empty', [], undefined],
    ['empty with stale types', [], { value: 'int64' }],
  ])(
    'ignores JSON schema and partitions when the Kernel ones are %s',
    async (_case, ordered, partitionTypes) => {
      mockKernelCatalogSchema('{"type":"struct","fields":[]}', ordered, partitionTypes);
      const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(['value']), {
        registryId: 'session-only',
      });
      expect(runtime.catalogMetadata.columns).toEqual([]);
      expect(runtime.catalogMetadata.partitionColumns).toEqual([]);
      expect(runtime.descriptor.partitionColumnTypes).toEqual({});
    },
  );

  it.each([
    ['no value', undefined],
    ['null', null],
    ['object', { value: 'string' }],
    ['invalid entry', ['value', 1]],
  ])('rejects present Kernel partitions with %s', async (_case, ordered) => {
    mockKernelCatalogSchema(EMPTY_SCHEMA, ordered);
    await expect(
      openLocalDeltaTableFromFileList(deltaTableFiles(['value']), { registryId: 'session-only' }),
    ).rejects.toMatchObject({
      code: 'invalid_delta_log',
      message: 'Resolved Delta snapshot reported invalid Kernel partition columns.',
    });
  });

  it.each([
    ['missing map', undefined],
    ['null map', null],
    ['empty map', {}],
    ['stale name', { value: 'int64' }],
    ['extra name', { region: 'string', value: 'int64' }],
    ['unknown type', { region: 'integer' }],
  ])('rejects authoritative Kernel partition names with %s', async (_case, partitionTypes) => {
    mockKernelCatalogSchema(EMPTY_SCHEMA, ['region'], partitionTypes);
    await expect(
      openLocalDeltaTableFromFileList(deltaTableFiles(['value']), { registryId: 'session-only' }),
    ).rejects.toMatchObject({
      code: 'invalid_delta_log',
      message: 'Resolved Delta snapshot reported invalid Kernel partition column types.',
    });
  });

  it('uses the complete Kernel map with all serialized partition types', async () => {
    const ordered = ['region', 'count', 'flag', 'date'];
    mockKernelCatalogSchema(EMPTY_SCHEMA, ordered, {
      count: 'int64',
      date: 'unsupported',
      flag: 'boolean',
      region: 'string',
    });
    const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(['value']), {
      registryId: 'session-only',
    });
    expect(runtime.catalogMetadata.partitionColumns).toEqual(ordered);
    expect(runtime.descriptor.partitionColumnTypes).toEqual({
      count: PartitionColumnType.INT64,
      date: PartitionColumnType.UNSUPPORTED,
      flag: PartitionColumnType.BOOLEAN,
      region: PartitionColumnType.STRING,
    });
  });

  it('uses Kernel catalog columns and retains commit history through the pinned snapshot', async () => {
    mockKernelCatalogSchema(
      JSON.stringify({
        type: 'struct',
        fields: [
          { name: 'id', type: 'long', nullable: false },
          {
            name: 'labels',
            type: { type: 'array', elementType: 'string', containsNull: true },
            nullable: true,
          },
        ],
      }),
      [],
    );
    const runtime = await openLocalDeltaTableFromFileList(deltaHistoryTableFiles(), {
      registryId: 'session-only',
      snapshotVersion: 2,
    });

    expect(runtime.catalogMetadata.columns).toMatchObject([
      { name: 'id', type: 'long', nullable: false },
      { name: 'labels', type: 'unknown', nullable: true },
    ]);
    expect(runtime.commits).toEqual([
      {
        v: 2,
        ts: '2027-01-01 00:00:02Z',
        op: 'WRITE',
        author: 'delta-test',
        adds: 1,
        removes: 1,
        current: true,
        note: '1 add / 1 remove',
      },
      {
        v: 0,
        ts: '2027-01-01 00:00:00Z',
        op: 'CREATE TABLE',
        author: 'delta-test',
        adds: 0,
        removes: 0,
        current: false,
        note: 'CREATE TABLE',
      },
    ]);
  });

  it('persists file-list imports as metadata-only records without bytes or object URLs', async () => {
    const putSpy = vi.spyOn(HandleStore.prototype, 'put');

    const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'metadata-only',
    });

    expect(runtime.persistence).toBe('metadata_only_reselect');
    expect(runtime.descriptor.activeFiles[0].url).toBe('blob:part-00001.parquet:7');
    expect(storage.getItem(ACTIVE_LOCAL_DELTA_ID_KEY)).toBe('metadata-only');
    expect(putSpy).toHaveBeenCalledTimes(1);

    const seamRecord = putSpy.mock.calls[0]?.[0] as LocalDeltaHandleStoreRecord | undefined;
    expect(seamRecord).toMatchObject({
      id: 'metadata-only',
      tableRootName: 'table-root',
      backend: 'metadata_only',
    });
    expect(seamRecord?.files.map((file) => file.relativePath).sort()).toEqual([
      '_delta_log/00000000000000000000.json',
      'part-00001.parquet',
    ]);
    expect(Object.keys(seamRecord?.files[0] ?? {}).sort()).toEqual([
      'lastModified',
      'mimeType',
      'relativePath',
      'sizeBytes',
    ]);
    expect(JSON.stringify(seamRecord)).not.toContain('blob:');
    expect(JSON.stringify(seamRecord)).not.toContain('signed');

    const persisted = await new HandleStore({
      databaseName: LOCAL_DELTA_DB_NAME,
      version: 1,
      storeName: LOCAL_DELTA_STORE,
      indexedDB,
    }).get('metadata-only');
    expect(persisted).toEqual(seamRecord);
  });

  it('falls back to session-only imports when IndexedDB is unavailable', async () => {
    Object.defineProperty(globalThis, 'indexedDB', {
      configurable: true,
      value: undefined,
    });
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);

    const runtime = await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'session-only',
    });

    expect(runtime.persistence).toBe('session_handles');
    expect(storage.getItem(ACTIVE_LOCAL_DELTA_ID_KEY)).toBeNull();
    expect(hasLocalDeltaRuntime('session-only')).toBe(true);
    await expect(loadLocalDeltaRuntime('session-only')).resolves.toMatchObject({
      registryId: 'session-only',
      persistence: 'session_handles',
    });

    const durableCatalog = connectedCatalog('durable', 'metadata_only_reselect');
    saveConnectedCatalogs([connectedCatalog('session-only', runtime.persistence), durableCatalog]);
    expect(loadConnectedCatalogs().map((catalog) => catalog.id)).toEqual([
      localDeltaConnectionId('durable'),
    ]);
  });

  it('materializes a requested snapshot once and reuses its generated descriptor and Blob URLs', async () => {
    Object.defineProperty(globalThis, 'indexedDB', {
      configurable: true,
      value: undefined,
    });
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    await openLocalDeltaTableFromFileList(deltaTableFiles(), {
      registryId: 'session-only',
    });

    const pinned = await loadLocalDeltaRuntime('session-only', {
      schemaName: 'default',
      tableName: 'events',
      snapshotVersion: 12,
    });
    const objectUrlCallsAfterPin = createObjectUrl.mock.calls.length;
    const reused = await loadLocalDeltaRuntime('session-only', {
      schemaName: 'default',
      tableName: 'events',
      snapshotVersion: 12,
    });

    expect(resolve_delta_snapshot_from_manifest).toHaveBeenCalledWith(
      expect.any(String),
      'browser-local://delta-table/table-root',
      12,
    );
    expect(pinned.descriptor).toMatchObject({
      tableUri: 'browser-local://delta-table/table-root',
      snapshotVersion: 12n,
      activeFiles: [
        {
          path: 'part-00001.parquet',
          url: 'blob:part-00001.parquet:7',
          sizeBytes: 7n,
        },
      ],
    });
    expect(reused.descriptor).toBe(pinned.descriptor);
    expect(createObjectUrl).toHaveBeenCalledTimes(objectUrlCallsAfterPin);
  });

  it('rechecks a retained directory handle on every execution without rebuilding the runtime', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const queryPermission = vi.fn(async () => 'granted' as PermissionState);
    const directory = directoryHandle(queryPermission);
    const opened = await openLocalDeltaTableFromDirectoryHandle(directory, {
      registryId: 'directory-access',
      tableName: 'events',
    });
    const objectUrlCallsAfterOpen = createObjectUrl.mock.calls.length;

    const first = await loadLocalDeltaRuntime('directory-access', {
      tableName: 'events',
    });
    const second = await loadLocalDeltaRuntime('directory-access', {
      tableName: 'events',
    });

    expect(queryPermission).toHaveBeenCalledTimes(2);
    expect(first.descriptor).toBe(opened.descriptor);
    expect(second.descriptor).toBe(opened.descriptor);
    expect(createObjectUrl).toHaveBeenCalledTimes(objectUrlCallsAfterOpen);
  });
});

function deltaTableFiles(partitionColumns: string[] = []): File[] {
  return [
    fileWithBrowserPath(
      '_delta_log/00000000000000000000.json',
      [
        JSON.stringify({ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }),
        JSON.stringify({
          metaData: {
            name: 'table_from_log',
            schemaString: JSON.stringify({
              type: 'struct',
              fields: [{ name: 'value', type: 'long', nullable: true, metadata: {} }],
            }),
            partitionColumns,
            configuration: {},
          },
        }),
      ].join('\n'),
      'application/json',
    ),
    fileWithBrowserPath('part-00001.parquet', 'parquet', 'application/vnd.apache.parquet'),
  ];
}

function mockResolvedCapabilities(capabilities: Record<string, string>): void {
  vi.mocked(resolve_delta_snapshot_from_manifest).mockImplementationOnce(
    async (_manifestJson: string, tableUri: string) =>
      JSON.stringify({
        ...KERNEL_FACTS,
        table_uri: tableUri,
        snapshot_version: 0,
        browser_compatibility: { capabilities },
        required_capabilities: { capabilities },
        active_files: [
          {
            path: 'part-00001.parquet',
            size_bytes: 7,
            partition_values: {},
            stats: JSON.stringify({ numRecords: 1 }),
          },
        ],
      }),
  );
}

function mockKernelCatalogSchema(
  kernelSchema: unknown,
  partitionColumns?: unknown,
  partitionTypes?: unknown,
): void {
  mockKernelSnapshot({
    kernel_schema: kernelSchema,
    partition_columns: partitionColumns,
    partition_column_types: partitionTypes,
  });
}

function mockKernelSnapshot(fields: Record<string, unknown>): void {
  vi.mocked(resolve_delta_snapshot_from_manifest).mockImplementationOnce(
    async (_manifestJson, tableUri, version) =>
      JSON.stringify({
        table_uri: tableUri,
        snapshot_version: version ?? 0,
        ...KERNEL_FACTS,
        active_files: [],
        ...fields,
      }),
  );
}

function deltaHistoryTableFiles(): File[] {
  const base = deltaTableFiles();
  return [
    fileWithBrowserPath(
      '_delta_log/00000000000000000000.json',
      [
        JSON.stringify({
          commitInfo: {
            timestamp: Date.parse('2027-01-01T00:00:00Z'),
            operation: 'CREATE TABLE',
            engineInfo: 'delta-test',
          },
        }),
        localTableMetadataLogText(),
      ].join('\n'),
      'application/json',
    ),
    fileWithBrowserPath(
      '_delta_log/00000000000000000002.json',
      [
        JSON.stringify({
          commitInfo: {
            timestamp: Date.parse('2027-01-01T00:00:02Z'),
            operation: 'WRITE',
            engineInfo: 'delta-test',
          },
        }),
        JSON.stringify({ remove: { path: 'old.parquet' } }),
        JSON.stringify({ add: { path: 'part-00001.parquet', size: 7 } }),
      ].join('\n'),
      'application/json',
    ),
    fileWithBrowserPath(
      '_delta_log/00000000000000000003.json',
      JSON.stringify({
        commitInfo: {
          timestamp: Date.parse('2027-01-01T00:00:03Z'),
          operation: 'WRITE',
          engineInfo: 'delta-test',
        },
      }),
      'application/json',
    ),
    ...base.filter((file) => !file.webkitRelativePath.endsWith('00000000000000000000.json')),
  ];
}

function localTableMetadataLogText(): string {
  return [
    JSON.stringify({ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }),
    JSON.stringify({
      metaData: {
        name: 'table_from_log',
        schemaString: JSON.stringify({
          type: 'struct',
          fields: [{ name: 'value', type: 'long', nullable: true, metadata: {} }],
        }),
        partitionColumns: [],
        configuration: {},
      },
    }),
  ].join('\n');
}

function fileWithBrowserPath(relativePath: string, body: string, type: string): File {
  const file = new File([body], relativePath.split('/').at(-1) ?? relativePath, {
    type,
    lastModified: 1_797_000_000_000,
  });
  Object.defineProperty(file, 'webkitRelativePath', {
    configurable: true,
    value: `table-root/${relativePath}`,
  });
  return file;
}

function connectedCatalog(id: string, persistence: LocalDeltaPersistenceMode): ConnectedCatalog {
  const storageLocation = `browser-local://delta-table/${encodeURIComponent(id)}`;
  const logicalTable = createLocalDeltaCanonicalTable({
    registryId: id,
    tableName: id,
  });
  return {
    ...SAMPLE_CONNECTED_CATALOG,
    id: localDeltaConnectionId(id),
    catalogName: 'local-delta',
    alias: id,
    kind: 'local',
    storage: 'local',
    region: 'browser-local',
    schemas: [
      {
        name: 'default',
        tables: [
          {
            id: `default.${id}`,
            name: id,
            snapshot: 0,
            rows: 1,
            files: 1,
            size: '7 bytes',
            protocol: 'r1/w2',
            uri: storageLocation,
            localRegistryId: id,
            localPersistence: persistence,
            logicalTable,
            catalogMetadataJson: toJson(
              TableMetadataSchema,
              create(TableMetadataSchema, {
                table: logicalTable,
                storageLocation,
              }),
            ) as Readonly<Record<string, unknown>>,
            source: {
              id: `source-${id}`,
              kind: 'local',
              storage: storageLocation,
              region: 'browser-local',
              canonicalKey: `local|||${storageLocation}|||default|${id}`,
              connectedAt: id,
            },
          },
        ],
      },
    ],
  };
}

function directoryHandle(
  queryPermission: () => Promise<PermissionState>,
): LocalFileSystemDirectoryHandle {
  const files = deltaTableFiles();
  const commit = files.find((file) => file.name.endsWith('.json'))!;
  const data = files.find((file) => file.name.endsWith('.parquet'))!;
  const logDirectory: LocalFileSystemDirectoryHandle = {
    kind: 'directory',
    name: '_delta_log',
    async *entries() {
      yield [
        '00000000000000000000.json',
        {
          kind: 'file' as const,
          name: '00000000000000000000.json',
          getFile: async () => commit,
        },
      ];
    },
  };
  return {
    kind: 'directory',
    name: 'table-root',
    queryPermission,
    async *entries() {
      yield ['_delta_log', logDirectory];
      yield [
        'part-00001.parquet',
        {
          kind: 'file' as const,
          name: 'part-00001.parquet',
          getFile: async () => data,
        },
      ];
    },
  };
}
