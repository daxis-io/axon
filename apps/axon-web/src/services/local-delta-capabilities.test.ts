import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { IDBFactory } from 'fake-indexeddb';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

// Drives the shipping local-folder entry point through the real snapshot resolver in the
// compiled WASM glue, so the capability report under test is the one Rust actually emits.
vi.mock('../wasm/axon_web_wasm.js', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../wasm/axon_web_wasm.js')>();
  const { readFileSync: readWasm } = await import('node:fs');
  actual.initSync({
    module: readWasm(new URL('../wasm/axon_web_wasm_bg.wasm', import.meta.url)),
  });
  return {
    ...actual,
    default: vi.fn(async () => actual),
    resolve_delta_snapshot_from_manifest: vi.fn(actual.resolve_delta_snapshot_from_manifest),
  };
});

import { HandleStore } from '../persistence/handle-store.ts';
import {
  hasLocalDeltaRuntime,
  isCurrentLocalDeltaObjectUrl,
  loadLocalDeltaRuntime,
  localDeltaCommitHistory,
  openLocalDeltaTableFromFileList,
  releaseLocalDeltaObjectUrls,
  unregisterLocalDeltaRuntime,
} from './local-delta.ts';
import { PartitionColumnType } from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { resolve_delta_snapshot_from_manifest } from '../wasm/axon_web_wasm.js';

const DV_FIXTURE_ROOT = new URL(
  '../../tests/fixtures/delta-rs-table-with-deletion-logs/',
  import.meta.url,
);
const DV_CHECKPOINT = '_delta_log/00000000000000000020.checkpoint.parquet';
const DV_DATA_FILE = 'part-00000-cb251d5e-b665-437a-a9a7-fbfc5137c77d.c000.snappy.parquet';
const DV_DATA_FILE_SIZE = 10_499;
const V2_CHECKPOINT_UUID = '3a0d65cd-4b8d-4c5e-9a3e-2b1f4b6f0c11';

const DV_UNSUPPORTED = {
  name: 'LocalDeltaError',
  code: 'unsupported_delta_feature',
  message:
    'Selected local Delta table uses deletion vectors, which this browser runtime cannot apply.',
};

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

beforeEach(() => {
  Object.defineProperty(globalThis, 'indexedDB', { configurable: true, value: new IDBFactory() });
  Object.defineProperty(globalThis, 'localStorage', {
    configurable: true,
    value: new MemoryStorage(),
  });
});

afterEach(() => {
  releaseLocalDeltaObjectUrls();
});

describe('local Delta folders with checkpoint-only capability evidence', () => {
  it('rejects a Databricks deletion-vector checkpoint whose JSON commits were cleaned up', async () => {
    const checkpoint = new Uint8Array(readFileSync(new URL(DV_CHECKPOINT, DV_FIXTURE_ROOT)));
    const provenance = JSON.parse(
      readFileSync(new URL('provenance.json', DV_FIXTURE_ROOT), 'utf8'),
    ) as { files: Record<string, { sha256: string }> };
    expect(createHash('sha256').update(checkpoint).digest('hex')).toBe(
      provenance.files[DV_CHECKPOINT]?.sha256,
    );

    await expect(
      openLocalDeltaTableFromFileList(
        [
          tableFile(DV_CHECKPOINT, checkpoint),
          tableFile('_delta_log/_last_checkpoint', JSON.stringify({ version: 20, size: 5 })),
          tableFile(DV_DATA_FILE, new Uint8Array(DV_DATA_FILE_SIZE)),
        ],
        { registryId: 'checkpoint-only-dv-parquet' },
      ),
    ).rejects.toMatchObject(DV_UNSUPPORTED);
  });

  it('rejects a V2 checkpoint that carries a live deletion-vector add without a tombstone', async () => {
    const protocol = {
      protocol: {
        minReaderVersion: 3,
        minWriterVersion: 7,
        readerFeatures: ['deletionVectors', 'v2Checkpoint'],
        writerFeatures: ['deletionVectors', 'v2Checkpoint'],
      },
    };
    const metaData = tableMetadata({
      'delta.enableDeletionVectors': 'true',
      'delta.checkpointPolicy': 'v2',
    });
    const add = {
      add: {
        path: DV_DATA_FILE,
        partitionValues: {},
        size: DV_DATA_FILE_SIZE,
        modificationTime: 1_690_885_056_000,
        dataChange: false,
        stats: JSON.stringify({ numRecords: 100 }),
        deletionVector: {
          storageType: 'u',
          pathOrInlineDv: 'Q6Kt3y1b)0MgZSWwPunr',
          offset: 1,
          sizeInBytes: 36,
          cardinality: 2,
        },
      },
    };

    await expect(
      openLocalDeltaTableFromFileList(
        [
          tableFile(
            `_delta_log/00000000000000000020.checkpoint.${V2_CHECKPOINT_UUID}.json`,
            jsonLines({ checkpointMetadata: { version: 20 } }, protocol, metaData, add),
          ),
          tableFile('_delta_log/00000000000000000020.json', jsonLines(commitInfo('UPDATE'))),
          tableFile('_delta_log/_last_checkpoint', JSON.stringify({ version: 20, size: 4 })),
          tableFile(DV_DATA_FILE, new Uint8Array(DV_DATA_FILE_SIZE)),
        ],
        { registryId: 'checkpoint-only-dv-json' },
      ),
    ).rejects.toMatchObject(DV_UNSUPPORTED);
  });

  it.each([
    {
      name: 'checkpoint-only',
      snapshotVersion: undefined,
      partitionColumns: ['z_region', 'a_zone'],
    },
    { name: 'unpartitioned checkpoint-only', snapshotVersion: undefined, partitionColumns: [] },
    {
      name: 'pinned with stale JSON',
      snapshotVersion: 3,
      partitionColumns: ['z_region', 'a_zone'],
    },
    { name: 'unpartitioned and pinned with stale JSON', snapshotVersion: 3, partitionColumns: [] },
  ])(
    'uses the ordered Kernel partitions for $name',
    async ({ snapshotVersion, partitionColumns }) => {
      const protocol = { protocol: { minReaderVersion: 1, minWriterVersion: 2 } };
      const metadata = tableMetadata({}, partitionColumns);
      metadata.metaData.schemaString = JSON.stringify({
        type: 'struct',
        fields: [
          { name: 'id', type: 'long', nullable: true, metadata: {} },
          { name: 'a_zone', type: 'string', nullable: true, metadata: {} },
          { name: 'z_region', type: 'string', nullable: true, metadata: {} },
        ],
      });
      const add = {
        add: {
          path: 'part-00000.parquet',
          partitionValues: Object.fromEntries(partitionColumns.map((name) => [name, 'east'])),
          size: 7,
          modificationTime: 1_690_885_056_000,
          dataChange: false,
          stats: JSON.stringify({ numRecords: 1 }),
        },
      };

      const files = [
        tableFile(
          `_delta_log/00000000000000000003.checkpoint.${V2_CHECKPOINT_UUID}.json`,
          jsonLines({ checkpointMetadata: { version: 3 } }, protocol, metadata, add),
        ),
        tableFile('_delta_log/_last_checkpoint', JSON.stringify({ version: 3, size: 4 })),
        tableFile('part-00000.parquet', new Uint8Array(7)),
      ];
      if (snapshotVersion !== undefined) {
        const stale = tableMetadata({}, ['old_region']);
        stale.metaData.schemaString = JSON.stringify({
          type: 'struct',
          fields: [{ name: 'old_region', type: 'string', nullable: true, metadata: {} }],
        });
        files.push(
          tableFile(
            '_delta_log/00000000000000000000.json',
            jsonLines(commitInfo('CREATE TABLE'), protocol, stale),
          ),
          tableFile('_delta_log/00000000000000000004.json', jsonLines(commitInfo('WRITE'))),
        );
      }

      const registryId = 'checkpoint-ordered-partitions';
      try {
        const runtime = await openLocalDeltaTableFromFileList(files, {
          registryId,
          snapshotVersion,
        });
        const response: string = await vi
          .mocked(resolve_delta_snapshot_from_manifest)
          .mock.results.at(-1)?.value;
        const resolved = JSON.parse(response);
        expect(response.match(/"kernel_schema":/g)).toHaveLength(1);
        expect(response.match(/"partition_columns":/g)).toHaveLength(1);
        expect(resolved).toMatchObject({
          snapshot_reader: 'delta_kernel',
          snapshot_version: 3,
          partition_columns: partitionColumns,
        });
        expect(resolved.partition_column_types).toEqual(
          partitionColumns.length
            ? Object.fromEntries(partitionColumns.map((name) => [name, 'string']))
            : undefined,
        );
        expect(runtime.descriptor.snapshotVersion).toBe(3n);
        expect(runtime.descriptor.activeFiles.map((file) => file.path)).toEqual([
          'part-00000.parquet',
        ]);
        expect(runtime.descriptor.requiredCapabilities?.capabilities).toEqual([]);
        expect(runtime.descriptor.browserCompatibility?.capabilities).toEqual([]);
        expect(runtime.catalogMetadata.columns).toMatchObject([
          { name: 'id', type: 'long', nullable: true },
          { name: 'a_zone', type: 'string', nullable: true },
          { name: 'z_region', type: 'string', nullable: true },
        ]);
        expect(runtime.catalogMetadata).toMatchObject({
          partitionColumns,
          minReaderVersion: 1,
          minWriterVersion: 2,
        });
        expect(Object.keys(runtime.descriptor.partitionColumnTypes)).toEqual(
          [...partitionColumns].sort(),
        );
        expect(runtime.commits.map(({ v }) => v)).toEqual(snapshotVersion === undefined ? [] : [0]);
      } finally {
        await unregisterLocalDeltaRuntime(registryId);
      }
    },
  );
});

describe('local Delta folders with JSON-commit capability evidence', () => {
  it('uses the selected Kernel schema for latest and pinned local catalogs', async () => {
    const metadata = tableMetadata({}, ['region', 'area']);
    const area = { name: 'area', type: 'string', nullable: true, metadata: {} };
    const region = { name: 'region', type: 'string', nullable: false, metadata: {} };
    const value = { name: 'value', type: 'integer', nullable: true, metadata: {} };
    metadata.metaData.schemaString = JSON.stringify({ type: 'struct', fields: [area, region] });
    const files = [
      tableFile(
        '_delta_log/00000000000000000000.json',
        jsonLines(
          commitInfo('CREATE TABLE'),
          { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
          metadata,
          {
            add: {
              path: 'part-00000.parquet',
              partitionValues: { area: '1', region: 'east' },
              size: 7,
              modificationTime: 1_690_885_056_000,
              dataChange: true,
            },
          },
        ),
      ),
      tableFile(
        '_delta_log/00000000000000000001.json',
        jsonLines(commitInfo('ADD COLUMNS'), {
          metaData: {
            ...metadata.metaData,
            schemaString: JSON.stringify({ type: 'struct', fields: [area, region, value] }),
          },
        }),
      ),
      tableFile('part-00000.parquet', new Uint8Array(7)),
    ];
    const registryId = 'json-schema-evolution';
    try {
      const latest = await openLocalDeltaTableFromFileList(files, { registryId });
      const pinned = await openLocalDeltaTableFromFileList(files, {
        registryId,
        snapshotVersion: 0,
      });

      expect(latest.catalogMetadata).toMatchObject({
        latestSnapshotVersion: 1n,
        columns: [
          { name: 'area', type: 'string', nullable: true },
          { name: 'region', type: 'string', nullable: false },
          { name: 'value', type: 'integer', nullable: true },
        ],
        partitionColumns: ['region', 'area'],
      });
      expect(latest.descriptor.partitionColumnTypes).toEqual({
        area: PartitionColumnType.STRING,
        region: PartitionColumnType.STRING,
      });
      expect(latest.commits.map(({ v, current }) => [v, current])).toEqual([
        [1, true],
        [0, false],
      ]);
      expect(pinned.catalogMetadata).toMatchObject({
        latestSnapshotVersion: 0n,
        columns: [
          { name: 'area', type: 'string', nullable: true },
          { name: 'region', type: 'string', nullable: false },
        ],
        partitionColumns: ['region', 'area'],
      });
      expect(pinned.commits.map(({ v, current }) => [v, current])).toEqual([[0, true]]);
    } finally {
      await unregisterLocalDeltaRuntime(registryId);
    }
  });

  it('rejects a legacy-protocol change-data-feed table', async () => {
    // Writer version 4 enables change data feed through table configuration alone, with no
    // protocol feature list. Kernel refuses it, and local folders have no native engine to
    // fall back to.
    const add = {
      add: {
        path: 'part-00000.parquet',
        partitionValues: {},
        size: 7,
        modificationTime: 1_690_885_056_000,
        dataChange: true,
        stats: JSON.stringify({ numRecords: 1 }),
      },
    };

    await expect(
      openLocalDeltaTableFromFileList(
        [
          tableFile(
            '_delta_log/00000000000000000000.json',
            jsonLines(
              commitInfo('CREATE TABLE'),
              { protocol: { minReaderVersion: 1, minWriterVersion: 4 } },
              tableMetadata({ 'delta.enableChangeDataFeed': 'true' }),
              add,
            ),
          ),
          tableFile('part-00000.parquet', new Uint8Array(7)),
        ],
        { registryId: 'json-only-change-data-feed' },
      ),
    ).rejects.toMatchObject({
      name: 'LocalDeltaError',
      code: 'unsupported_delta_feature',
      message: 'Selected local Delta table requires unsupported features: change_data_feed.',
    });
  });
});

// The JSON-commit pre-scan used to decide these opens. Kernel decides them now, so each case pins
// what the ordinary folder open does with the selected snapshot.
describe('local Delta folders admitted by Kernel alone', () => {
  const dvFeatures = ['deletionVectors', 'v2Checkpoint'];
  const plain = protocol(1, 2);
  const plainAdd = addFile();
  const dvAdd = addFile({
    storageType: 'u',
    pathOrInlineDv: 'Q6Kt3y1b)0MgZSWwPunr',
    offset: 1,
    sizeInBytes: 36,
    cardinality: 1,
  });

  it.each([1, 2, 4, 5, 6])('opens a legacy writer version %i folder', async (writer) => {
    const runtime = await open({ [commit(0)]: [protocol(1, writer), named('events'), plainAdd] });
    expect(runtime.tableName).toBe('events');
    expect(runtime.catalogMetadata).toMatchObject({
      latestSnapshotVersion: 0n,
      minReaderVersion: 1,
      minWriterVersion: writer,
      fileCount: 1n,
    });
    expect(runtime.commits.map(({ v, current }) => [v, current])).toEqual([[0, true]]);
  });

  it('opens a pinned version without reading later unsupported metadata', async () => {
    const files = {
      [commit(0)]: [commitInfo('CREATE TABLE'), plain, named('events'), plainAdd],
      [commit(1)]: [
        commitInfo('SET TBLPROPERTIES'),
        protocol(3, 7, dvFeatures),
        named('renamed', { 'delta.enableDeletionVectors': 'true' }),
      ],
    };
    const pinned = await open(files, 0);
    expect(pinned.tableName).toBe('events');
    expect(pinned.descriptor.snapshotVersion).toBe(0n);
    expect(pinned.catalogMetadata).toMatchObject({ minReaderVersion: 1, minWriterVersion: 2 });
    expect(pinned.commits.map(({ v, current }) => [v, current])).toEqual([[0, true]]);
    await expect(open(files)).rejects.toMatchObject({ code: 'unsupported_delta_feature' });
  });

  it('takes the table name and protocol from a checkpoint without JSON commits', async () => {
    const runtime = await open(
      checkpoint(3, protocol(3, 7, ['v2Checkpoint']), named('events'), plainAdd),
    );
    expect(runtime.tableName).toBe('events');
    expect(runtime.catalogMetadata).toMatchObject({ minReaderVersion: 3, minWriterVersion: 7 });
    expect(runtime.commits).toEqual([]);
  });

  // The pre-scan refused these because of superseded history, or a property that the protocol
  // does not enable. The same tables already opened once their JSON commits were cleaned up.
  it.each<[string, LogActions, number[]]>([
    [
      'declares deletion vectors that no selected file uses',
      {
        [commit(0)]: [protocol(3, 7, dvFeatures), named('events'), plainAdd],
        ...checkpoint(3, protocol(3, 7, dvFeatures), named('events'), plainAdd),
      },
      [0],
    ],
    [
      'replaced a deletion-vector file',
      {
        [commit(1)]: [dvAdd],
        ...checkpoint(3, protocol(3, 7, dvFeatures), named('events'), plainAdd),
      },
      [1],
    ],
    [
      'dropped column mapping before the checkpoint',
      {
        [commit(1)]: [protocol(2, 5), named('events', { 'delta.columnMapping.mode': 'name' })],
        ...checkpoint(3, plain, named('events'), plainAdd),
      },
      [1],
    ],
    [
      'sets the deletion-vector property without the protocol feature',
      {
        [commit(0)]: [plain, named('events', { 'delta.enableDeletionVectors': 'true' }), plainAdd],
      },
      [0],
    ],
    [
      'has an unreadable commit older than the checkpoint',
      { [commit(0)]: [plain, '{bad'], ...checkpoint(3, plain, named('events'), plainAdd) },
      [0],
    ],
  ])('opens a folder whose log %s', async (_case, log, history) => {
    const runtime = await open(log);
    expect(runtime.descriptor.activeFiles.map(({ path }) => path)).toEqual(['part-00000.parquet']);
    expect(runtime.commits.map(({ v }) => v)).toEqual(history);
  });

  it.each<[string, LogActions, string]>([
    [
      'protocol features',
      { [commit(0)]: [protocol(3, 7, ['deletionVectors']), named('events'), plainAdd] },
      'Selected local Delta table requires unsupported features: deletionVectors, deletionVectors.',
    ],
    [
      'protocol features after a checkpoint',
      {
        ...checkpoint(3, plain, named('events'), plainAdd),
        [commit(4)]: [protocol(3, 7, ['rowTracking'])],
      },
      'Selected local Delta table requires unsupported features: rowTracking, rowTracking.',
    ],
    [
      'column mapping on reader 2',
      {
        [commit(0)]: [
          protocol(2, 5),
          named('events', { 'delta.columnMapping.mode': 'name' }),
          plainAdd,
        ],
      },
      "Selected local Delta table uses unsupported column mapping mode 'name'.",
    ],
    [
      'column mapping on reader 1',
      {
        [commit(0)]: [
          protocol(1, 5),
          named('events', { 'delta.columnMapping.mode': 'id' }),
          plainAdd,
        ],
      },
      "Selected local Delta table uses unsupported column mapping mode 'id'.",
    ],
    [
      'change data feed',
      {
        [commit(0)]: [
          protocol(1, 4),
          named('events', { 'delta.enableChangeDataFeed': 'true' }),
          plainAdd,
        ],
      },
      'Selected local Delta table requires unsupported features: change_data_feed.',
    ],
    [
      'a live deletion vector',
      { [commit(0)]: [plain, named('events'), dvAdd] },
      DV_UNSUPPORTED.message,
    ],
    [
      'features the log no longer proves',
      {
        [commit(0)]: [protocol(3, 7, ['rowTracking'])],
        ...checkpoint(3, protocol(2, 5), named('events'), plainAdd),
      },
      'table protocol/features are outside JSON operation tasks',
    ],
  ])('keeps the typed refusal for %s', async (_case, log, message) => {
    await expect(open(log)).rejects.toMatchObject({
      name: 'LocalDeltaError',
      code: 'unsupported_delta_feature',
      message,
    });
    expect(hasLocalDeltaRuntime('kernel-admission')).toBe(false);
  });

  it('names the unreadable commit when Kernel cannot replay the selected log', async () => {
    await expect(
      open({ [commit(0)]: [plain, named('events'), plainAdd, '{bad'] }),
    ).rejects.toMatchObject({
      name: 'LocalDeltaError',
      code: 'invalid_delta_log',
      message: expect.stringMatching(/^Could not parse _delta_log\/0{20}\.json line 4: /),
    });
  });

  it('keeps an unreadable tail commit named when older history is also unreadable', async () => {
    await expect(
      open({
        [commit(0)]: ['{stale'],
        ...checkpoint(3, plain, named('events'), plainAdd),
        [commit(4)]: [commitInfo('WRITE'), '{bad'],
      }),
    ).rejects.toMatchObject({
      code: 'invalid_delta_log',
      message: expect.stringMatching(/^Could not parse _delta_log\/0{19}4\.json line 2: /),
    });
  });

  it.each<[string, LogActions, number | undefined, string]>([
    [
      'a checkpoint is malformed',
      { [commit(0)]: ['{stale'], ...checkpoint(3, plain, named('events'), plainAdd, '{bad') },
      undefined,
      'malformed task response',
    ],
    [
      'a checkpoint has no metadata',
      { [commit(0)]: ['{stale'], ...checkpoint(3, plain, plainAdd) },
      undefined,
      'No table metadata found in delta log.',
    ],
    [
      'the requested version does not exist',
      { [commit(0)]: [plain, named('events'), plainAdd, '{bad'] },
      5,
      'No table version found.',
    ],
  ])('does not blame a malformed commit when %s', async (_case, log, version, message) => {
    const error: unknown = await open(log, version).catch((reason: unknown) => reason);
    expect(typeof error).toBe('string');
    expect(JSON.parse(error as string)).toMatchObject({ code: 'execution_failed', message });
  });

  it.each([undefined, 4])(
    'opens past history files that cannot be read (version %s)',
    async (snapshotVersion) => {
      const runtime = await open(
        {
          [commit(0)]: [plain, named('old'), commitInfo('WRITE')],
          [commit(1)]: ['null'],
          [commit(2)]: [{ commitInfo: { operation: 'WRITE', timestamp: 1e20 } }],
          ...checkpoint(3, plain, named('events'), plainAdd),
          [commit(4)]: [commitInfo('WRITE')],
        },
        snapshotVersion,
        { [commit(0)]: unreadable },
      );
      expect(runtime.descriptor.snapshotVersion).toBe(4n);
      expect(runtime.tableName).toBe('events');
      expect(runtime.commits.map(({ v, op, current }) => [v, op, current])).toEqual([
        [4, 'WRITE', true],
        [2, 'UNKNOWN', false],
        [1, 'UNKNOWN', false],
        [0, 'UNKNOWN', false],
      ]);
    },
  );

  it('keeps the Kernel refusal when its diagnostic file cannot be read', async () => {
    await expect(
      open({ [commit(0)]: [protocol(3, 7, ['rowTracking']), named('events'), plainAdd] }, 0, {
        [commit(0)]: unreadable,
      }),
    ).rejects.toMatchObject({
      name: 'LocalDeltaError',
      code: 'unsupported_delta_feature',
      message: 'table protocol/features are outside JSON operation tasks',
    });
  });

  it('keeps the Kernel failure when a replayed commit cannot be read again', async () => {
    const error: unknown = await open(
      { [commit(0)]: [plain, named('events'), plainAdd, '{bad'] },
      undefined,
      { [commit(0)]: unreadable },
    ).catch((reason: unknown) => reason);
    expect(JSON.parse(error as string)).toMatchObject({
      code: 'execution_failed',
      message: 'malformed task response',
    });
  });

  it('does not name features from before a malformed commit', async () => {
    await expect(
      open({
        [commit(1)]: [protocol(3, 7, ['deletionVectors'])],
        [commit(2)]: ['{bad'],
        [commit(3)]: [commitInfo('WRITE')],
        ...checkpoint(3, protocol(3, 7, ['rowTracking']), named('events'), plainAdd),
      }),
    ).rejects.toMatchObject({
      code: 'unsupported_delta_feature',
      message: 'table protocol/features are outside JSON operation tasks',
    });
  });

  it.each<[string, LogActions]>([
    ['history', { [commit(0)]: [plain, named('events'), plainAdd] }],
    ['a refusal', { [commit(0)]: [protocol(3, 7, ['rowTracking']), named('events'), plainAdd] }],
    ['a failure', { [commit(0)]: [plain, named('events'), plainAdd, '{bad'] }],
  ])('stays cancelled when the read for %s fails after an abort', async (_case, log) => {
    const controller = new AbortController();
    await expect(
      open(
        log,
        undefined,
        {
          [commit(0)]: () => {
            controller.abort();
            return unreadable();
          },
        },
        controller.signal,
      ),
    ).rejects.toMatchObject({ name: 'AbortError' });
    expect(hasLocalDeltaRuntime('kernel-admission')).toBe(false);
  });

  // Before the cutover a checkpoint-only import took its folder name, here `dv_table`.
  it('keeps the saved name of a checkpoint-only table that a new import would name differently', async () => {
    const registryId = 'kernel-saved-name';
    const files = folder(checkpoint(3, plain, named('events'), plainAdd));
    try {
      const imported = await openLocalDeltaTableFromFileList(files, { registryId });
      expect(imported.tableName).toBe('events');
      const saved = await loadLocalDeltaRuntime(registryId, { tableName: 'dv_table' });
      expect(saved.tableName).toBe('dv_table');
      expect(saved.descriptor.snapshotVersion).toBe(3n);
    } finally {
      await unregisterLocalDeltaRuntime(registryId);
    }
  });

  it('keeps the registered table when a replacement folder is refused', async () => {
    const registryId = 'kernel-replacement';
    const original = {
      [commit(0)]: [plain, named('events'), plainAdd],
      [commit(1)]: [commitInfo('WRITE')],
    };
    const revoke = vi.spyOn(URL, 'revokeObjectURL');
    try {
      const latest = await openLocalDeltaTableFromFileList(folder(original), { registryId });
      const pinned = await loadLocalDeltaRuntime(registryId, { snapshotVersion: 0 });
      const store = new HandleStore({
        databaseName: 'axon-local-delta-registry',
        version: 1,
        storeName: 'tables',
      });
      const record = await store.get(registryId);
      expect(record).toBeDefined();

      const refused = { [commit(0)]: [protocol(3, 7, ['rowTracking']), named('other'), plainAdd] };
      await expect(
        openLocalDeltaTableFromFileList(folder(refused), { registryId }),
      ).rejects.toMatchObject({ code: 'unsupported_delta_feature' });

      const revoked = new Set(revoke.mock.calls.map(([url]) => url));
      for (const runtime of [latest, pinned]) {
        for (const { url } of runtime.descriptor.activeFiles) {
          expect(revoked.has(url)).toBe(false);
          expect(isCurrentLocalDeltaObjectUrl(registryId, url)).toBe(true);
        }
      }
      expect(await loadLocalDeltaRuntime(registryId)).toBe(latest);
      expect(await loadLocalDeltaRuntime(registryId, { snapshotVersion: 0 })).toBe(pinned);
      expect(localDeltaCommitHistory(registryId)?.map(({ v }) => v)).toEqual([1, 0]);
      expect(localDeltaCommitHistory(registryId, 0)?.map(({ v }) => v)).toEqual([0]);
      expect(await store.get(registryId)).toEqual(record);
      expect(localStorage.getItem('axon-local-delta-active-id')).toBe(registryId);
    } finally {
      revoke.mockRestore();
      await unregisterLocalDeltaRuntime(registryId);
    }
  });

  function folder(log: LogActions): File[] {
    return [
      ...Object.entries(log).map(([path, actions]) => tableFile(path, jsonLines(...actions))),
      tableFile('part-00000.parquet', new Uint8Array(7)),
    ];
  }

  // The browser reports this when a selected file is moved or changed on disk. Kernel reads
  // through object URLs, so only the editor's own reads fail.
  function unreadable(): Promise<string> {
    return Promise.reject(new DOMException('The file could not be read.', 'NotReadableError'));
  }

  async function open(
    log: LogActions,
    snapshotVersion?: number,
    reads: Record<string, () => Promise<string>> = {},
    signal?: AbortSignal,
  ) {
    const registryId = 'kernel-admission';
    const files = folder(log);
    Object.keys(log).forEach((path, index) => {
      if (reads[path]) Object.defineProperty(files[index], 'text', { value: reads[path] });
    });
    try {
      return await openLocalDeltaTableFromFileList(files, { registryId, snapshotVersion, signal });
    } finally {
      if (hasLocalDeltaRuntime(registryId)) await unregisterLocalDeltaRuntime(registryId);
    }
  }
});

type LogActions = Record<string, unknown[]>;

function commit(version: number): string {
  return `_delta_log/${String(version).padStart(20, '0')}.json`;
}

function checkpoint(version: number, ...actions: unknown[]): LogActions {
  const prefix = `_delta_log/${String(version).padStart(20, '0')}`;
  return {
    [`${prefix}.checkpoint.${V2_CHECKPOINT_UUID}.json`]: [
      { checkpointMetadata: { version } },
      ...actions,
    ],
    '_delta_log/_last_checkpoint': [{ version, size: actions.length + 1 }],
  };
}

function protocol(minReaderVersion: number, minWriterVersion: number, features?: string[]) {
  return {
    protocol: {
      minReaderVersion,
      minWriterVersion,
      ...(features && { readerFeatures: features, writerFeatures: features }),
    },
  };
}

function named(name: string, configuration: Record<string, string> = {}) {
  return { metaData: { ...tableMetadata(configuration).metaData, name } };
}

function addFile(deletionVector?: Record<string, unknown>) {
  return {
    add: {
      path: 'part-00000.parquet',
      partitionValues: {},
      size: 7,
      modificationTime: 1_690_885_056_000,
      dataChange: true,
      stats: JSON.stringify({ numRecords: 1 }),
      ...(deletionVector && { deletionVector }),
    },
  };
}

function tableMetadata(configuration: Record<string, string>, partitionColumns: string[] = []) {
  return {
    metaData: {
      id: 'bc4dc621-70d1-4392-86c0-fb1cf9d0f04a',
      format: { provider: 'parquet', options: {} },
      schemaString: JSON.stringify({
        type: 'struct',
        fields: [{ name: 'id', type: 'long', nullable: true, metadata: {} }],
      }),
      partitionColumns,
      configuration,
      createdTime: 1_690_885_055_727,
    },
  };
}

function commitInfo(operation: string) {
  return { commitInfo: { timestamp: 1_690_885_085_712, operation } };
}

function jsonLines(...actions: unknown[]): string {
  return actions
    .map((action) => (typeof action === 'string' ? action : JSON.stringify(action)))
    .join('\n');
}

function tableFile(relativePath: string, body: string | Uint8Array<ArrayBuffer>): File {
  const file = new File([body], relativePath.split('/').at(-1) ?? relativePath, {
    lastModified: 1_797_000_000_000,
  });
  Object.defineProperty(file, 'webkitRelativePath', {
    configurable: true,
    value: `dv-table/${relativePath}`,
  });
  return file;
}
