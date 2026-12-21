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

import {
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
        expect(runtime.catalogMetadata.partitionColumns).toEqual(partitionColumns);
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

  it('rejects a legacy-protocol change-data-feed table that the commit scan lets through', async () => {
    // Writer version 4 enables change data feed through table configuration alone, with no
    // protocol feature list for the JSON-commit scan to reject. The resolver reports it as
    // native_only, and local folders have no native engine to fall back to.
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
  return actions.map((action) => JSON.stringify(action)).join('\n');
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
