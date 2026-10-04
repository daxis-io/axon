import { create } from '@bufbuild/protobuf';
import { beforeEach, describe, expect, it } from 'vitest';
import {
  BrowserHttpFileDescriptorSchema,
  BrowserHttpSnapshotDescriptorSchema,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import {
  clearPublicObjectStorageRuntimeCache,
  listBoundedPublicCheckpointObjects,
  lookupPublicObjectStorageRuntimeCache,
  parsePublicObjectStorageTableRoot,
  preflightPublicObjectStorageDescriptorRangeRead,
  registerPublicObjectStorageRuntimeCache,
} from './object-storage.ts';

function descriptor(snapshotVersion: bigint) {
  return create(BrowserHttpSnapshotDescriptorSchema, {
    tableUri: 'gs://public-bucket/events',
    snapshotVersion,
    activeFiles: [
      create(BrowserHttpFileDescriptorSchema, {
        path: 'part.parquet',
        url: 'https://storage.googleapis.com/public-bucket/events/part.parquet',
        sizeBytes: 7n,
      }),
    ],
  });
}

const preflight = [
  {
    path: 'part.parquet',
    url: 'https://storage.googleapis.com/public-bucket/events/part.parquet',
    size_bytes: 7,
    object_etag: '"strong-etag"',
  },
];

describe('public object storage runtime cache ownership', () => {
  beforeEach(() => {
    clearPublicObjectStorageRuntimeCache();
  });

  it('does not let an aborted stale run overwrite the current cache entry', () => {
    expect(
      registerPublicObjectStorageRuntimeCache({
        provider: 'gcs',
        tableUri: 'gs://public-bucket/events',
        snapshot: { kind: 'latest' },
        descriptor: descriptor(2n),
        preflight,
      }),
    ).toBe(true);
    const controller = new AbortController();
    controller.abort();

    expect(
      registerPublicObjectStorageRuntimeCache({
        provider: 'gcs',
        tableUri: 'gs://public-bucket/events',
        snapshot: { kind: 'latest' },
        descriptor: descriptor(1n),
        preflight,
        signal: controller.signal,
      }),
    ).toBe(false);
    expect(
      lookupPublicObjectStorageRuntimeCache({
        provider: 'gcs',
        tableUri: 'gs://public-bucket/events',
        snapshot: { kind: 'latest' },
      })?.descriptor.snapshotVersion,
    ).toBe(2n);
  });

  it('preserves AbortError when cancellation wins during Parquet preflight', async () => {
    const controller = new AbortController();

    await expect(
      preflightPublicObjectStorageDescriptorRangeRead({
        descriptor: descriptor(1n),
        signal: controller.signal,
        preflightParquetMetadataForTargets: async () => {
          controller.abort();
          return '[]';
        },
      }),
    ).rejects.toMatchObject({ name: 'AbortError' });
  });
});

describe('bounded public checkpoint discovery', () => {
  const root = parsePublicObjectStorageTableRoot({
    provider: 'gcs',
    tableUri: 'gs://public-bucket/events',
  });
  const entry =
    '<Contents><Key>events/_delta_log/00000000000000000005.checkpoint.parquet</Key><Size>17</Size><ETag>"checkpoint-v5"</ETag></Contents>';

  it('admits one strongly identified object under the selected root', async () => {
    const requests: string[] = [];
    const objects = await listBoundedPublicCheckpointObjects(root, {
      fetch: async (input) => {
        requests.push(String(input));
        return new Response(
          `<ListBucketResult><IsTruncated>false</IsTruncated>${entry}</ListBucketResult>`,
        );
      },
    });
    expect(new URL(requests[0]!).searchParams.get('max-keys')).toBe('65');
    expect(objects).toEqual([
      {
        relative_path: '_delta_log/00000000000000000005.checkpoint.parquet',
        url: 'https://storage.googleapis.com/public-bucket/events/_delta_log/00000000000000000005.checkpoint.parquet',
        size_bytes: 17,
        etag: '"checkpoint-v5"',
      },
    ]);
  });

  it('rejects an incomplete page and weak identity', async () => {
    for (const xml of [
      `<ListBucketResult><IsTruncated>true</IsTruncated>${entry}</ListBucketResult>`,
      `<ListBucketResult>${entry.replace('"checkpoint-v5"', 'W/&quot;checkpoint-v5&quot;')}</ListBucketResult>`,
    ]) {
      await expect(
        listBoundedPublicCheckpointObjects(root, {
          fetch: async () => new Response(xml),
        }),
      ).rejects.toThrow();
    }
  });

  it('does not admit a page after its connection check is cancelled', async () => {
    const controller = new AbortController();
    await expect(
      listBoundedPublicCheckpointObjects(root, {
        signal: controller.signal,
        fetch: async () => {
          controller.abort();
          return new Response(`<ListBucketResult>${entry}</ListBucketResult>`);
        },
      }),
    ).rejects.toMatchObject({ name: 'AbortError' });
  });
});
