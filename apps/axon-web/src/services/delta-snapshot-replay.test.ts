import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { initSync, resolve_delta_snapshot_from_manifest } from '../wasm/axon_web_wasm.js';

// Runs the snapshot resolver from the compiled WASM glue, the same entry point the local-folder
// and public object-storage paths call, so the replay under test is the one Rust actually ships.

const DV_FIXTURE_ROOT = new URL(
  '../../tests/fixtures/delta-rs-table-with-deletion-logs/',
  import.meta.url,
);
const DV_CHECKPOINT = '_delta_log/00000000000000000020.checkpoint.parquet';
const TABLE_URI = 'browser-local://delta-table/table-with-deletion-logs';

const DV_REFUSAL = {
  code: 'unsupported_feature',
  target: 'browser_wasm',
  fallback_reason: {
    capability_gate: { capability: 'deletion_vectors', required_state: 'supported' },
  },
};

const objectUrls: string[] = [];

beforeAll(() => {
  initSync({ module: readFileSync(new URL('../wasm/axon_web_wasm_bg.wasm', import.meta.url)) });
});

afterEach(() => {
  for (const url of objectUrls.splice(0)) URL.revokeObjectURL(url);
});

describe('browser Kernel admission of a Databricks deletion-vector checkpoint', () => {
  // The checkpoint lists the live add(p, dvB) before the same-path tombstones remove(p, no DV)
  // and remove(p, dvA). Kernel and delta-rs resolve it to one live file carrying a DV.
  it('refuses the checkpoint before returning a browser scan descriptor', async () => {
    await expect(
      resolve({
        [DV_CHECKPOINT]: vendoredCheckpoint(),
        '_delta_log/_last_checkpoint': JSON.stringify({ version: 20, size: 5 }),
      }),
    ).rejects.toMatchObject(DV_REFUSAL);
  });

  // Turning delta.enableDeletionVectors off without a purge leaves the deletion vector live, so
  // the live file is the only remaining evidence and must still require the native-only capability.
  it('keeps the deletion-vector gate after the table property is turned off', async () => {
    const opening = resolve({
      [DV_CHECKPOINT]: vendoredCheckpoint(),
      '_delta_log/00000000000000000021.json': [
        {
          commitInfo: {
            timestamp: 1_690_885_090_000,
            operation: 'SET TBLPROPERTIES',
            operationParameters: { properties: '{"delta.enableDeletionVectors":"false"}' },
          },
        },
        {
          metaData: {
            id: 'bc4dc621-70d1-4392-86c0-fb1cf9d0f04a',
            format: { provider: 'parquet', options: {} },
            schemaString: JSON.stringify({
              type: 'struct',
              fields: [
                ['address', 'string'],
                ['age', 'double'],
                ['company', 'string'],
                ['id', 'long'],
                ['name', 'string'],
                ['nbr', 'long'],
                ['phone_number', 'string'],
              ].map(([name, type]) => ({ name, type, nullable: true, metadata: {} })),
            }),
            partitionColumns: [],
            configuration: { 'delta.enableDeletionVectors': 'false' },
            createdTime: 1_690_885_055_727,
          },
        },
      ]
        .map((action) => JSON.stringify(action))
        .join('\n'),
      '_delta_log/_last_checkpoint': JSON.stringify({ version: 20, size: 5 }),
    });

    await expect(opening).rejects.toMatchObject(DV_REFUSAL);
  });
});

function vendoredCheckpoint(): Uint8Array<ArrayBuffer> {
  const checkpoint = new Uint8Array(readFileSync(new URL(DV_CHECKPOINT, DV_FIXTURE_ROOT)));
  const provenance = JSON.parse(
    readFileSync(new URL('provenance.json', DV_FIXTURE_ROOT), 'utf8'),
  ) as { files: Record<string, { sha256: string }> };
  expect(createHash('sha256').update(checkpoint).digest('hex')).toBe(
    provenance.files[DV_CHECKPOINT]?.sha256,
  );
  return checkpoint;
}

async function resolve(
  logObjects: Record<string, string | Uint8Array<ArrayBuffer>>,
): Promise<string> {
  const objects = Object.entries(logObjects).map(([relativePath, body]) => {
    const blob = new Blob([body]);
    const url = URL.createObjectURL(blob);
    objectUrls.push(url);
    return { relative_path: relativePath, url, size_bytes: blob.size };
  });
  try {
    return await resolve_delta_snapshot_from_manifest(JSON.stringify({ objects }), TABLE_URI, undefined);
  } catch (error) {
    throw typeof error === 'string' ? JSON.parse(error) : error;
  }
}
