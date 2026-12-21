// Deterministic Delta metadata for the storage fault replay.
//
// The replay needs a spill-forcing table, and the prod-like Delta table is too small to spill. This
// writes a single-commit Delta log (version 0) whose 16 `add` actions all name the existing pinned
// `page-index-ab` Parquet object. The log is the source of truth for the snapshot: the browser
// resolver reads it, verifies its SHA-256, and builds the active-file descriptor from it. The physical
// bytes are the one pinned object, addressed per add by URL; the logical paths are per segment.
//
//   node scripts/storage-fault-replay-delta-fixture.mjs          # rewrite the fixture
//   node scripts/storage-fault-replay-delta-fixture.mjs --check  # fail if the checked-in files differ

import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const APP_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');

export const DATA_OBJECT_URL_PATH = '/fixtures/prod-like/page-index-ab/event-id.parquet';
export const DATA_OBJECT_FILE = resolve(APP_ROOT, 'public', DATA_OBJECT_URL_PATH.slice(1));
export const DATA_OBJECT_SHA256 =
  '27c03fe1530ad0de3da608192d3a7742ad0c07884e9176daec98ec098ec66a2e';
export const DATA_OBJECT_BYTES = 654095;

export const FIXTURE_ROOT_URL_PATH = '/fixtures/storage-fault-replay/';
export const LOG_RELATIVE_PATH = '_delta_log/00000000000000000000.json';
export const MANIFEST_FILE = resolve(
  APP_ROOT,
  'public/fixtures/storage-fault-replay/delta-log-manifest.json',
);
export const LOG_FILE = resolve(
  APP_ROOT,
  'public/fixtures/storage-fault-replay/',
  LOG_RELATIVE_PATH,
);

export const SEGMENT_COUNT = 16;
export const EXPECTED_VERSION = 0;
export const TABLE_ID = '5f3b2c1e-57a6-4f00-8000-00000000fa17';
export const PARTITION_COLUMN_TYPES = { segment: 'int64' };

const SCHEMA = {
  type: 'struct',
  fields: [
    { name: 'event_id', type: 'long', nullable: false, metadata: {} },
    { name: 'payload', type: 'string', nullable: false, metadata: {} },
    { name: 'segment', type: 'long', nullable: false, metadata: {} },
  ],
};

export function sha256Hex(bytes) {
  return createHash('sha256').update(bytes).digest('hex');
}

// Builds the commit and manifest from the pinned data object's bytes. Refuses bytes that do not match
// the pin, so a regenerated fixture cannot silently point at a different object.
export function buildStorageFaultReplayFixture(dataObjectBytes) {
  if (dataObjectBytes.byteLength !== DATA_OBJECT_BYTES) {
    throw new Error(
      `data object is ${dataObjectBytes.byteLength} bytes, expected ${DATA_OBJECT_BYTES}`,
    );
  }
  const dataSha = sha256Hex(dataObjectBytes);
  if (dataSha !== DATA_OBJECT_SHA256) {
    throw new Error(`data object sha256 is ${dataSha}, expected ${DATA_OBJECT_SHA256}`);
  }

  const lines = [
    JSON.stringify({ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }),
    JSON.stringify({
      metaData: {
        id: TABLE_ID,
        name: 'axon_storage_fault_replay',
        description: null,
        format: { provider: 'parquet', options: {} },
        schemaString: JSON.stringify(SCHEMA),
        partitionColumns: ['segment'],
        createdTime: 0,
        configuration: {},
      },
    }),
    ...Array.from({ length: SEGMENT_COUNT }, (_, segment) =>
      JSON.stringify({
        add: {
          path: `segment=${segment}/event-id.parquet`,
          partitionValues: { segment: String(segment) },
          size: DATA_OBJECT_BYTES,
          modificationTime: 0,
          dataChange: true,
        },
      }),
    ),
  ];
  const commitText = `${lines.join('\n')}\n`;
  const commitBytes = Buffer.from(commitText, 'utf8');

  const manifest = {
    schema_version: 1,
    fixture_revision: 'local-storage-fault-replay-v1',
    table_root_url_path: FIXTURE_ROOT_URL_PATH,
    expected_version: EXPECTED_VERSION,
    partition_column_types: PARTITION_COLUMN_TYPES,
    data_object: {
      url_path: DATA_OBJECT_URL_PATH,
      size_bytes: DATA_OBJECT_BYTES,
      sha256: dataSha,
    },
    log_object: {
      relative_path: LOG_RELATIVE_PATH,
      url_path: `${FIXTURE_ROOT_URL_PATH}${LOG_RELATIVE_PATH}`,
      size_bytes: commitBytes.byteLength,
      sha256: sha256Hex(commitBytes),
    },
    active_file_count: SEGMENT_COUNT,
  };
  return { commitText, manifest, manifestText: `${JSON.stringify(manifest, null, 2)}\n` };
}

function main() {
  const check = process.argv.includes('--check');
  const built = buildStorageFaultReplayFixture(readFileSync(DATA_OBJECT_FILE));
  if (check) {
    const current = {
      commit: existsSync(LOG_FILE) ? readFileSync(LOG_FILE, 'utf8') : undefined,
      manifest: existsSync(MANIFEST_FILE) ? readFileSync(MANIFEST_FILE, 'utf8') : undefined,
    };
    if (current.commit !== built.commitText || current.manifest !== built.manifestText) {
      console.error('storage fault replay Delta fixture differs from the generator output');
      process.exit(1);
    }
    console.log(
      `storage fault replay Delta fixture matches (log sha256 ${built.manifest.log_object.sha256})`,
    );
    return;
  }
  mkdirSync(dirname(LOG_FILE), { recursive: true });
  writeFileSync(LOG_FILE, built.commitText);
  writeFileSync(MANIFEST_FILE, built.manifestText);
  console.log(`wrote ${LOG_FILE} (sha256 ${built.manifest.log_object.sha256})`);
}

if (process.argv[1] !== undefined && fileURLToPath(import.meta.url) === resolve(process.argv[1])) {
  main();
}
