// Pinned inputs for the storage fault replay. The spec and the unit tests read these same values, and
// `scripts/storage-fault-replay-delta-fixture.mjs --check` proves the checked-in Delta files match the
// generator. Changing any pin is a fixture change, reviewed as such.

export const STORAGE_FAULT_REPLAY_FIXTURE = {
  // The existing Parquet object the Delta adds address. Pinned in the replay and in the generator.
  dataObjectUrlPath: '/fixtures/prod-like/page-index-ab/event-id.parquet',
  dataObjectSha256: '27c03fe1530ad0de3da608192d3a7742ad0c07884e9176daec98ec098ec66a2e',
  dataObjectBytes: 654095,
  // The single-commit Delta table written over that object.
  tableRootUrlPath: '/fixtures/storage-fault-replay/',
  deltaManifestUrlPath: '/fixtures/storage-fault-replay/delta-log-manifest.json',
  deltaManifestSha256: '4b1692dd54b6dc3881e63b3ae33f9b750ecf8f8a22132634b85b411e1d90081f',
  deltaLogUrlPath: '/fixtures/storage-fault-replay/_delta_log/00000000000000000000.json',
  deltaLogSha256: 'f0e28d6e5deac7536aec28f2af020abeb1aee28101f3dd80976dd8f7e2318999',
  snapshotVersion: 0,
  activeFileCount: 16,
  partitionColumnTypes: { segment: 'int64' },
  // Origin-relative identity of the resolved snapshot (table, version, every active file's URL,
  // size and partition values). See snapshotIdentity() in delta-log-descriptor.ts.
  snapshotIdentitySha256: '26a2a8a294c50aaa1dce13ef9289bf4f85b077145e807687080b4cf492fff673',
  unionSegments: 16,
  memoryProfileMiB: '64',
} as const;

export const STORAGE_FAULT_REPLAY_PINS = {
  ...STORAGE_FAULT_REPLAY_FIXTURE,
  // The fault: a data read of the query itself. Bootstrap reads the footers when the snapshot opens, so
  // the query's data reads are outside bootstrap. This range was read by the query phase of CI run
  // 50828089168 (the earlier openParquetDataset design; its evidence file is not checked in). If the
  // Delta query's first matching read differs, faults_fired is 0 and the replay fails before comparing.
  faultRange: 'bytes=4-3311',
  faultRequestedBytes: 3308,
  faultDeliveredBytes: 1654,
  faultOccurrence: 1,
  faultCode: 'object_store_protocol',
} as const;

export const STORAGE_IDENTITY_REPLAY_PINS = {
  ...STORAGE_FAULT_REPLAY_FIXTURE,
  fault: {
    kind: 'etag_mismatch',
    range: 'bytes=4-3311',
    occurrence: 1,
    requested_bytes: 3308,
    delivered_bytes: 3308,
    expected_etag: `"${STORAGE_FAULT_REPLAY_FIXTURE.dataObjectSha256}"`,
    wrong_etag: '"storage-fault-wrong-object"',
    body_sha256: '155a4ba6176b5ef911ffe7a6183216b84db398431b109963ac2f093ed71a7894',
  },
} as const;
