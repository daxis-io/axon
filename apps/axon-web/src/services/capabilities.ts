import type {
  CapabilityKey,
  CapabilityMatrixRow,
  CapabilityState,
  ExecutionTarget,
} from './types.ts';

// Snapshot admission uses NativeOnly to reject a browser read. It does not establish native support.
// Standard engines supply the defaults. Private reads override only verified capabilities.
const BROWSER: Partial<Record<CapabilityKey, CapabilityState>> = {
  browser_external_memory: 'unsupported',
  change_data_feed: 'unsupported',
  column_mapping: 'unsupported',
  deletion_vectors: 'unsupported',
  multi_partition_execution: 'unsupported',
  proxy_access: 'supported',
  range_reads: 'supported',
  signed_url_access: 'supported',
  time_travel: 'supported',
  timestamp_ntz: 'unsupported',
  unknown_protocol_features: 'unsupported',
};

const NATIVE: Partial<Record<CapabilityKey, CapabilityState>> = {
  browser_external_memory: 'unsupported',
  change_data_feed: 'unsupported',
  column_mapping: 'unsupported',
  deletion_vectors: 'unsupported',
  multi_partition_execution: 'supported',
  proxy_access: 'unsupported',
  range_reads: 'supported',
  signed_url_access: 'unsupported',
  time_travel: 'supported',
  timestamp_ntz: 'unsupported',
  unknown_protocol_features: 'unsupported',
};

const META: Record<CapabilityKey, { label: string; desc: string }> = {
  browser_external_memory: {
    label: 'External Memory',
    desc: 'Requires a successful browser storage probe',
  },
  range_reads: { label: 'HTTP Range Reads', desc: 'Validated byte-range object reads' },
  signed_url_access: { label: 'Signed URL Access', desc: 'Browser SDK with signed object URLs' },
  time_travel: { label: 'Time Travel', desc: 'Select a Delta snapshot by version' },
  column_mapping: {
    label: 'Column Mapping',
    desc: 'Private Delta reads support Name and Id modes',
  },
  timestamp_ntz: {
    label: 'Timestamp NTZ',
    desc: 'The private Delta engine reads NTZ. Cast to text for preview.',
  },
  multi_partition_execution: {
    label: 'Multi-partition Scan',
    desc: 'Run scan partitions concurrently',
  },
  change_data_feed: {
    label: 'Change Data Feed',
    desc: 'Standard engines reject CDF-enabled tables. Private Delta reads support snapshots only, without change rows.',
  },
  deletion_vectors: { label: 'Deletion Vectors', desc: 'DV-encoded row deletions' },
  proxy_access: {
    label: 'Proxy Access',
    desc: 'Browser SDK proxy or private session proxy',
  },
  unknown_protocol_features: {
    label: 'Unknown Protocol',
    desc: 'Unrecognized protocol features block reads',
  },
};

export const CAPABILITY_ORDER: CapabilityKey[] = [
  'browser_external_memory',
  'range_reads',
  'signed_url_access',
  'time_travel',
  'column_mapping',
  'timestamp_ntz',
  'multi_partition_execution',
  'change_data_feed',
  'deletion_vectors',
  'proxy_access',
  'unknown_protocol_features',
];

export function defaultCapabilityMatrix(): CapabilityMatrixRow[] {
  return CAPABILITY_ORDER.map((key) => ({
    key,
    label: META[key].label,
    desc: META[key].desc,
    browser: BROWSER[key] ?? 'unsupported',
    native: NATIVE[key] ?? 'unsupported',
  }));
}

export function overlayCapabilityReport(
  base: CapabilityMatrixRow[],
  report: Partial<Record<CapabilityKey, CapabilityState>> | undefined,
  target: ExecutionTarget,
): CapabilityMatrixRow[] {
  if (!report) return base;
  return base.map((row) => {
    const override = report[row.key];
    if (!override) return row;
    const column = target === 'native' ? 'native' : 'browser';
    return { ...row, [column]: override };
  });
}
