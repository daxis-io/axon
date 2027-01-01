import type {
  CapabilityKey,
  CapabilityMatrixRow,
  CapabilityState,
  ExecutionTarget,
} from './types.ts';

// Defaults use the capability keys and states from crates/query-contract/src/lib.rs.
// Successful queries overlay the active snapshot's capability report at runtime.
// wasm-delta-snapshot marks timestamp_ntz as native_only, which the browser gate refuses.
// Column mapping triggers the same fallback, but the native runtime also rejects mapped tables.
const BROWSER: Partial<Record<CapabilityKey, CapabilityState>> = {
  browser_external_memory: 'unsupported',
  change_data_feed: 'native_only',
  column_mapping: 'unsupported',
  deletion_vectors: 'native_only',
  multi_partition_execution: 'experimental',
  proxy_access: 'supported',
  range_reads: 'supported',
  signed_url_access: 'supported',
  time_travel: 'supported',
  timestamp_ntz: 'native_only',
  unknown_protocol_features: 'unsupported',
};

const NATIVE: Partial<Record<CapabilityKey, CapabilityState>> = {
  browser_external_memory: 'unsupported',
  change_data_feed: 'supported',
  column_mapping: 'unsupported',
  deletion_vectors: 'supported',
  multi_partition_execution: 'supported',
  proxy_access: 'supported',
  range_reads: 'supported',
  signed_url_access: 'native_only',
  time_travel: 'supported',
  timestamp_ntz: 'supported',
  unknown_protocol_features: 'experimental',
};

const META: Record<CapabilityKey, { label: string; desc: string }> = {
  browser_external_memory: {
    label: 'External Memory',
    desc: 'Spill bounded operator state to browser-private storage',
  },
  range_reads: { label: 'HTTP Range Reads', desc: 'Validated byte-range object reads' },
  signed_url_access: { label: 'Signed URL Access', desc: 'Read via pre-signed object URLs' },
  time_travel: { label: 'Time Travel', desc: 'Pin snapshot_version or timestamp' },
  column_mapping: {
    label: 'Column Mapping',
    desc: 'Only supported by distributed execution, which is not available here.',
  },
  timestamp_ntz: { label: 'Timestamp NTZ', desc: 'TIMESTAMP without time zone' },
  multi_partition_execution: {
    label: 'Multi-partition Scan',
    desc: 'Execute across >1 partition concurrently',
  },
  change_data_feed: { label: 'Change Data Feed', desc: 'Read CDF version range' },
  deletion_vectors: { label: 'Deletion Vectors', desc: 'DV-encoded row deletions' },
  proxy_access: { label: 'Proxy Access', desc: 'Route reads through control plane' },
  unknown_protocol_features: {
    label: 'Unknown Protocol',
    desc: 'Fall back when protocol unknown',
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
  target: ExecutionTarget = 'browser_wasm',
): CapabilityMatrixRow[] {
  if (!report) return base;
  return base.map((row) => {
    const override = report[row.key];
    if (!override) return row;
    if (row.key === 'column_mapping') {
      const column = target === 'native' ? 'native' : 'browser';
      return {
        ...row,
        [column]: override,
        desc: override === 'supported' ? 'Delta name and ID modes' : row.desc,
      };
    }
    return { ...row, browser: override };
  });
}
