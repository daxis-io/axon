import type {
  BrowserHttpSnapshotDescriptor,
  PartitionColumnType,
} from '../../src/axon-browser-sdk.ts';

// Builds the browser snapshot descriptor from a Delta commit log. It is the page-side resolver's core,
// and it has no browser dependencies so the same code is unit-tested under Node. Only the subset the
// storage fault replay fixture uses is accepted: protocol, metaData, add and commitInfo. Any other
// action makes the log unsupported rather than silently ignored.

export interface DeltaCommitAdd {
  path: string;
  partitionValues: Record<string, string | null>;
  size: number;
}

export interface ParsedDeltaCommit {
  protocol: { minReaderVersion: number; minWriterVersion: number };
  partitionColumns: string[];
  adds: DeltaCommitAdd[];
}

export function parseDeltaCommit(text: string): ParsedDeltaCommit {
  let protocol: ParsedDeltaCommit['protocol'] | undefined;
  let partitionColumns: string[] | undefined;
  const adds: DeltaCommitAdd[] = [];
  const paths = new Set<string>();

  for (const line of text.split('\n')) {
    if (line.length === 0) continue;
    const action = JSON.parse(line) as Record<string, unknown>;
    const kinds = Object.keys(action);
    if (kinds.length !== 1) throw new Error(`delta action line has ${kinds.length} keys`);
    const kind = kinds[0];
    if (kind === 'protocol') {
      if (protocol !== undefined) throw new Error('delta commit has more than one protocol action');
      protocol = action.protocol as ParsedDeltaCommit['protocol'];
    } else if (kind === 'metaData') {
      if (partitionColumns !== undefined)
        throw new Error('delta commit has more than one metaData');
      const metadata = action.metaData as { partitionColumns?: unknown };
      if (!Array.isArray(metadata.partitionColumns)) {
        throw new Error('delta metaData.partitionColumns must be an array');
      }
      partitionColumns = metadata.partitionColumns.map(String);
    } else if (kind === 'add') {
      const add = action.add as {
        path?: unknown;
        partitionValues?: unknown;
        size?: unknown;
      };
      if (typeof add.path !== 'string' || paths.has(add.path)) {
        throw new Error('delta add.path must be a unique string');
      }
      if (typeof add.size !== 'number' || !Number.isSafeInteger(add.size) || add.size <= 0) {
        throw new Error('delta add.size must be a positive integer');
      }
      paths.add(add.path);
      adds.push({
        path: add.path,
        partitionValues: add.partitionValues as Record<string, string | null>,
        size: add.size,
      });
    } else if (kind !== 'commitInfo') {
      throw new Error(`unsupported delta action '${kind}' in the storage fault replay log`);
    }
  }
  if (protocol === undefined || partitionColumns === undefined) {
    throw new Error('delta commit must contain protocol and metaData actions');
  }
  return { protocol, partitionColumns, adds };
}

export interface DescriptorInput {
  tableUri: string;
  objectUrl: string;
  objectSizeBytes: number;
  requestedVersion: number;
  logVersion: number;
  commitText: string;
  partitionColumnTypes: Partial<Record<string, PartitionColumnType>>;
}

// A snapshot version must be stated explicitly and must equal the pinned version. An omitted version is
// refused, so a caller that drops the SDK's version option cannot resolve an arbitrary snapshot.
export function assertPinnedSnapshotVersion(requested: unknown, pinned: number): void {
  if (requested === undefined || requested === null) {
    throw new Error('snapshot version is required; the replay pins version ' + String(pinned));
  }
  if (typeof requested !== 'number' || !Number.isSafeInteger(requested)) {
    throw new Error(`snapshot version must be an integer, got ${String(requested)}`);
  }
  if (requested !== pinned) {
    throw new Error(`snapshot_version_not_found: requested ${requested}, pinned ${pinned}`);
  }
}

// Verifies the SHA-256 of the raw fetched bytes before they are decoded, so the pin covers exactly the
// bytes on the wire. Decoding is strict UTF-8; a byte order mark is removed by the decoder, not hashed away.
export async function verifyPinnedBytes(
  bytes: ArrayBuffer,
  expectedSha256: string,
): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', bytes);
  const actual = Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
  if (actual !== expectedSha256) {
    throw new Error(`fixture sha256 ${actual} does not match the pin ${expectedSha256}`);
  }
  return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
}

// The snapshot a caller pins. A requested version that the log does not resolve to is refused, so
// an open can only succeed for the exact version the test asked for.
export function descriptorFromDeltaCommit(input: DescriptorInput): BrowserHttpSnapshotDescriptor {
  assertPinnedSnapshotVersion(input.requestedVersion, input.logVersion);
  const parsed = parseDeltaCommit(input.commitText);
  const typedColumns = Object.keys(input.partitionColumnTypes).sort();
  const logColumns = [...parsed.partitionColumns].sort();
  if (JSON.stringify(typedColumns) !== JSON.stringify(logColumns)) {
    throw new Error('partition column types do not match the delta metaData partitionColumns');
  }
  const activeFiles = parsed.adds.map((add) => {
    if (add.size !== input.objectSizeBytes) {
      throw new Error(`add '${add.path}' size ${add.size} does not match the pinned object`);
    }
    const values = Object.keys(add.partitionValues).sort();
    if (JSON.stringify(values) !== JSON.stringify(logColumns)) {
      throw new Error(`add '${add.path}' partition values do not match partitionColumns`);
    }
    return {
      path: add.path,
      url: input.objectUrl,
      size_bytes: add.size,
      partition_values: add.partitionValues,
    };
  });
  return {
    table_uri: input.tableUri,
    snapshot_version: input.logVersion,
    partition_column_types: input.partitionColumnTypes,
    browser_compatibility: { capabilities: {} },
    required_capabilities: { capabilities: {} },
    active_files: activeFiles,
  };
}

// Stable identity of a resolved snapshot: table, version, and every active file with its physical
// URL, size and partition values, in path order. Hashing this canonical form lets the Node side and
// each browser worker prove they resolved the same snapshot.
// `origin` is stripped from table and file URLs, so the identity is the same on any test server port.
export function snapshotIdentity(
  descriptor: BrowserHttpSnapshotDescriptor,
  origin = '',
): {
  table_uri: string;
  snapshot_version: number;
  partition_column_types: Array<[string, string]>;
  active_file_count: number;
  active_files: Array<{
    path: string;
    url: string;
    size_bytes: number;
    partition_values: Array<[string, string | null]>;
  }>;
} {
  const partitionTypes = Object.entries(descriptor.partition_column_types ?? {})
    .map(([name, type]): [string, string] => [name, String(type)])
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  const files = [...descriptor.active_files]
    .sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0))
    .map((file) => ({
      path: file.path,
      url: relativeTo(file.url, origin),
      size_bytes: file.size_bytes,
      partition_values: Object.entries(file.partition_values).sort(([a], [b]) =>
        a < b ? -1 : a > b ? 1 : 0,
      ),
    }));
  return {
    table_uri: relativeTo(descriptor.table_uri, origin),
    snapshot_version: descriptor.snapshot_version,
    partition_column_types: partitionTypes,
    active_file_count: files.length,
    active_files: files,
  };
}

function relativeTo(url: string, origin: string): string {
  return origin.length > 0 && url.startsWith(origin) ? url.slice(origin.length) : url;
}
