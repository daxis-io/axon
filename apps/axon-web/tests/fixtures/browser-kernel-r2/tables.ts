import { readFileSync } from 'node:fs';

export const indexPath = '_axon/public-delta-log-index.json';
export const commitPath = (version: number) =>
  `_delta_log/${String(version).padStart(20, '0')}.json`;
const json = (...actions: object[]) =>
  Buffer.from(actions.map((action) => JSON.stringify(action)).join('\n') + '\n');

const field = (name: string, type = 'long') => ({ name, type, nullable: true, metadata: {} });
const metadata = (fields: ReturnType<typeof field>[], options: Record<string, string> = {}) => ({
  id: '4d563966-0d74-453c-b5e1-e3a27fbb6345',
  format: { provider: 'parquet', options },
  configuration: {},
  partitionColumns: [],
  schemaString: JSON.stringify({ type: 'struct', fields }),
});
const add = (path: string, bytes: Buffer) => ({
  add: { path, size: bytes.length, modificationTime: 1, partitionValues: {}, dataChange: true },
});

export type R2Fixture = { logs: Map<string, Buffer>; data: Map<string, Buffer> };

export function r2Index(tableUri: string, logs: Map<string, Buffer>) {
  return {
    schema_version: 1,
    table_uri: tableUri,
    objects: [...logs].map(([relative_path, bytes]) => ({ relative_path, size_bytes: bytes.length })),
  };
}

export function largeR2History(tailLength = 38, oversizedRecord = true): R2Fixture {
  const parquet = readFileSync(new URL(
    '../canonical-checkpoint-v2-json-sidecar-tail/table/test%25file%25prefix-part-00000-4c7c7cd8-3a62-4e66-b3b9-e89f44612e30-c000.snappy.parquet',
    import.meta.url,
  ));
  const tail = json({
    commitInfo: { operation: 'WRITE', userMetadata: oversizedRecord ? 'x'.repeat(900 * 1024) : 'fixture' },
  });
  return {
    logs: new Map([
      [commitPath(0), json(
        { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
        { metaData: metadata([field('id'), field('value', 'string')]) },
        add('data.parquet', parquet),
      )],
      ...Array.from({ length: tailLength }, (_, index): [string, Buffer] => [commitPath(index + 1), tail]),
    ]),
    data: new Map([['data.parquet', parquet]]),
  };
}

export const invalidR2Histories = ['nonadditive', 'changed_options', 'duplicate_options', 'duplicate_metadata'] as const;

export function evolvedR2History(
  writer = 4,
  invalid?: (typeof invalidR2Histories)[number],
): R2Fixture {
  const data = new Map(['a', 'b', 'c'].map((name) =>
    [`${name}.parquet`, readFileSync(new URL(`${name}.parquet`, import.meta.url))],
  ));
  const partitioned = writer === 6;
  const baseFields = [field('id'), ...(partitioned ? [field('shard', 'string')] : [])];
  const layout = (fields: ReturnType<typeof field>[], options?: Record<string, string>) => ({
    ...metadata(fields, options),
    partitionColumns: partitioned ? ['shard'] : [],
  });
  const addFile = (path: string) => {
    const action = add(path, data.get(path)!);
    return partitioned
      ? { add: { ...action.add, partitionValues: { shard: 'fixture' } } }
      : action;
  };
  const before = { metaData: layout(baseFields) };
  const after = { metaData: layout(
    invalid === 'nonadditive' ? [field('id', 'string')] : [...baseFields, field('added')],
    invalid === 'changed_options' ? { sample: 'changed' } : {},
  ) };
  const initial = json(
    { protocol: { minReaderVersion: 1, minWriterVersion: writer } },
    before,
    ...(invalid === 'duplicate_metadata' ? [before] : []),
    addFile('a.parquet'),
    addFile('b.parquet'),
  );
  let latest = json(
    after,
    { remove: { path: 'b.parquet', deletionTimestamp: 2, dataChange: true } },
    addFile('c.parquet'),
  );
  if (invalid === 'duplicate_options') {
    latest = Buffer.from(latest.toString().replace('"options":{}', '"options":{"a":"1","a":"2"}'));
  }
  return { logs: new Map([[commitPath(0), initial], [commitPath(1), latest]]), data };
}
