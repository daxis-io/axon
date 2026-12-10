import { clone, create, fromJson, type JsonValue } from '@bufbuild/protobuf';
import {
  TableMetadataSchema,
  TableNodeSchema,
  TableType,
  type TableNode,
} from '../generated/contracts/protobuf/axon/catalog/v1/catalog_pb.ts';
import {
  CanonicalResourceRefSchema,
  ResourceKind,
  type CanonicalResourceRef,
} from '../generated/contracts/protobuf/axon/common/v1/common_pb.ts';
import {
  parsePublicObjectStorageTableRoot,
  publicObjectStorageConnectionId,
  type PublicObjectStorageProvider,
} from './object-storage.ts';

export const LOCAL_DELTA_PROVIDER_NAMESPACE = 'axon.local-delta/v1';
export const SAMPLE_FIXTURE_CONNECTION_ID = 'axon-connection://sample-fixture/sample-lake';
export const SAMPLE_FIXTURE_PROVIDER_NAMESPACE = 'axon.sample-fixture/v1';
export const SAMPLE_FIXTURE_LOCATOR = 'axon-fixture://sample-lake/prod_like/events';

export type LocalDeltaCanonicalTableInput = Readonly<{
  registryId: string;
  tableName: string;
}>;

type PublicObjectStorageCanonicalTableBase = Readonly<{
  connectionId: string;
  normalizedTableUri: string;
  tableName: string;
}>;

export type PublicObjectStorageCanonicalTableInput =
  | (PublicObjectStorageCanonicalTableBase & Readonly<{ provider: 'gcs'; region?: never }>)
  | (PublicObjectStorageCanonicalTableBase & Readonly<{ provider: 's3'; region: string }>)
  | (PublicObjectStorageCanonicalTableBase &
      Readonly<{ provider: 'r2'; endpoint: string; region?: never }>);

export type BrokeredTableIdentity = {
  kind: 'brokered_delta';
  fullName: string;
  tableName: string;
  tableId: string;
};

export function brokeredCanonicalTable(source: BrokeredTableIdentity): TableNode {
  const names = source.fullName.split('.');
  if (
    names.length !== 3 ||
    !names.every((n) => /^[a-zA-Z_][a-zA-Z_0-9]*$/.test(n)) ||
    names[2] !== source.tableName ||
    !/^[\w.-]+$/.test(source.tableId)
  )
    throw new Error('Invalid brokered table identity.');
  return create(TableNodeSchema, {
    name: source.tableName,
    tableType: TableType.TABLE,
    resource: {
      kind: ResourceKind.TABLE,
      providerNamespace: 'axon.brokered-delta/v1',
      connectionId: 'axon-connection://brokered-delta/' + names[0],
      identity: { case: 'providerObjectId', value: source.tableId },
    },
  });
}

export type CanonicalQueryTableSource =
  | BrokeredTableIdentity
  | Readonly<{
      kind: 'local_delta';
      localRegistryId: string;
      tableName: string;
    }>
  | Readonly<{
      kind: 'object_store_table_root';
      provider: PublicObjectStorageProvider;
      tableUri: string;
      region: string;
      endpoint?: string;
      tableName: string;
    }>;

export function localDeltaConnectionId(registryId: string): string {
  const opaqueId = requiredIdentityPart(registryId, 'local registry ID');
  return `axon-connection://local-delta/${encodeURIComponent(opaqueId)}`;
}

export function createLocalDeltaCanonicalTable(input: LocalDeltaCanonicalTableInput): TableNode {
  const registryId = requiredIdentityPart(input.registryId, 'local registry ID');
  const tableName = requiredIdentityPart(input.tableName, 'table name');
  return create(TableNodeSchema, {
    resource: create(CanonicalResourceRefSchema, {
      connectionId: localDeltaConnectionId(registryId),
      providerNamespace: LOCAL_DELTA_PROVIDER_NAMESPACE,
      kind: ResourceKind.TABLE,
      identity: {
        case: 'providerObjectId',
        value: registryId,
      },
    }),
    tableType: TableType.TABLE,
    name: tableName,
  });
}

export function createPublicObjectStorageCanonicalTable(
  input: PublicObjectStorageCanonicalTableInput,
): TableNode {
  const tableName = requiredIdentityPart(input.tableName, 'table name');
  const connectionId = requiredIdentityPart(input.connectionId, 'connection ID');
  if (!connectionId.startsWith(`axon-connection://public-${input.provider}/`)) {
    throw new Error('public connection ID did not match the provider');
  }
  const normalizedTableUri = normalizedPublicTableUri(input.provider, input.normalizedTableUri);
  const parsed = new URL(normalizedTableUri);
  const expectedConnectionId =
    input.provider === 'gcs'
      ? `axon-connection://public-gcs/${encodeURIComponent(parsed.hostname)}`
      : input.provider === 's3'
        ? `axon-connection://public-s3/${encodeURIComponent(
            normalizedS3Region(input.region),
          )}/${encodeURIComponent(parsed.hostname)}`
        : publicObjectStorageConnectionId(
            parsePublicObjectStorageTableRoot({
              provider: input.provider,
              tableUri: normalizedTableUri,
              endpoint: input.endpoint,
            }),
          );
  if (connectionId !== expectedConnectionId) {
    throw new Error('public connection ID did not match the normalized table root');
  }
  return create(TableNodeSchema, {
    resource: create(CanonicalResourceRefSchema, {
      connectionId,
      providerNamespace: `axon.public-${input.provider}/v1`,
      kind: ResourceKind.TABLE,
      identity: {
        case: 'canonicalLocator',
        value: normalizedTableUri,
      },
    }),
    tableType: TableType.TABLE,
    name: tableName,
  });
}

export function createSampleFixtureCanonicalTable(tableName: string): TableNode {
  return create(TableNodeSchema, {
    resource: create(CanonicalResourceRefSchema, {
      connectionId: SAMPLE_FIXTURE_CONNECTION_ID,
      providerNamespace: SAMPLE_FIXTURE_PROVIDER_NAMESPACE,
      kind: ResourceKind.TABLE,
      identity: {
        case: 'canonicalLocator',
        value: SAMPLE_FIXTURE_LOCATOR,
      },
    }),
    tableType: TableType.TABLE,
    name: requiredIdentityPart(tableName, 'table name'),
  });
}

export function canonicalTableForQuerySource(source: CanonicalQueryTableSource): TableNode {
  if (source.kind === 'brokered_delta') return brokeredCanonicalTable(source);
  if (source.kind === 'local_delta') {
    return createLocalDeltaCanonicalTable({
      registryId: source.localRegistryId,
      tableName: source.tableName,
    });
  }
  const root = parsePublicObjectStorageTableRoot({
    provider: source.provider,
    tableUri: source.tableUri,
    region: source.provider === 'r2' ? undefined : source.region,
    endpoint: source.endpoint,
  });
  const identity = {
    connectionId: publicObjectStorageConnectionId(root),
    normalizedTableUri: root.tableUri,
    tableName: source.tableName,
  };
  return root.provider === 's3'
    ? createPublicObjectStorageCanonicalTable({
        ...identity,
        provider: root.provider,
        region: root.region,
      })
    : root.provider === 'r2'
      ? createPublicObjectStorageCanonicalTable({
          ...identity,
          provider: root.provider,
          endpoint: root.endpoint,
        })
      : createPublicObjectStorageCanonicalTable({ ...identity, provider: root.provider });
}

export function canonicalTableFromMetadataJson(
  metadataJson: Readonly<Record<string, unknown>>,
): TableNode {
  const metadata = fromJson(TableMetadataSchema, metadataJson as JsonValue);
  if (!metadata.table) {
    throw new Error('catalog metadata omitted canonical table identity');
  }
  return validatedCanonicalTable(metadata.table);
}

export function validatedCanonicalTable(table: TableNode): TableNode {
  if (!table.resource || !table.name.trim()) {
    throw new Error('canonical table identity is invalid');
  }
  validatedCanonicalResourceRef(table.resource);
  return clone(TableNodeSchema, table);
}

export function canonicalTableIdentityKey(table: TableNode): string {
  const validated = validatedCanonicalTable(table);
  return canonicalResourceIdentityKey(validated.resource!);
}

export function validatedCanonicalResourceRef(
  resource: CanonicalResourceRef,
): CanonicalResourceRef {
  if (
    !resource.connectionId.trim() ||
    !resource.providerNamespace.trim() ||
    resource.kind !== ResourceKind.TABLE ||
    (resource.identity.case !== 'providerObjectId' &&
      resource.identity.case !== 'canonicalLocator') ||
    !resource.identity.value.trim()
  ) {
    throw new Error('canonical table resource identity is invalid');
  }
  return clone(CanonicalResourceRefSchema, resource);
}

export function canonicalResourceIdentityKey(resource: CanonicalResourceRef): string {
  const validated = validatedCanonicalResourceRef(resource);
  return JSON.stringify([
    validated.connectionId,
    validated.providerNamespace,
    validated.kind,
    validated.identity.case,
    validated.identity.value,
  ]);
}

export function sameCanonicalTableIdentity(left: TableNode, right: TableNode): boolean {
  try {
    return canonicalTableIdentityKey(left) === canonicalTableIdentityKey(right);
  } catch {
    return false;
  }
}

function normalizedS3Region(region: string | undefined): string {
  const normalized = region?.trim().toLowerCase();
  if (!normalized || !/^[a-z]{2}(?:-[a-z]+)+-\d+$/.test(normalized)) {
    throw new Error('public S3 region is invalid');
  }
  return normalized;
}

function requiredIdentityPart(value: string, label: string): string {
  if (value.length === 0 || value.trim().length === 0) {
    throw new Error(`${label} must be non-empty`);
  }
  return value;
}

function normalizedPublicTableUri(provider: PublicObjectStorageProvider, value: string): string {
  const uri = requiredIdentityPart(value, 'public table URI');
  const parsed = new URL(uri);
  const scheme = provider === 'gcs' ? 'gs' : provider;
  const path = parsed.pathname.replace(/^\/+|\/+$/g, '');
  if (
    parsed.protocol !== `${scheme}:` ||
    !parsed.hostname ||
    parsed.username ||
    parsed.password ||
    parsed.search ||
    parsed.hash ||
    !path ||
    uri !== `${scheme}://${parsed.hostname}/${path}`
  ) {
    throw new Error('public table URI must be normalized and capability-free');
  }
  return uri;
}
