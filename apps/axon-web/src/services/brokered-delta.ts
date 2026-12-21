import { create, equals } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { BROWSER_SAFE_ARROW_IPC_BYTES } from '../axon-browser-sdk.ts';
import {
  CatalogNodeSchema,
  SchemaNodeSchema,
  TableMetadataSchema,
} from '../generated/contracts/protobuf/axon/catalog/v1/catalog_pb.ts';
import {
  CanonicalResourceRefSchema,
  type CanonicalResourceRef,
} from '../generated/contracts/protobuf/axon/common/v1/common_pb.ts';
import {
  BrowserAccessClass,
  ResolvedBrowserReadSchema,
  type ResolvedBrowserRead,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { brokeredCanonicalTable } from './canonical-table-identity.ts';
import type { CatalogDiscoverySnapshot } from './catalog-provider.ts';
import {
  CONNECTOR_FEATURES,
  TURNTABLE_PREVIEW_TABLE,
  assertFacadeMode,
} from './connector-features.ts';
import type { BrokeredDeltaSource } from './query-source.ts';
import { authorizeFacade, type FacadeOpen } from './facade-client.ts';
import { requireSameTable } from './brokered-grant.ts';

function validateSelection(fullName: string, version: number, mode: FacadeOpen['mode']) {
  if (mode === 'turntable_preview') {
    assertFacadeMode(mode);
    if (
      fullName !== TURNTABLE_PREVIEW_TABLE.fullName ||
      version !== TURNTABLE_PREVIEW_TABLE.version
    )
      throw new Error('Select the pinned Turntable Preview orders snapshot.');
    return;
  }
  if (
    !CONNECTOR_FEATURES.bffAuthServiceConnectors ||
    !/^[a-z_]\w*\.[a-z_]\w*\.[a-z_]\w*$/i.test(fullName) ||
    !Number.isSafeInteger(version) ||
    version < 0
  )
    throw new Error('Select a governed table and an exact snapshot version.');
}

export async function discoverBrokeredTable(
  fullName: string,
  version: number,
  signal: AbortSignal,
  mode?: FacadeOpen['mode'],
): Promise<CatalogDiscoverySnapshot> {
  validateSelection(fullName, version, mode);
  const requestId = crypto.randomUUID();
  const access = await authorizeFacade(
    { fullName, version, requestId, mode },
    signal,
    Date.now() + 120_000,
  );
  const plan = access.identity;
  const result = await access.query(
    { sql: 'SELECT * FROM fixture LIMIT 0', maxBytes: BROWSER_SAFE_ARROW_IPC_BYTES },
    signal,
  );
  const [catalogName, schemaName, tableName] = fullName.split('.');
  const table = brokeredCanonicalTable({
    kind: 'brokered_delta',
    fullName,
    tableName,
    tableId: plan.tableId,
  });
  const connectionId = table.resource!.connectionId;
  return {
    table,
    catalog: create(CatalogNodeSchema, { connectionId, name: catalogName }),
    schema: create(SchemaNodeSchema, { connectionId, catalog: catalogName, name: schemaName }),
    metadata: create(TableMetadataSchema, {
      table,
      storageLocation: plan.tableRoot,
      latestSnapshotVersion: BigInt(result.version),
      columns: result.schema.fields.map((f) => ({
        name: f.name,
        type: typeof f.type === 'string' ? f.type : JSON.stringify(f.type),
        nullable: f.nullable,
      })),
    }),
  };
}

// Grants are one execution's in-memory authority. Admission and history see only its logical identity.
const grants = new WeakMap<ResolvedBrowserRead, Awaited<ReturnType<typeof authorizeFacade>>>();
export function brokeredBinding(read: ResolvedBrowserRead) {
  return grants.get(read);
}
export async function resolveBrokeredRead(
  source: BrokeredDeltaSource,
  resource: CanonicalResourceRef,
  requestId: string,
  version: number,
  signal: AbortSignal,
  deadline: number,
) {
  validateSelection(source.fullName, version, source.mode);
  if (version !== source.snapshot) throw new Error('Selected private snapshot changed.');
  if (!equals(CanonicalResourceRefSchema, resource, brokeredCanonicalTable(source).resource!))
    throw new Error('Selected private resource changed.');
  const access = await authorizeFacade(
    { fullName: source.fullName, version, requestId, mode: source.mode },
    signal,
    deadline,
  );
  const plan = access.identity;
  try {
    requireSameTable(plan, {
      fullName: source.fullName,
      tableRoot: source.tableUri,
      tableId: source.tableId,
    });
  } catch (error) {
    access.close();
    throw error;
  }
  const read = create(ResolvedBrowserReadSchema, {
    resource,
    accessClass: BrowserAccessClass.SESSION_PROXY,
    notAfter: timestampFromMs(plan.expiresAtEpochMs),
    correlationId: requestId,
    provenance: { resolverId: resource.providerNamespace, resolutionId: requestId },
  });
  grants.set(read, access);
  return read;
}
