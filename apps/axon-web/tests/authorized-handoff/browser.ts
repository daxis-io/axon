import { create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { Type, tableFromIPC } from '@uwdata/flechette';
import {
  ReadResolutionReason,
  ReadResolutionSchema,
} from '../../src/generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { ExecutionTarget } from '../../src/generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import {
  brokeredCanonicalTable,
  createLocalDeltaCanonicalTable,
} from '../../src/services/canonical-table-identity.ts';
import { openLocalDeltaTableFromFileList } from '../../src/services/local-delta.ts';
import { getCurrentSession, resolveQueryExecuteInput, runQuery } from '../../src/services/query.ts';
import { executionRequestId } from '../../src/services/execution-lifecycle.ts';
import { browserQueryRequest } from '../../src/services/query-pagination.ts';
import type {
  BrokeredDeltaSource,
  LocalDeltaQueryTableSource,
} from '../../src/services/query-source.ts';

const sql = 'SELECT COUNT(*) AS row_count FROM axon_table';

export async function browserCounts(objects: [string, number[]][]) {
  const files = objects.map(([path, bytes]) => {
    const file = new File([new Uint8Array(bytes)], path.split('/').at(-1)!);
    Object.defineProperty(file, 'webkitRelativePath', { value: 'axon_table/' + path });
    return file;
  });
  const local = await openLocalDeltaTableFromFileList(files, { tableName: 'axon_table' });
  const source: LocalDeltaQueryTableSource = {
    kind: 'local_delta',
    localRegistryId: local.registryId,
    catalogName: 'local',
    schemaName: local.schemaName,
    tableName: local.tableName,
    storage: local.storageLabel,
    region: 'browser-local',
  };
  const ref = createLocalDeltaCanonicalTable({
    registryId: local.registryId,
    tableName: local.tableName,
  });
  const run = async (snapshotVersion: number, executionId: string) => {
    const input = await resolveQueryExecuteInput({
      selection: { kind: 'resource', source, ref },
      query: browserQueryRequest({ sql, preferredTarget: ExecutionTarget.BROWSER_WASM }),
      snapshotVersion,
      execution: { executionId, deadline: timestampFromMs(Date.now() + 20_000) },
      signal: new AbortController().signal,
    });
    return runQuery(input, () => {}, source);
  };
  const current = await run(1, 'browser-current');
  const pinned = await run(0, 'browser-pinned');
  const state = getCurrentSession(source)!;
  const raw = await state.client.query(
    'axon_table',
    {
      table_uri: state.snapshot.table_uri,
      snapshot_version: 0,
      sql,
      preferred_target: 'browser_wasm',
    },
    { requestId: executionRequestId('browser-schema'), delivery: 'single_buffer' },
  );
  if (raw.result.delivery !== 'single_buffer') throw new Error('Expected a single Arrow buffer');
  const [{ name, type, nullable }] = tableFromIPC(raw.result.bytes).schema.fields;
  if (type.typeId !== Type.Int) throw new Error('Expected an integer count');
  return {
    current,
    pinned,
    schema: { name, nullable, typeId: type.typeId, bitWidth: type.bitWidth, signed: type.signed },
  };
}

export async function handoffCount(args: {
  bearer: string;
  deadline: number;
  active: string;
  manifest: string;
  endpoint: string;
  snapshotVersion?: number;
  reason?: 'denied' | 'other_owner';
}) {
  const source: BrokeredDeltaSource = {
    kind: 'brokered_delta',
    fullName: 'test.default.axon_table',
    tableId: 'count-fixture',
    tableName: 'axon_table',
    tableUri: 's3://owner/fixture',
    catalogName: 'test',
    schemaName: 'default',
    storage: 'private',
    region: 'local',
    snapshot: 1,
  };
  const ref = brokeredCanonicalTable(source);
  const query = browserQueryRequest({ sql, preferredTarget: ExecutionTarget.BROWSER_WASM });
  query.options!.includeExplain = false;
  query.options!.runtimeLimits!.maxScanBytes = 64n * 1024n;
  query.options!.runtimeLimits!.maxArrowIpcBytes = 1024n;
  let resolutions = 0;
  try {
    const input = await resolveQueryExecuteInput(
      {
        selection: { kind: 'resource', source, ref },
        query,
        snapshotVersion: args.snapshotVersion,
        execution: { executionId: 'authorized-count', deadline: timestampFromMs(args.deadline) },
        signal: new AbortController().signal,
      },
      {
        enforcementOwner: 'test-owner',
        endpoint: args.endpoint,
        async resolve(resource, context) {
          resolutions++;
          return {
            resolution: create(ReadResolutionSchema, {
              outcome:
                args.reason === 'denied'
                  ? {
                      case: 'denied',
                      value: { resource, reason: ReadResolutionReason.ACCESS_DENIED },
                    }
                  : {
                      case: 'remoteRequired',
                      value: {
                        resource,
                        enforcementOwner:
                          args.reason === 'other_owner' ? 'other-owner' : 'test-owner',
                        reason: ReadResolutionReason.POLICY_ENFORCEMENT_REQUIRED,
                      },
                    },
            }),
            grant: {
              resource,
              bearer: args.bearer,
              executionId: context.executionId,
              enforcementOwner: 'test-owner',
              policyDecisionId: 'decision-1',
              scopeId: 'principal-in-workspace-1',
              tableUri: source.tableUri,
              snapshotVersion: 0,
              activeSnapshotSha256: args.active,
              manifestSha256: args.manifest,
            },
          };
        },
      },
    );
    return { outcome: await runQuery(input, () => {}, source), resolutions };
  } catch (error) {
    return { code: (error as { code?: string }).code, resolutions };
  }
}
