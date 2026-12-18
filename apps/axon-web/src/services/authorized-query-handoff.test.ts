import { create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  BrowserAccessClass,
  ReadResolutionReason,
  ReadResolutionSchema,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { ExecutionTarget } from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import type { AuthorizedHandoffPolicy } from './authorized-query-handoff.ts';
import {
  brokeredCanonicalTable,
  canonicalTableForQuerySource,
} from './canonical-table-identity.ts';
import { resolveQueryExecuteInput, runQuery } from './query.ts';
import { browserQueryRequest } from './query-pagination.ts';
import type { BrokeredDeltaSource, ObjectStoreTableRootQueryTableSource } from './query-source.ts';

const endpoint = 'http://127.0.0.1/private/v1/authorized-count';
const sql = 'SELECT COUNT(*) AS row_count FROM axon_table';

function executionInput(snapshotVersion?: number) {
  const query = browserQueryRequest({ sql, preferredTarget: ExecutionTarget.BROWSER_WASM });
  query.options!.includeExplain = false;
  return {
    query,
    snapshotVersion,
    execution: { executionId: 'run-count', deadline: timestampFromMs(Date.now() + 30_000) },
    signal: new AbortController().signal,
  };
}

const publicSource: ObjectStoreTableRootQueryTableSource = {
  kind: 'object_store_table_root',
  provider: 'gcs',
  catalogName: 'test',
  schemaName: 'default',
  tableName: 'events',
  tableUri: 'gs://public-bucket/events/table',
  storage: 'gs://public-bucket/events/table',
  region: 'global',
  snapshot: 1,
};

function browserReady(mismatch: boolean): AuthorizedHandoffPolicy {
  return {
    endpoint,
    enforcementOwner: 'test-owner',
    async resolve(resource, { executionId }) {
      if (mismatch)
        resource.identity = {
          case: 'canonicalLocator',
          value: 'gs://public-bucket/events/other',
        };
      return {
        resolution: create(ReadResolutionSchema, {
          outcome: {
            case: 'browserRead',
            value: {
              resource,
              accessClass: BrowserAccessClass.PUBLIC,
              correlationId: executionId,
              provenance: { resolverId: 'public-fixture', resolutionId: executionId },
              descriptor: {
                descriptor: {
                  case: 'snapshot',
                  value: {
                    snapshotVersion: 0n,
                    tableUri: mismatch ? 'gs://public-bucket/events/other' : publicSource.tableUri,
                  },
                },
              },
            },
          },
        }),
      };
    },
  };
}

const remoteSource: BrokeredDeltaSource = {
  kind: 'brokered_delta',
  catalogName: 'test',
  fullName: 'test.default.axon_table',
  schemaName: 'default',
  tableName: 'axon_table',
  tableId: 'table',
  tableUri: 's3://owner/table',
  storage: 'private',
  region: 'local',
  snapshot: 1,
};

const remotePolicy: AuthorizedHandoffPolicy = {
  endpoint,
  enforcementOwner: 'test-owner',
  async resolve(resource, { executionId }) {
    return {
      resolution: create(ReadResolutionSchema, {
        outcome: {
          case: 'remoteRequired',
          value: {
            resource,
            enforcementOwner: 'test-owner',
            reason: ReadResolutionReason.POLICY_ENFORCEMENT_REQUIRED,
          },
        },
      }),
      grant: {
        resource,
        bearer: 'a'.repeat(64),
        executionId,
        enforcementOwner: 'test-owner',
        scopeId: 'scope',
        policyDecisionId: 'decision',
        tableUri: remoteSource.tableUri,
        snapshotVersion: 0,
        activeSnapshotSha256: 'b'.repeat(64),
        manifestSha256: 'c'.repeat(64),
      },
    };
  },
};

function prepareRemote(snapshotVersion?: number) {
  return resolveQueryExecuteInput(
    {
      ...executionInput(snapshotVersion),
      selection: {
        kind: 'resource',
        source: remoteSource,
        ref: brokeredCanonicalTable(remoteSource),
      },
    },
    remotePolicy,
  );
}

afterEach(() => vi.unstubAllGlobals());

describe('host read decision binding', () => {
  const ref = { ...canonicalTableForQuerySource(publicSource), name: 'event_alias' };
  const preparePublic = (snapshotVersion: number, mismatch = false) =>
    resolveQueryExecuteInput(
      {
        ...executionInput(snapshotVersion),
        selection: { kind: 'resource', ref, source: publicSource },
      },
      browserReady(mismatch),
    );

  it('preserves the selected alias when the host returns the same canonical resource', async () => {
    await expect(preparePublic(0)).resolves.toMatchObject({
      table: { name: 'event_alias' },
      request: { binding: { case: 'browserRead', value: { resource: ref.resource } } },
    });
  });

  it('compares the host browser read with the original selection even if the resolver mutates its argument', async () => {
    await expect(preparePublic(0, true)).rejects.toMatchObject({ code: 'access_denied' });
    expect(ref.resource?.identity.value).toBe(publicSource.tableUri);
  });

  it('refuses a different version for an explicit browser or remote pin', async () => {
    await expect(preparePublic(1)).rejects.toMatchObject({ code: 'snapshot_mismatch' });
    await expect(prepareRemote(1)).rejects.toMatchObject({ code: 'snapshot_mismatch' });
    await expect(prepareRemote(0)).resolves.toMatchObject({
      handoff: { binding: { delta_version: 0 } },
    });
  });
});

describe('remote query observation', () => {
  it.each([undefined, 404, 405])(
    'treats a dispatched request without a verifiable outcome as ambiguous (%s)',
    async (status) => {
      const fetch =
        status === undefined
          ? vi.fn().mockRejectedValue(new TypeError('connection closed'))
          : vi.fn().mockResolvedValue(new Response('gateway response', { status }));
      vi.stubGlobal('fetch', fetch);
      const result = await runQuery(await prepareRemote(), () => {}, remoteSource);
      expect(result).toMatchObject({
        status: 'error',
        code: 'execution_failed',
        message: expect.stringContaining('Execution may have started'),
      });
      if (result.status !== 'error') throw new Error('expected a refusal');
      expect(result.message).not.toMatch(/retry|try again/i);
      expect(fetch).toHaveBeenCalledTimes(1);
    },
  );

  it.each(['cancelled', 'deadline_exceeded'])('preserves a dispatched %s outcome', async (code) => {
    const cancellation = new AbortController();
    const deadline = new AbortController();
    const fetch = vi.fn(async () => {
      (code === 'cancelled' ? cancellation : deadline).abort();
      throw new DOMException('Aborted', 'AbortError');
    });
    vi.stubGlobal('fetch', fetch);
    await expect(
      runQuery(await prepareRemote(), () => {}, remoteSource, cancellation.signal, deadline.signal),
    ).resolves.toMatchObject({ status: 'error', code });
    expect(fetch).toHaveBeenCalledTimes(1);
  });
});
