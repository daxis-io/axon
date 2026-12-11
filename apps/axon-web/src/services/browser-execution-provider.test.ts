import { create } from '@bufbuild/protobuf';
import { timestampFromMs } from '@bufbuild/protobuf/wkt';
import { describe, expect, it, vi } from 'vitest';
import {
  BrowserAccessClass,
  BrowserHttpSnapshotDescriptorSchema,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import {
  CancelRequestSchema,
  CancelResponseSchema,
  ExecuteRequestSchema,
  ExecuteResponseSchema,
  ExecutionLifecycleState,
  ExecutionTarget,
  QueryRequestSchema,
  type ExecuteRequest,
  type ExecuteResponse,
} from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import {
  canonicalTableForSelection,
  dataAccessResolverForSelection,
} from './browser-read-resolution.ts';
import {
  createLocalDeltaCanonicalTable,
  createPublicObjectStorageCanonicalTable,
} from './canonical-table-identity.ts';
import {
  BrowserExecutionValidationError,
  createValidatedBrowserExecutionProvider,
  type BrowserExecuteInput,
} from './browser-execution-provider.ts';
import {
  SAMPLE_QUERY_SOURCE,
  SAMPLE_QUERY_SOURCE_REF,
  type AvailableQuerySourceSelection,
} from './query-source.ts';

const localSelection: AvailableQuerySourceSelection = {
  kind: 'resource',
  ref: createLocalDeltaCanonicalTable({
    registryId: 'local-events',
    tableName: 'events',
  }),
  source: {
    kind: 'local_delta',
    catalogName: 'Local events',
    schemaName: 'default',
    tableName: 'events',
    localRegistryId: 'local-events',
    storage: 'browser-cache://local',
    region: 'browser-local',
    snapshot: 12,
  },
};

const publicSelection: AvailableQuerySourceSelection = {
  kind: 'resource',
  ref: createPublicObjectStorageCanonicalTable({
    provider: 'gcs',
    connectionId: 'axon-connection://public-gcs/public-bucket',
    normalizedTableUri: 'gs://public-bucket/events',
    tableName: 'events',
  }),
  source: {
    kind: 'object_store_table_root',
    provider: 'gcs',
    catalogName: 'Public GCS',
    schemaName: 'default',
    tableName: 'events',
    tableUri: 'gs://public-bucket/events',
    storage: 'gs://public-bucket/events',
    region: 'global',
    snapshot: 12,
  },
};

const publicR2Selection: AvailableQuerySourceSelection = {
  kind: 'resource',
  ref: createPublicObjectStorageCanonicalTable({
    provider: 'r2',
    connectionId:
      'axon-connection://public-r2/https%3A%2F%2Fdata.axon.daxistech.io/axon-public-data',
    normalizedTableUri: 'r2://axon-public-data/fixtures/events/table',
    endpoint: 'https://data.axon.daxistech.io',
    tableName: 'events',
  }),
  source: {
    kind: 'object_store_table_root',
    provider: 'r2',
    catalogName: 'Public R2',
    schemaName: 'default',
    tableName: 'events',
    tableUri: 'r2://axon-public-data/fixtures/events/table',
    storage: 'r2://axon-public-data/fixtures/events/table',
    region: 'global',
    endpoint: 'https://data.axon.daxistech.io',
    snapshot: 12,
  },
};

describe('validated browser execution provider', () => {
  it('passes the exact generated browser binding to the executor after validation', async () => {
    const table = canonicalTableForSelection(localSelection);
    const request = await localExecuteRequest();
    const response = create(ExecuteResponseSchema);
    const seen: BrowserExecuteInput[] = [];
    const executeValidated = vi.fn((input: BrowserExecuteInput) => {
      seen.push(input);
      return responses(response);
    });
    const provider = createValidatedBrowserExecutionProvider(
      {
        execute: executeValidated,
        cancel: (cancelRequest) =>
          create(CancelResponseSchema, {
            executionId: cancelRequest.executionId,
            state: ExecutionLifecycleState.CANCEL_REQUESTED,
          }),
      },
      {
        now: () => 1_800_000_000_000,
        isCurrentLocalObjectUrl: (_registryId, url) => url === 'blob:part-000',
      },
    );

    await expect(collect(provider.execute({ table, request }))).resolves.toEqual([response]);
    expect(seen).toEqual([{ table, request }]);
    expect(
      seen[0]?.request.binding.case === 'browserRead' &&
        seen[0].request.binding.value.descriptor?.descriptor.value,
    ).toBe(
      request.binding.case === 'browserRead' && request.binding.value.descriptor?.descriptor.value,
    );
  });

  it.each([
    [
      'unissued proxy binding',
      (request: ExecuteRequest) => {
        if (request.binding.case === 'browserRead') {
          request.binding.value.accessClass = BrowserAccessClass.SESSION_PROXY;
          request.binding.value.descriptor = undefined;
        }
      },
    ],
    [
      'missing binding',
      (request: ExecuteRequest) => {
        request.binding = { case: undefined };
      },
    ],
    [
      'logical-resource binding',
      (request: ExecuteRequest) => {
        if (request.binding.case !== 'browserRead' || !request.binding.value.resource) return;
        request.binding = { case: 'logicalResource', value: request.binding.value.resource };
      },
    ],
    [
      'resource mismatch',
      (request: ExecuteRequest) => {
        if (request.binding.case !== 'browserRead' || !request.binding.value.resource) return;
        request.binding.value.resource.connectionId = 'axon-connection://local-delta/other';
      },
    ],
    [
      'expired lifetime',
      (request: ExecuteRequest) => {
        if (request.binding.case !== 'browserRead') return;
        request.binding.value.notAfter = timestampFromMs(1_799_999_999_999);
      },
    ],
    [
      'stale Blob URL',
      (request: ExecuteRequest) => {
        if (
          request.binding.case !== 'browserRead' ||
          request.binding.value.descriptor?.descriptor.case !== 'snapshot'
        ) {
          return;
        }
        request.binding.value.descriptor.descriptor.value.activeFiles[0]!.url =
          'blob:revoked-part-000';
      },
    ],
  ])('rejects %s before the executor can open anything', async (_label, mutate) => {
    const table = canonicalTableForSelection(localSelection);
    const request = await localExecuteRequest();
    mutate(request);
    const execute = vi.fn(() => responses(create(ExecuteResponseSchema)));
    const provider = createValidatedBrowserExecutionProvider(
      {
        execute,
        cancel: () =>
          create(CancelResponseSchema, {
            executionId: request.executionId,
            state: ExecutionLifecycleState.CANCEL_REQUESTED,
          }),
      },
      {
        now: () => 1_800_000_000_000,
        isCurrentLocalObjectUrl: (_registryId, url) => url === 'blob:part-000',
      },
    );

    await expect(collect(provider.execute({ table, request }))).rejects.toBeInstanceOf(
      BrowserExecutionValidationError,
    );
    expect(execute).not.toHaveBeenCalled();
  });

  it('delegates generated cancellation without translating its authority', async () => {
    const cancel = vi.fn((request) =>
      create(CancelResponseSchema, {
        executionId: request.executionId,
        state: ExecutionLifecycleState.CANCEL_REQUESTED,
      }),
    );
    const provider = createValidatedBrowserExecutionProvider({
      execute: () => responses(create(ExecuteResponseSchema)),
      cancel,
    });
    const request = create(CancelRequestSchema, { executionId: 'execution-local-1' });

    expect(provider.cancel(request)).toEqual(
      create(CancelResponseSchema, {
        executionId: 'execution-local-1',
        state: ExecutionLifecycleState.CANCEL_REQUESTED,
      }),
    );
    expect(cancel).toHaveBeenCalledWith(request);
  });

  it.each([
    [
      'credential-bearing URL',
      'https://user:secret@storage.googleapis.com/public-bucket/events/part-000.parquet',
    ],
    [
      'signed URL',
      'https://storage.googleapis.com/public-bucket/events/part-000.parquet?X-Goog-Signature=secret',
    ],
    ['non-HTTPS URL', 'http://storage.googleapis.com/public-bucket/events/part-000.parquet'],
    ['outside-root URL', 'https://storage.googleapis.com/another-bucket/events/part-000.parquet'],
  ])('rejects a public descriptor with a %s before execution', async (_label, url) => {
    const input = await publicExecuteInput();
    if (
      input.request.binding.case !== 'browserRead' ||
      input.request.binding.value.descriptor?.descriptor.case !== 'snapshot'
    ) {
      throw new Error('public test input omitted its snapshot');
    }
    input.request.binding.value.descriptor.descriptor.value.activeFiles[0]!.url = url;
    const execute = vi.fn(() => responses(create(ExecuteResponseSchema)));
    const provider = createValidatedBrowserExecutionProvider({
      execute,
      cancel: () =>
        create(CancelResponseSchema, {
          executionId: input.request.executionId,
          state: ExecutionLifecycleState.CANCEL_REQUESTED,
        }),
    });

    await expect(collect(provider.execute(input))).rejects.toBeInstanceOf(
      BrowserExecutionValidationError,
    );
    expect(execute).not.toHaveBeenCalled();
  });

  it('accepts a URI-encoded Delta add path addressed once and rejects it encoded twice', async () => {
    const input = await publicExecuteInput();
    if (
      input.request.binding.case !== 'browserRead' ||
      input.request.binding.value.descriptor?.descriptor.case !== 'snapshot'
    ) {
      throw new Error('public test input omitted its snapshot');
    }
    const file = input.request.binding.value.descriptor.descriptor.value.activeFiles[0]!;
    file.path = 'city=New%20York/part-000.parquet';
    file.url =
      'https://storage.googleapis.com/public-bucket/events/city%3DNew%20York/part-000.parquet';
    const execute = vi.fn(() => responses(create(ExecuteResponseSchema)));
    const provider = createValidatedBrowserExecutionProvider({
      execute,
      cancel: () =>
        create(CancelResponseSchema, {
          executionId: input.request.executionId,
          state: ExecutionLifecycleState.CANCEL_REQUESTED,
        }),
    });

    await collect(provider.execute(input));
    expect(execute).toHaveBeenCalledTimes(1);

    file.url =
      'https://storage.googleapis.com/public-bucket/events/city%3DNew%2520York/part-000.parquet';
    await expect(collect(provider.execute(input))).rejects.toBeInstanceOf(
      BrowserExecutionValidationError,
    );
    file.path = 'city=New%2F..%2F..%2Fother/part-000.parquet';
    file.url =
      'https://storage.googleapis.com/public-bucket/events/city%3DNew%2F..%2F..%2Fother/part-000.parquet';
    await expect(collect(provider.execute(input))).rejects.toBeInstanceOf(
      BrowserExecutionValidationError,
    );
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('accepts the explicit same-origin sample fixture but rejects an outside-fixture URL', async () => {
    const input = await sampleExecuteInput();
    const execute = vi.fn(() => responses(create(ExecuteResponseSchema)));
    const provider = createValidatedBrowserExecutionProvider({
      execute,
      cancel: () =>
        create(CancelResponseSchema, {
          executionId: input.request.executionId,
          state: ExecutionLifecycleState.CANCEL_REQUESTED,
        }),
    });

    await collect(provider.execute(input));
    expect(execute).toHaveBeenCalledTimes(1);

    if (
      input.request.binding.case !== 'browserRead' ||
      input.request.binding.value.descriptor?.descriptor.case !== 'snapshot'
    ) {
      throw new Error('sample test input omitted its snapshot');
    }
    input.request.binding.value.descriptor.descriptor.value.activeFiles[0]!.url =
      'https://example.test/fixtures/prod-like/table/part-000.parquet';
    await expect(collect(provider.execute(input))).rejects.toBeInstanceOf(
      BrowserExecutionValidationError,
    );
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('accepts endpoint-scoped R2 reads and rejects a descriptor from another endpoint', async () => {
    const input = await publicR2ExecuteInput();
    const execute = vi.fn(() => responses(create(ExecuteResponseSchema)));
    const provider = createValidatedBrowserExecutionProvider({
      execute,
      cancel: () =>
        create(CancelResponseSchema, {
          executionId: input.request.executionId,
          state: ExecutionLifecycleState.CANCEL_REQUESTED,
        }),
    });

    await collect(provider.execute(input));
    expect(execute).toHaveBeenCalledTimes(1);

    if (
      input.request.binding.case !== 'browserRead' ||
      input.request.binding.value.descriptor?.descriptor.case !== 'snapshot'
    ) {
      throw new Error('R2 test input omitted its snapshot');
    }
    input.request.binding.value.descriptor.descriptor.value.activeFiles[0]!.url =
      'https://qualification.example.com/fixtures/events/table/part-000.parquet';
    await expect(collect(provider.execute(input))).rejects.toBeInstanceOf(
      BrowserExecutionValidationError,
    );
    expect(execute).toHaveBeenCalledTimes(1);
  });
});

async function localExecuteRequest() {
  const table = canonicalTableForSelection(localSelection);
  const deadline = timestampFromMs(1_800_000_120_000);
  const resolution = await dataAccessResolverForSelection(localSelection, {
    loadLocalDeltaRuntime: async () => ({
      registryId: 'local-events',
      schemaName: 'default',
      tableName: 'events',
      descriptor: create(BrowserHttpSnapshotDescriptorSchema, {
        tableUri: 'browser-local://delta-table/events',
        snapshotVersion: 12n,
        activeFiles: [
          {
            path: 'part-000.parquet',
            url: 'blob:part-000',
            sizeBytes: 128n,
            partitionValues: {},
          },
        ],
      }),
    }),
  }).resolve(table.resource!, {
    executionId: 'execution-local-1',
    deadline,
    snapshotVersion: 12,
    signal: new AbortController().signal,
  });
  if (resolution.outcome.case !== 'browserRead') {
    throw new Error(`unexpected resolution ${resolution.outcome.case}`);
  }
  return create(ExecuteRequestSchema, {
    executionId: 'execution-local-1',
    binding: {
      case: 'browserRead',
      value: resolution.outcome.value,
    },
    query: create(QueryRequestSchema, {
      sql: 'select * from events',
      preferredTarget: ExecutionTarget.BROWSER_WASM,
    }),
    deadline,
  });
}

async function publicExecuteInput(): Promise<BrowserExecuteInput> {
  const table = canonicalTableForSelection(publicSelection);
  const deadline = timestampFromMs(1_800_000_120_000);
  const resolution = await dataAccessResolverForSelection(publicSelection, {
    loadPublicObjectStorageDescriptor: async () =>
      create(BrowserHttpSnapshotDescriptorSchema, {
        tableUri: 'gs://public-bucket/events',
        snapshotVersion: 12n,
        activeFiles: [
          {
            path: 'part-000.parquet',
            url: 'https://storage.googleapis.com/public-bucket/events/part-000.parquet',
            sizeBytes: 128n,
            partitionValues: {},
            objectEtag: '"part-v1"',
          },
        ],
      }),
  }).resolve(table.resource!, {
    executionId: 'execution-public-1',
    deadline,
    snapshotVersion: 12,
    signal: new AbortController().signal,
  });
  if (resolution.outcome.case !== 'browserRead') {
    throw new Error(`unexpected resolution ${resolution.outcome.case}`);
  }
  return {
    table,
    request: create(ExecuteRequestSchema, {
      executionId: 'execution-public-1',
      binding: { case: 'browserRead', value: resolution.outcome.value },
      query: create(QueryRequestSchema, {
        sql: 'select * from events',
        preferredTarget: ExecutionTarget.BROWSER_WASM,
      }),
      deadline,
    }),
  };
}

async function publicR2ExecuteInput(): Promise<BrowserExecuteInput> {
  const table = canonicalTableForSelection(publicR2Selection);
  const deadline = timestampFromMs(1_800_000_120_000);
  const resolution = await dataAccessResolverForSelection(publicR2Selection, {
    loadPublicObjectStorageDescriptor: async () =>
      create(BrowserHttpSnapshotDescriptorSchema, {
        tableUri: 'r2://axon-public-data/fixtures/events/table',
        snapshotVersion: 12n,
        activeFiles: [
          {
            path: 'part-000.parquet',
            url: 'https://data.axon.daxistech.io/fixtures/events/table/part-000.parquet',
            sizeBytes: 128n,
            partitionValues: {},
            objectEtag: '"part-v1"',
          },
        ],
      }),
  }).resolve(table.resource!, {
    executionId: 'execution-r2-1',
    deadline,
    snapshotVersion: 12,
    signal: new AbortController().signal,
  });
  if (resolution.outcome.case !== 'browserRead') {
    throw new Error(`unexpected resolution ${resolution.outcome.case}`);
  }
  return {
    table,
    request: create(ExecuteRequestSchema, {
      executionId: 'execution-r2-1',
      binding: { case: 'browserRead', value: resolution.outcome.value },
      query: create(QueryRequestSchema, {
        sql: 'select count(*) from events',
        preferredTarget: ExecutionTarget.BROWSER_WASM,
      }),
      deadline,
    }),
  };
}

async function sampleExecuteInput(): Promise<BrowserExecuteInput> {
  const selection: AvailableQuerySourceSelection = {
    kind: 'sample',
    ref: SAMPLE_QUERY_SOURCE_REF,
    source: SAMPLE_QUERY_SOURCE,
  };
  const table = canonicalTableForSelection(selection);
  const deadline = timestampFromMs(1_800_000_120_000);
  const resolution = await dataAccessResolverForSelection(selection, {
    loadSampleFixtureDescriptor: async () =>
      create(BrowserHttpSnapshotDescriptorSchema, {
        tableUri: 'gs://axon-sandbox/prod-like-events',
        snapshotVersion: 3n,
        activeFiles: [
          {
            path: 'category=A/part-000.parquet',
            url: 'http://localhost:5173/fixtures/prod-like/table/category=A/part-000.parquet',
            sizeBytes: 128n,
            partitionValues: {},
          },
        ],
      }),
  }).resolve(table.resource!, {
    executionId: 'execution-sample-1',
    deadline,
    snapshotVersion: 3,
    signal: new AbortController().signal,
  });
  if (resolution.outcome.case !== 'browserRead') {
    throw new Error(`unexpected resolution ${resolution.outcome.case}`);
  }
  return {
    table,
    request: create(ExecuteRequestSchema, {
      executionId: 'execution-sample-1',
      binding: { case: 'browserRead', value: resolution.outcome.value },
      query: create(QueryRequestSchema, {
        sql: 'select * from events',
        preferredTarget: ExecutionTarget.BROWSER_WASM,
      }),
      deadline,
    }),
  };
}

async function* responses(response: ExecuteResponse): AsyncIterable<ExecuteResponse> {
  yield response;
}

async function collect(values: AsyncIterable<ExecuteResponse>): Promise<ExecuteResponse[]> {
  const collected: ExecuteResponse[] = [];
  for await (const value of values) collected.push(value);
  return collected;
}
