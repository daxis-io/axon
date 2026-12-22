import init, {
  type SandboxQueryCancellation,
  SandboxQuerySession,
  SandboxSqlStream,
} from './wasm/axon_web_wasm';
import * as axonWasm from './wasm/axon_web_wasm';
import {
  BROWSER_SAFE_ARROW_IPC_BYTES,
  BROWSER_SAFE_PREVIEW_STRING_BYTES,
  BROWSER_SAFE_RESULT_ROW_LIMIT,
  MAX_LOCAL_ARROW_IPC_INPUT_BYTES,
  type ArrowIpcTableSummary,
  type BrowserDeltaTableDescriptor,
  type BrowserHttpSnapshotDescriptor,
  type ResolvedSnapshotDescriptor,
  type BrowserWorkerCommand,
  type BrowserWorkerEventContext,
  type BrowserWorkerEventEnvelope,
  type BrowserWorkerInspectParquetCommand,
  type BrowserWorkerLogLevel,
  type BrowserWorkerOpenDeltaTableCommand,
  type BrowserWorkerOpenParquetDatasetCommand,
  type BrowserWorkerProgressStage,
  type BrowserWorkerSqlCommand,
  type ParquetInspectionSummary,
  type QueryError,
  type QueryResultPageRequest,
  type QueryRuntimeLimits,
  type WireBrowserWorkerResponseEnvelope,
  redactUrlSecrets,
} from './axon-browser-sdk';
import { QUERY_RESULT_PAGE_SIZE } from './services/query-pagination.ts';
import {
  buildPublicDeltaLogManifest,
  listBoundedPublicCheckpointObjects,
  publicObjectUrlForDeltaPath,
  parsePublicObjectStorageTableRoot,
} from './services/object-storage.ts';
import {
  PRIVATE_STREAM_PROTOCOL_VERSION,
  QueryCreditGate,
  requireProtocolVersion,
  requireTerminalMetadata,
  type CreditReservation,
  type PrivateChildMessage,
  type PrivateCoordinatorMessage,
  type PrivateCreditClass,
  type PrivateExternalMemoryMetrics,
  type PrivateStreamChunk,
  type PrivateStreamPhase,
} from './sandbox-query-stream-protocol';
import { resolveKernelSnapshot } from './kernel-snapshot.ts';
import { parseBrowserMemoryProfileMib } from './browser-memory-profile.ts';
import { encodeCheckpointRequest, MAX_CHECKPOINT_STAGED_BYTES } from './checkpoint-staging';
import {
  finalizeQueryOutcome,
  type DeferredQueryOutcome,
  type QueryCleanupResult,
} from './sandbox-query-terminal-finalizer.ts';
import {
  BROWSER_SPILL_PRODUCTION_CAP_BYTES,
  acquireQueryScopedOpfsSpill,
  applyBrowserExternalMemoryTelemetry,
  installOpfsSpillBridge,
  privateOpfsSpillMetrics,
  probeBrowserExternalMemory,
  spillErrorName,
  sweepStaleOpfsSpillNamespaces,
  unregisterOpfsSpillExecution,
  type BrowserExternalMemoryCapability,
  type OpfsSpillExecution,
} from './opfs-spill-storage.ts';

type DecimalString = string;

type SandboxCacheMetrics = {
  session_cached_bytes: DecimalString;
  session_table_count: DecimalString;
  max_session_cached_bytes: DecimalString;
};

type SandboxOpenTableOutput = {
  cache_metrics: SandboxCacheMetrics;
};

type WasmStreamChunk = Omit<PrivateStreamChunk, 'version' | 'query_id'>;
type WasmStreamItem = { chunk: WasmStreamChunk } | { terminal: { metadata_json: string } } | null;

type PrivateChildScope = {
  readonly name: string;
  addEventListener(
    type: 'message',
    listener: (event: MessageEvent<PrivateCoordinatorMessage>) => void,
  ): void;
  postMessage(message: PrivateChildMessage, transfer?: Transferable[]): void;
};

type SpillStorageFailure = 'unavailable' | 'quota_exceeded' | 'io_failure';

type ActiveQuery = {
  queryId: string;
  gate: QueryCreditGate;
  stream?: SandboxSqlStream;
  startupCancellation?: SandboxQueryCancellation;
  session?: SandboxQuerySession;
  spill?: OpfsSpillExecution;
  // Why this query runs without spill storage, when it does.
  spillUnavailable?: SpillStorageFailure;
};

type SqlOutcome = DeferredQueryOutcome<unknown, QueryError>;

type PageIndexSession = SandboxQuerySession & {
  set_page_index_mode?: (mode: string, calibrationErrorMarginUs?: number) => void;
};

const QUERY_PREVIEW_LIMIT = QUERY_RESULT_PAGE_SIZE + 1;
const childScope = self as unknown as PrivateChildScope;

let sessionPromise: Promise<SandboxQuerySession> | undefined;
// OPFS support is a property of this worker's browser context, so one probe serves every query of
// the child generation. Quota and I/O failures are not remembered, and a setup failure after a
// successful probe clears it, so a transient fault cannot disable spill for the whole generation.
let externalMemoryCapability: BrowserExternalMemoryCapability | undefined;
let activeQuery: ActiveQuery | undefined;
let commandQueue = Promise.resolve();
const queuedQueryIds = new Set<string>();
const pendingCancellations = new Map<string, 'cancelled' | 'deadline_exceeded'>();
const checkpointOpenControllers = new Map<string, AbortController>();
installOpfsSpillBridge();

childScope.addEventListener('message', (event) => {
  const message = event.data;
  try {
    requireProtocolVersion(message.version);
    if (message.kind === 'credit') {
      if (activeQuery?.queryId === message.query_id) {
        activeQuery.gate.addCredit(message.credit_class, message.sequence, message.bytes);
      }
      return;
    }
    if (message.kind === 'cancel') {
      const checkpointOpen = checkpointOpenControllers.get(message.query_id);
      if (checkpointOpen) {
        checkpointOpen.abort();
        return;
      }
      if (activeQuery?.queryId === message.query_id) {
        cancelActiveQuery(activeQuery, message.reason);
      } else if (queuedQueryIds.has(message.query_id)) {
        if (!pendingCancellations.has(message.query_id)) {
          pendingCancellations.set(message.query_id, message.reason);
        }
      }
      return;
    }
    if (
      'open_delta_table' in message.command &&
      'snapshot_selection' in message.command.open_delta_table.snapshot
    ) {
      checkpointOpenControllers.set(
        message.command.open_delta_table.request_id,
        new AbortController(),
      );
    }
    if ('sql' in message.command) queuedQueryIds.add(message.command.sql.request_id);
    commandQueue = commandQueue.catch(() => undefined).then(() => handleCommand(message.command));
  } catch (error) {
    postStreamFault(activeQuery?.queryId ?? 'unknown', normalizeQueryError(error));
  }
});

postPrivate({ kind: 'ready', version: PRIVATE_STREAM_PROTOCOL_VERSION });

async function handleCommand(command: BrowserWorkerCommand): Promise<void> {
  const context = commandContext(command);
  try {
    if ('open_delta_table' in command) {
      await handleOpenDeltaTable(command.open_delta_table, context);
      return;
    }
    if ('open_parquet_dataset' in command) {
      await handleOpenParquetDataset(command.open_parquet_dataset, context);
      return;
    }
    if ('register_arrow_ipc_table' in command) {
      const { request_id, name, bytes } = command.register_arrow_ipc_table;
      if (
        !(bytes instanceof Uint8Array) ||
        bytes.byteLength === 0 ||
        bytes.byteLength > MAX_LOCAL_ARROW_IPC_INPUT_BYTES
      ) {
        throw queryError(
          'invalid_request',
          'local Arrow IPC input must be a nonempty Uint8Array of at most 8 MiB',
        );
      }
      const session = await ensureSession(context);
      const summary = JSON.parse(
        await session.register_arrow_ipc_table(name, bytes),
      ) as ArrowIpcTableSummary;
      postPublic({ opened: { request_id, name, arrow_ipc: summary } });
      return;
    }
    if ('inspect_parquet' in command) {
      await handleInspectParquet(command.inspect_parquet, context);
      return;
    }
    if ('sql' in command) {
      try {
        await handleSql(command.sql, context);
      } finally {
        queuedQueryIds.delete(command.sql.request_id);
        pendingCancellations.delete(command.sql.request_id);
      }
      return;
    }
    if ('dispose' in command) {
      const session = await ensureSession(context);
      session.dispose_table(command.dispose.name);
      postPublic({
        disposed: {
          request_id: command.dispose.request_id,
          name: command.dispose.name,
        },
      });
      return;
    }
    throw queryError('invalid_request', 'unknown private child worker command');
  } catch (error) {
    const normalized =
      'open_delta_table' in command &&
      checkpointOpenControllers.get(command.open_delta_table.request_id)?.signal.aborted
        ? queryError('execution_failed', 'checkpoint table open cancelled')
        : normalizeQueryError(error);
    emitErrorEvents(context, normalized);
    postPublic({ error: { request_id: requestId(command), error: normalized } });
  } finally {
    if ('open_delta_table' in command) {
      checkpointOpenControllers.delete(command.open_delta_table.request_id);
    }
  }
}

async function handleOpenDeltaTable(
  command: BrowserWorkerOpenDeltaTableCommand,
  context: BrowserWorkerEventContext,
): Promise<void> {
  emitProgress(context, 'started');
  emitLog(context, 'info', 'sandbox child opening Delta table descriptor');
  const session = await ensureSession(context);
  const signal = checkpointOpenControllers.get(command.request_id)?.signal;
  if (signal?.aborted) throw new DOMException('checkpoint table open cancelled', 'AbortError');
  const request = command.snapshot;
  let adopted: BrowserHttpSnapshotDescriptor | undefined;
  let opened: string;
  if ('snapshot_selection' in request && (request.browser_source || request.public_storage)) {
    adopted = await resolveBrowserOwnedSnapshot(request, signal);
    signal?.throwIfAborted();
    opened = await openResolvedSnapshot(session, command.name, adopted);
  } else {
    opened =
      'snapshot_selection' in request
        ? await openCanonicalCheckpointTable(session, command, signal)
        : await openResolvedSnapshot(session, command.name, request);
  }
  const output = JSON.parse(opened) as SandboxOpenTableOutput;
  emitCacheMetrics(context, output.cache_metrics);
  emitProgress(context, 'finished');
  postPublic({
    opened: {
      request_id: command.request_id,
      name: command.name,
      ...(adopted && 'snapshot_selection' in request && request.browser_source
        ? {
            snapshot_reader: 'delta_kernel',
            snapshot_version: adopted.snapshot_version,
            table_uri: adopted.table_uri,
          }
        : {}),
    },
  });
}

function openResolvedSnapshot(session: SandboxQuerySession, name: string, request: BrowserHttpSnapshotDescriptor) {
  const { kernel_schema, ...descriptor } = request;
  return session.open_delta_table(name, JSON.stringify(descriptor), kernel_schema);
}

async function resolveBrowserOwnedSnapshot(
  request: BrowserDeltaTableDescriptor,
  signal: AbortSignal | undefined,
): Promise<BrowserHttpSnapshotDescriptor> {
  const source = request.browser_source;
  const version =
    request.snapshot_selection === 'latest' ? undefined : request.snapshot_selection.version;
  let tableUri: string;
  let objects: unknown[];
  let dataUrl: (path: string, size: number) => string;
  if (request.public_storage) {
    if (source) throw queryError('invalid_request', 'conflicting browser Delta sources');
    const root = parsePublicCheckpointRoot(request.public_storage, new URL(request.table_uri));
    tableUri = request.table_uri;
    objects = await listBoundedPublicCheckpointObjects(root, { signal });
    dataUrl = (path) => publicObjectUrlForDeltaPath(root, path);
  } else if (source?.kind === 'public_object_storage') {
    const root = parsePublicObjectStorageTableRoot(source);
    if (request.table_uri !== source.tableUri) {
      throw queryError('invalid_request', 'public Delta table authority changed');
    }
    tableUri = root.tableUri;
    ({ objects } = await buildPublicDeltaLogManifest(root, { signal }));
    dataUrl = (path) => publicObjectUrlForDeltaPath(root, path);
  } else if (source?.kind === 'local_files') {
    if (!request.table_uri.startsWith('browser-local://delta-table/')) {
      throw queryError('invalid_request', 'invalid local Delta table authority');
    }
    tableUri = request.table_uri;
    const files = new Map<string, (typeof source.files)[number]>();
    objects = [];
    for (const file of source.files) {
      const { path, url, size_bytes } = file;
      if (
        files.has(path) ||
        !url.startsWith('blob:') ||
        !Number.isSafeInteger(size_bytes) ||
        size_bytes < 0 ||
        path
          .split('/')
          .some((part) => !part || part === '.' || part === '..' || part.includes('\\'))
      ) {
        throw queryError('invalid_request', 'invalid or duplicate local Delta file');
      }
      files.set(path, file);
      if (path.startsWith('_delta_log/')) {
        objects.push({ relative_path: path, url, size_bytes });
      }
    }
    dataUrl = (path, size) => {
      const decoded = path
        .split('/')
        .map((part) => {
          const key = decodeURIComponent(part);
          if (!key || key === '.' || key === '..' || key.includes('/') || key.includes('\\')) {
            throw queryError('invalid_request', 'invalid local Delta data path');
          }
          return key;
        })
        .join('/');
      const file = files.get(decoded);
      if (!file || file.size_bytes !== size) {
        throw queryError(
          'invalid_request',
          'active local Delta file is missing or has changed size',
        );
      }
      return file.url;
    };
  } else {
    throw queryError('invalid_request', 'missing browser Delta source');
  }
  const json = await resolveKernelSnapshot(
    axonWasm.resolve_delta_snapshot_from_manifest,
    JSON.stringify({ objects }),
    tableUri,
    version,
    signal,
  );
  const { snapshot_reader, ...selected } = JSON.parse(json) as ResolvedSnapshotDescriptor & {
    snapshot_reader?: string;
    kernel_replay_usage?: unknown;
    kernel_schema?: string;
    partition_columns?: string[];
    table_name?: string;
    min_reader_version?: number;
    min_writer_version?: number;
  };
  // The query descriptor rejects resolver-only metadata.
  delete selected.kernel_replay_usage;
  delete selected.partition_columns;
  delete selected.table_name;
  delete selected.min_reader_version;
  delete selected.min_writer_version;
  if (snapshot_reader !== 'delta_kernel') {
    throw queryError('execution_failed', 'browser snapshot was not resolved by Kernel');
  }
  if (
    selected.table_uri !== tableUri ||
    (version !== undefined && selected.snapshot_version !== version)
  ) {
    throw queryError('invalid_request', 'Kernel selected a different Delta table or version');
  }
  for (const report of [selected.browser_compatibility, selected.required_capabilities]) {
    const unavailable = Object.entries(report?.capabilities ?? {}).find(
      ([, state]) => state === 'native_only' || state === 'unsupported',
    );
    if (unavailable) {
      throw queryError('unsupported_feature', `browser snapshot requires ${unavailable[0]}`);
    }
  }
  return {
    ...selected,
    active_files: selected.active_files.map((file) => ({
      ...file,
      url: dataUrl(file.path, file.size_bytes),
    })),
  };
}

async function openCanonicalCheckpointTable(
  session: SandboxQuerySession,
  command: BrowserWorkerOpenDeltaTableCommand,
  signal?: AbortSignal,
): Promise<string> {
  const descriptor = command.snapshot;
  if (!('snapshot_selection' in descriptor)) throw new Error('missing checkpoint selection');
  const root = new URL(descriptor.table_uri);
  if (
    root.protocol !== 'https:' ||
    !root.pathname.endsWith('/') ||
    root.username ||
    root.password ||
    root.search ||
    root.hash
  ) {
    throw new Error('checkpoint table URI must be an HTTPS directory');
  }
  const selection = descriptor.snapshot_selection;
  const version = selection === 'latest' ? -1 : selection?.version;
  if (!Number.isSafeInteger(version) || (selection !== 'latest' && version < 0)) {
    throw new Error('invalid checkpoint selection');
  }
  const manifest = await fetchCheckpointFixtureManifest(root, signal);
  if (
    !Array.isArray(manifest.objects) ||
    manifest.objects.length === 0 ||
    manifest.objects.length > 64
  ) {
    throw new Error('checkpoint manifest object count is invalid');
  }
  let total = 0;
  const seen = new Set<string>();
  const staged = [];
  for (const object of manifest.objects) {
    if (
      typeof object.relative_path !== 'string' ||
      object.relative_path.split('/').some((part) => !part || part === '.' || part === '..') ||
      /[?#\\]/.test(object.relative_path) ||
      seen.has(object.relative_path) ||
      !Number.isSafeInteger(object.size_bytes) ||
      object.size_bytes < 0 ||
      !object.sha256 ||
      !/^[a-f0-9]{64}$/.test(object.sha256) ||
      'url' in object ||
      'etag' in object
    ) {
      throw new Error('checkpoint manifest object is invalid');
    }
    seen.add(object.relative_path);
    total += object.size_bytes;
    if (total > MAX_CHECKPOINT_STAGED_BYTES)
      throw new Error('checkpoint fixture exceeds its byte limit');
    const encoded = object.relative_path.split('/').map(encodeURIComponent).join('/');
    const response = await fetch(new URL(encoded, root), {
      credentials: 'omit',
      redirect: 'error',
      signal,
    });
    const bytes = await boundedCheckpointBody(response, object.size_bytes);
    const digest = await checkpointSha256(bytes);
    if (digest !== object.sha256) {
      throw new Error('checkpoint object failed its pinned digest');
    }
    if (bytes.byteLength !== object.size_bytes) {
      throw new Error('checkpoint object changed during its admitted read');
    }
    const modified = Date.parse(response.headers.get('last-modified') ?? '');
    if (!Number.isSafeInteger(modified))
      throw new Error('checkpoint object lacks modification time');
    staged.push({
      relative_path: object.relative_path,
      size_bytes: object.size_bytes,
      sha256: digest,
      last_modified_ms: modified,
      bytes: Array.from(bytes),
    });
  }
  if (signal?.aborted) throw new DOMException('checkpoint table open cancelled', 'AbortError');
  const canonical = session as SandboxQuerySession & {
    open_canonical_checkpoint_table(
      name: string,
      tableUri: string,
      version: bigint,
      staged: string,
      cancelled: () => boolean,
    ): Promise<string>;
  };
  return canonical.open_canonical_checkpoint_table(
    command.name,
    descriptor.table_uri,
    BigInt(version),
    encodeCheckpointRequest(staged),
    () => signal?.aborted ?? false,
  );
}

function parsePublicCheckpointRoot(
  binding: NonNullable<BrowserDeltaTableDescriptor['public_storage']>,
  workerRoot: URL,
) {
  const root = parsePublicObjectStorageTableRoot({
    provider: binding.provider,
    tableUri: binding.table_uri,
    region: binding.region,
  });
  if (root.tableRootUrl !== workerRoot.href) {
    throw new Error('public checkpoint worker root does not match its storage binding');
  }
  return root;
}

async function fetchCheckpointFixtureManifest(
  root: URL,
  signal?: AbortSignal,
): Promise<{
  objects: Array<{ relative_path: string; sha256: string; size_bytes: number }>;
}> {
  const response = await fetch(new URL('fixture-manifest.json', root), {
    credentials: 'omit',
    redirect: 'error',
    signal,
  });
  return JSON.parse(new TextDecoder().decode(await boundedCheckpointBody(response, 128 * 1024)));
}

async function boundedCheckpointBody(response: Response, limit: number): Promise<Uint8Array> {
  if (!response.ok || !response.body || !Number.isSafeInteger(limit) || limit < 0) {
    throw new Error('checkpoint authority response is unavailable');
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let length = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > limit) throw new Error('checkpoint authority exceeded byte limit');
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
    reader.releaseLock();
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

async function checkpointSha256(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', bytes.slice().buffer as ArrayBuffer);
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, '0')).join('');
}

async function handleOpenParquetDataset(
  command: BrowserWorkerOpenParquetDatasetCommand,
  context: BrowserWorkerEventContext,
): Promise<void> {
  emitProgress(context, 'started');
  emitLog(context, 'info', 'sandbox child opening Parquet dataset descriptor');
  const session = await ensureSession(context);
  const output = JSON.parse(
    await session.open_parquet_dataset(command.name, JSON.stringify(command.dataset)),
  ) as SandboxOpenTableOutput;
  emitCacheMetrics(context, output.cache_metrics);
  emitProgress(context, 'finished');
  postPublic({ opened: { request_id: command.request_id, name: command.name } });
}

async function handleInspectParquet(
  command: BrowserWorkerInspectParquetCommand,
  context: BrowserWorkerEventContext,
): Promise<void> {
  emitProgress(context, 'started');
  emitLog(context, 'info', 'sandbox child inspecting Parquet metadata');
  emitProgress(context, 'executing');
  const session = await ensureSession(context);
  const summary = JSON.parse(
    await session.inspect_parquet(command.name, command.path),
  ) as ParquetInspectionSummary;
  emitProgress(context, 'finished');
  postPublic({ parquet_inspection: { request_id: command.request_id, summary } });
}

async function handleSql(
  command: BrowserWorkerSqlCommand,
  context: BrowserWorkerEventContext,
): Promise<void> {
  if (command.output !== undefined && command.output !== 'arrow_ipc_stream') {
    postStreamStartFailed(
      command.request_id,
      queryError('invalid_request', 'sandbox child only supports Arrow IPC stream output'),
    );
    return;
  }
  const delivery = command.delivery ?? 'single_buffer';
  if (delivery !== 'single_buffer' && delivery !== 'chunked_buffers') {
    postStreamStartFailed(
      command.request_id,
      queryError('invalid_request', `unsupported Arrow IPC delivery '${String(delivery)}'`),
    );
    return;
  }
  let query: BrowserWorkerSqlCommand['query'];
  try {
    query = queryWithBrowserSafeLimits(command);
  } catch (error) {
    postStreamStartFailed(command.request_id, normalizeQueryError(error));
    return;
  }
  const active: ActiveQuery = {
    queryId: command.request_id,
    gate: new QueryCreditGate(),
  };
  activeQuery = active;
  const pendingCancellation = pendingCancellations.get(command.request_id);
  if (pendingCancellation) cancelActiveQuery(active, pendingCancellation);

  let outcome: SqlOutcome | undefined;
  try {
    emitProgress(context, 'started');
    emitLog(context, 'info', 'sandbox child executing SQL query');
    emitProgress(context, 'planning');
    const session = await ensureSession(context);
    active.session = session;
    await configureExternalMemory(active, session);
    if (active.gate.cancelReason) throw queryError('execution_failed', active.gate.cancelReason);
    // start_sql_stream borrows the session until bootstrap finishes.
    active.startupCancellation = session.cancellation();
    const stream = await session.start_sql_stream(
      command.name,
      JSON.stringify(query),
      QUERY_PREVIEW_LIMIT,
    );
    active.stream = stream;
    if (active.gate.cancelReason === 'deadline_exceeded') stream.cancel_for_deadline();
    if (active.gate.cancelReason === 'cancelled') stream.cancel();
    emitProgress(context, 'executing');
    outcome = {
      kind: 'stream_terminal',
      metadata: await pumpStream(active, stream),
    };
  } catch (error) {
    outcome = {
      kind: active.stream ? 'stream_fault' : 'stream_start_failed',
      error: normalizeQueryError(error),
    };
  } finally {
    active.startupCancellation?.free();
    active.startupCancellation = undefined;
    const pendingOutcome =
      outcome ??
      ({
        kind: 'stream_fault',
        error: queryError('execution_failed', 'query ended without a terminal outcome'),
      } satisfies SqlOutcome);
    try {
      await finalizeQueryOutcome({
        outcome: pendingOutcome,
        failureKind: active.stream ? 'stream_fault' : 'stream_start_failed',
        closeStream: async () => {
          await active.stream?.close();
        },
        cleanup: () => cleanupExternalMemory(active),
        normalizeCloseError: (error) => normalizeQueryError(error),
        publish: (finalOutcome, accounting) => {
          if (finalOutcome.kind === 'stream_terminal') {
            const metadata = finalOutcome.metadata;
            const datafusionMemory = terminalDataFusionMemory(metadata);
            const externalMemory = accounting
              ? privateOpfsSpillMetrics(
                  accounting,
                  datafusionMemory?.limitBytes,
                  datafusionMemory?.peakBytes,
                  spillStorageErrorReason((metadata as { error?: QueryError } | undefined)?.error),
                )
              : undefined;
            applySpillAccountingToTerminalError(metadata, accounting, active.spillUnavailable);
            applyBrowserExternalMemoryTelemetry(
              metadata,
              active.spillUnavailable
                ? { state: 'unsupported', reason: active.spillUnavailable }
                : { state: 'supported' },
              accounting,
              datafusionMemory?.limitBytes,
              datafusionMemory?.peakBytes,
            );
            applyWasmLinearMemoryTelemetry(metadata);
            if (externalMemory && metadata && typeof metadata === 'object') {
              (metadata as { external_memory?: PrivateExternalMemoryMetrics }).external_memory =
                externalMemory;
            }
            requireTerminalMetadata(metadata);
            postPrivate({
              kind: 'stream_terminal',
              version: PRIVATE_STREAM_PROTOCOL_VERSION,
              query_id: active.queryId,
              metadata,
            });
            return;
          }
          const error = normalizeQueryErrorWithSpillAccounting(
            finalOutcome.error,
            accounting,
            active.spillUnavailable,
          );
          const originalMemory =
            pendingOutcome.kind === 'stream_terminal'
              ? terminalDataFusionMemory(pendingOutcome.metadata)
              : undefined;
          const externalMemory = accounting
            ? privateOpfsSpillMetrics(
                accounting,
                originalMemory?.limitBytes,
                originalMemory?.peakBytes,
                spillStorageErrorReason(error),
              )
            : undefined;
          if (finalOutcome.kind === 'stream_start_failed') {
            postStreamStartFailed(active.queryId, error, externalMemory);
          } else {
            postStreamFault(active.queryId, error, externalMemory);
          }
        },
      });
    } finally {
      if (activeQuery === active) activeQuery = undefined;
    }
  }
}

function normalizeQueryErrorWithSpillAccounting(
  error: unknown,
  accounting: ReturnType<OpfsSpillExecution['accounting']> | undefined,
  spillUnavailable: SpillStorageFailure | undefined,
): QueryError {
  const queryError = normalizeQueryError(error);
  applySpillSetupFailure(queryError, spillUnavailable);
  if (
    queryError.code === 'resource_exhausted' &&
    queryError.resource_details?.resource === 'spill_storage' &&
    queryError.resource_details.reason === 'io_failure' &&
    accounting
  ) {
    if (accounting.error_operation) {
      queryError.message = `browser aggregate spill storage I/O failed during ${accounting.error_operation}`;
    }
  }
  return queryError;
}

function applySpillAccountingToTerminalError(
  metadata: unknown,
  accounting: ReturnType<OpfsSpillExecution['accounting']> | undefined,
  spillUnavailable: SpillStorageFailure | undefined,
): void {
  if (!metadata || typeof metadata !== 'object') return;
  const error = (metadata as { error?: unknown }).error;
  if (!error || typeof error !== 'object') return;
  const queryError = error as QueryError;
  applySpillSetupFailure(queryError, spillUnavailable);
  if (!accounting) return;
  if (
    queryError.code !== 'resource_exhausted' ||
    queryError.resource_details?.resource !== 'spill_storage' ||
    queryError.resource_details.reason !== 'io_failure'
  ) {
    return;
  }
  if (accounting.error_operation) {
    queryError.message = `browser aggregate spill storage I/O failed during ${accounting.error_operation}`;
  }
}

// A query that runs without spill storage reports any spill as `unavailable`. When the storage was
// there but full or failing, name that setup failure instead.
function applySpillSetupFailure(
  error: QueryError,
  spillUnavailable: SpillStorageFailure | undefined,
): void {
  if (
    spillUnavailable === undefined ||
    spillUnavailable === 'unavailable' ||
    spillStorageErrorReason(error) !== 'unavailable'
  ) {
    return;
  }
  const setupError = spillSetupQueryError(spillUnavailable);
  error.message = setupError.message;
  error.resource_details = setupError.resource_details;
}

function spillStorageErrorReason(
  error: QueryError | undefined,
): 'unavailable' | 'quota_exceeded' | 'io_failure' | undefined {
  if (error?.code !== 'resource_exhausted') return undefined;
  if (error.resource_details?.resource !== 'spill_storage') return undefined;
  return error.resource_details.reason;
}

async function pumpStream(active: ActiveQuery, stream: SandboxSqlStream): Promise<unknown> {
  let creditCandidates: readonly PrivateCreditClass[] = ['control'];
  for (;;) {
    const reservations = await active.gate.reserveAll(creditCandidates);
    if (active.gate.cancelReason === 'deadline_exceeded') stream.cancel_for_deadline();
    if (active.gate.cancelReason === 'cancelled') stream.cancel();
    const item = (await stream.next()) as WasmStreamItem;
    if (item === null) {
      throw queryError('execution_failed', 'Arrow IPC cursor closed without a terminal outcome');
    }
    if ('terminal' in item) {
      refundReservations(active.gate, reservations);
      return JSON.parse(item.terminal.metadata_json) as unknown;
    }

    const chunk = requireWasmChunk(item.chunk, active.queryId);
    const actualClass: PrivateCreditClass = chunk.phase === 'data' ? 'data' : 'control';
    const actualReservation = reservations?.find(
      (reservation) => reservation.creditClass === actualClass,
    );
    if (!actualReservation) {
      throw queryError(
        'execution_failed',
        `private child pulled ${actualClass} bytes without reserving its full credit window`,
      );
    }
    refundReservations(
      active.gate,
      reservations,
      actualReservation,
      chunk.sequence,
      chunk.bytes.byteLength,
    );
    creditCandidates = nextCreditCandidates(chunk);
    postPrivate({ kind: 'stream_chunk', ...chunk }, [chunk.bytes.buffer]);
  }
}

function applyWasmLinearMemoryTelemetry(metadata: unknown): void {
  if (!metadata || typeof metadata !== 'object') return;
  const terminal = metadata as {
    response?: { metrics?: Record<string, unknown> };
    wasm_memory?: { linear_memory_bytes?: unknown };
  };
  const value = terminal.wasm_memory?.linear_memory_bytes;
  if (typeof value !== 'string' || !terminal.response?.metrics) return;
  const bytes = Number(value);
  if (Number.isSafeInteger(bytes) && bytes >= 0) {
    terminal.response.metrics.wasm_linear_memory_bytes = bytes;
  }
}

function nextCreditCandidates(chunk: PrivateStreamChunk): readonly PrivateCreditClass[] {
  if (chunk.phase === 'schema') {
    return chunk.end_of_logical_batch ? ['data', 'control'] : ['control'];
  }
  if (chunk.phase === 'data') {
    return chunk.end_of_logical_batch ? ['data', 'control'] : ['data'];
  }
  return chunk.end_of_logical_batch ? [] : ['control'];
}

function refundReservations(
  gate: QueryCreditGate,
  reservations: readonly CreditReservation[] | undefined,
  consumed?: CreditReservation,
  sequence?: bigint,
  actualBytes = 0,
): void {
  if (!reservations) return;
  for (const reservation of reservations) {
    if (reservation === consumed) {
      if (sequence === undefined) {
        throw queryError('execution_failed', 'private child transfer omitted its chunk sequence');
      }
      gate.commitTransfer(reservation, sequence, actualBytes);
    } else {
      gate.refundUnused(reservation, 0);
    }
  }
}

function cancelActiveQuery(active: ActiveQuery, reason: 'cancelled' | 'deadline_exceeded'): void {
  active.gate.cancel(reason);
  if (!active.stream) active.startupCancellation?.cancel();
  else if (reason === 'deadline_exceeded') active.stream.cancel_for_deadline();
  else active.stream.cancel();
}

function requireWasmChunk(chunk: WasmStreamChunk, queryId: string): PrivateStreamChunk {
  if (!(chunk.bytes instanceof Uint8Array)) {
    throw queryError('execution_failed', 'Wasm Arrow IPC chunk bytes were not a Uint8Array');
  }
  if (chunk.bytes.byteOffset !== 0 || chunk.bytes.byteLength !== chunk.bytes.buffer.byteLength) {
    throw queryError('execution_failed', 'Wasm Arrow IPC chunk buffer was not exact-sized');
  }
  if (
    typeof chunk.sequence !== 'bigint' ||
    typeof chunk.fragment_index !== 'bigint' ||
    typeof chunk.rows_completed !== 'bigint' ||
    typeof chunk.byte_length !== 'bigint' ||
    (chunk.logical_batch_sequence !== null && typeof chunk.logical_batch_sequence !== 'bigint')
  ) {
    throw queryError('execution_failed', 'Wasm Arrow IPC chunk counters were not bigint values');
  }
  if (chunk.byte_length !== BigInt(chunk.bytes.byteLength)) {
    throw queryError('execution_failed', 'Wasm Arrow IPC chunk byte count was inconsistent');
  }
  if (chunk.phase !== 'schema' && chunk.phase !== 'data' && chunk.phase !== 'end_of_stream') {
    throw queryError('execution_failed', 'Wasm Arrow IPC chunk phase was invalid');
  }
  return {
    ...chunk,
    version: PRIVATE_STREAM_PROTOCOL_VERSION,
    query_id: queryId,
    phase: chunk.phase as PrivateStreamPhase,
  };
}

function ensureSession(context: BrowserWorkerEventContext): Promise<SandboxQuerySession> {
  if (sessionPromise) return sessionPromise;
  const instantiateContext = { ...context, phase: 'instantiate' as const };
  emitProgress(instantiateContext, 'started');
  emitLog(instantiateContext, 'info', 'sandbox child instantiating query bridge');
  const pending = init().then(
    async () => {
      const workerConfig = new URLSearchParams(childScope.name.split('?', 2)[1] ?? '');
      const session = new SandboxQuerySession(parseBrowserMemoryProfileMib(workerConfig));
      await sweepStaleOpfsSpillNamespaces();
      const pageIndexMode = workerConfig.get('page_index_mode');
      if (pageIndexMode !== null) {
        if (!['skip', 'predicate', 'adaptive'].includes(pageIndexMode)) {
          throw new Error('invalid page-index mode requested from sandbox worker');
        }
        const pageIndexSession = session as PageIndexSession;
        if (typeof pageIndexSession.set_page_index_mode !== 'function') {
          throw new Error('page-index mode requested from an incompatible Wasm build');
        }
        const margin = workerConfig.get('page_index_error_margin_us');
        const calibrationErrorMarginUs = margin === null ? undefined : Number(margin);
        if (
          calibrationErrorMarginUs !== undefined &&
          (!Number.isSafeInteger(calibrationErrorMarginUs) || calibrationErrorMarginUs < 0)
        ) {
          throw new Error('invalid adaptive page-index calibration margin requested');
        }
        pageIndexSession.set_page_index_mode(pageIndexMode, calibrationErrorMarginUs);
      }
      emitProgress(instantiateContext, 'finished');
      return session;
    },
    (error: unknown) => {
      // Do not leave a rejected promise memoized: every later command would replay this same
      // rejection with no chance to retry and no fresh diagnosis.
      if (sessionPromise === pending) sessionPromise = undefined;
      const failure = queryError('execution_failed', describeWasmInitFailure(error));
      postPrivate({
        kind: 'child_fault',
        version: PRIVATE_STREAM_PROTOCOL_VERSION,
        stage: 'wasm_init',
        error: failure,
      });
      throw failure;
    },
  );
  sessionPromise = pending;
  return pending;
}

async function configureExternalMemory(
  active: ActiveQuery,
  session: SandboxQuerySession,
): Promise<void> {
  const spillWake = Reflect.get(axonWasm, 'axon_spill_wake') as
    | ((executionId: number, operationId: number) => void)
    | undefined;
  const acquired = spillWake
    ? await acquireQueryScopedOpfsSpill({
        productionCapBytes: BROWSER_SPILL_PRODUCTION_CAP_BYTES,
        wakeOperation: spillWake,
        probe: probeExternalMemoryOncePerChild,
      })
    : ({ state: 'failed', reason: 'unavailable' } as const);
  if (acquired.state === 'failed') {
    if (externalMemoryCapability?.state === 'supported') externalMemoryCapability = undefined;
    // Spill storage is optional. Execution id zero installs the unavailable backend, so the query
    // runs in memory and only an operator that actually needs to spill fails, with a typed
    // spill_storage error.
    active.spillUnavailable = acquired.reason;
    try {
      session.set_external_memory_execution(0);
    } catch {
      throw spillSetupQueryError('io_failure');
    }
    return;
  }

  active.spill = acquired.execution;
  try {
    session.set_external_memory_execution(acquired.execution.id);
  } catch {
    throw spillSetupQueryError('io_failure');
  }
}

async function probeExternalMemoryOncePerChild(): Promise<BrowserExternalMemoryCapability> {
  if (externalMemoryCapability) return externalMemoryCapability;
  const capability = await probeBrowserExternalMemory();
  if (capability.state === 'supported' || capability.reason === 'unavailable') {
    externalMemoryCapability = capability;
  }
  return capability;
}

function spillSetupQueryError(reason: SpillStorageFailure): QueryError {
  const message =
    reason === 'unavailable'
      ? 'browser spill storage is unavailable'
      : reason === 'quota_exceeded'
        ? 'browser spill storage quota is exhausted'
        : 'browser spill storage setup failed';
  return queryError('resource_exhausted', message, {
    resource: 'spill_storage',
    reason,
  });
}

async function cleanupExternalMemory(
  active: ActiveQuery,
): Promise<QueryCleanupResult<ReturnType<OpfsSpillExecution['accounting']>, QueryError>> {
  let clearError: QueryError | undefined;
  try {
    active.session?.clear_external_memory_execution();
  } catch (error) {
    console.warn('[axon] browser spill session cleanup failed', {
      error_name: spillErrorName(error),
    });
    clearError = spillCleanupQueryError();
  }
  const spill = active.spill;
  if (!spill) return { error: clearError };
  active.spill = undefined;
  try {
    await spill.finish();
    return { accounting: spill.accounting(), error: clearError };
  } catch (error) {
    console.warn('[axon] browser spill cleanup failed', {
      error_name: spillErrorName(error),
    });
    const accounting = spill.accounting();
    // A namespace that only ever held its lease costs nothing to leave behind: it is recorded as
    // abandoned and a later worker generation's stale-namespace sweep removes it, so the query's
    // own outcome stands.
    if (accounting.files_created === 0) return { accounting, error: clearError };
    return {
      accounting,
      error: spillCleanupQueryError(),
    };
  } finally {
    unregisterOpfsSpillExecution(spill.id);
  }
}

function spillCleanupQueryError(): QueryError {
  return queryError('resource_exhausted', 'browser aggregate spill cleanup failed', {
    resource: 'spill_storage',
    reason: 'io_failure',
  });
}

function terminalDataFusionMemory(
  metadata: unknown,
): { limitBytes: number; peakBytes: number } | undefined {
  if (!metadata || typeof metadata !== 'object') return undefined;
  const memory = (metadata as { datafusion_memory?: unknown }).datafusion_memory;
  if (!memory || typeof memory !== 'object') return undefined;
  const values = memory as { limit_bytes?: unknown; peak_bytes?: unknown };
  if (typeof values.limit_bytes !== 'string' || typeof values.peak_bytes !== 'string') {
    return undefined;
  }
  const limitBytes = Number(values.limit_bytes);
  const peakBytes = Number(values.peak_bytes);
  if (!Number.isSafeInteger(limitBytes) || !Number.isSafeInteger(peakBytes)) return undefined;
  return { limitBytes, peakBytes };
}

function describeWasmInitFailure(error: unknown): string {
  const detail =
    error instanceof Error ? (error.stack ?? `${error.name}: ${error.message}`) : String(error);
  return `browser wasm module failed to instantiate${wasmInitFailureHint(detail)}: ${detail}`;
}

function wasmInitFailureHint(detail: string): string {
  if (/out of memory|could not allocate|Array buffer allocation failed/i.test(detail)) {
    return ' (likely out of memory)';
  }
  // wasm-bindgen surfaces a served-as-HTML or wrong-MIME asset as a magic-word or MIME complaint,
  // which is the signature of a host answering 200 with an SPA fallback instead of the .wasm file.
  if (/magic word|MIME type|Failed to fetch|NetworkError|404/i.test(detail)) {
    return ' (wasm asset was not served as application/wasm)';
  }
  return '';
}

function queryWithBrowserSafeLimits(
  command: BrowserWorkerSqlCommand,
): BrowserWorkerSqlCommand['query'] {
  const options = {
    include_explain: false,
    collect_metrics: true,
    ...(command.query.options ?? {}),
  };
  if (command.browser_safe_defaults === true) {
    return {
      ...command.query,
      options: {
        ...options,
        result_page: resultPageWithBrowserSafeDefaults(options.result_page),
        runtime_limits: runtimeLimitsWithBrowserSafeDefaults(options.runtime_limits),
      },
    };
  }
  if (!options.result_page || !options.runtime_limits) {
    throw queryError(
      'invalid_request',
      'raw sandbox SQL commands must provide result_page plus runtime_limits or set browser_safe_defaults',
    );
  }
  requirePositiveInteger(options.result_page.limit, 'result_page.limit');
  requireNonNegativeInteger(options.result_page.offset, 'result_page.offset');
  requirePositiveInteger(options.runtime_limits.max_result_rows, 'runtime_limits.max_result_rows');
  requirePositiveInteger(
    options.runtime_limits.max_arrow_ipc_bytes,
    'runtime_limits.max_arrow_ipc_bytes',
  );
  requirePositiveInteger(
    options.runtime_limits.max_preview_string_bytes,
    'runtime_limits.max_preview_string_bytes',
  );
  return { ...command.query, options };
}

function resultPageWithBrowserSafeDefaults(
  page: QueryResultPageRequest | undefined,
): QueryResultPageRequest {
  if (!page) return { limit: BROWSER_SAFE_RESULT_ROW_LIMIT, offset: 0 };
  const limit = requirePositiveInteger(page.limit, 'result_page.limit');
  // A caller that asked for more rows than it gets would read a short page as the end of the
  // result, so an oversized page is refused rather than shrunk.
  if (limit > BROWSER_SAFE_RESULT_ROW_LIMIT) {
    throw queryError(
      'invalid_request',
      `result_page.limit ${limit} exceeds browser-safe maximum ${BROWSER_SAFE_RESULT_ROW_LIMIT}`,
    );
  }
  return {
    limit,
    offset: requireNonNegativeInteger(page.offset, 'result_page.offset'),
  };
}

function runtimeLimitsWithBrowserSafeDefaults(
  limits: QueryRuntimeLimits | undefined,
): QueryRuntimeLimits {
  return {
    ...(limits ?? {}),
    max_result_rows: Math.min(
      optionalPositiveInteger(
        limits?.max_result_rows,
        BROWSER_SAFE_RESULT_ROW_LIMIT,
        'runtime_limits.max_result_rows',
      ),
      BROWSER_SAFE_RESULT_ROW_LIMIT,
    ),
    max_arrow_ipc_bytes: Math.min(
      optionalPositiveInteger(
        limits?.max_arrow_ipc_bytes,
        BROWSER_SAFE_ARROW_IPC_BYTES,
        'runtime_limits.max_arrow_ipc_bytes',
      ),
      BROWSER_SAFE_ARROW_IPC_BYTES,
    ),
    max_preview_string_bytes: Math.min(
      optionalPositiveInteger(
        limits?.max_preview_string_bytes,
        BROWSER_SAFE_PREVIEW_STRING_BYTES,
        'runtime_limits.max_preview_string_bytes',
      ),
      BROWSER_SAFE_PREVIEW_STRING_BYTES,
    ),
  };
}

function emitProgress(context: BrowserWorkerEventContext, stage: BrowserWorkerProgressStage): void {
  postPublic({ progress: { context, stage } });
}

function emitLog(
  context: BrowserWorkerEventContext,
  level: BrowserWorkerLogLevel,
  message: string,
): void {
  postPublic({ log: { context, level, message } });
}

function emitCacheMetrics(context: BrowserWorkerEventContext, metrics: SandboxCacheMetrics): void {
  postPublic({
    cache_metrics: {
      context,
      session_cached_bytes: decimalNumber(metrics.session_cached_bytes),
      session_table_count: decimalNumber(metrics.session_table_count),
      max_session_cached_bytes: decimalNumber(metrics.max_session_cached_bytes),
    },
  });
}

function emitErrorEvents(context: BrowserWorkerEventContext, error: QueryError): void {
  if (error.fallback_reason) postPublic({ fallback: { context, reason: error.fallback_reason } });
  emitLog(context, 'error', error.message);
  postPublic({ terminal_error: { context, error } });
}

function postPublic(
  envelope: WireBrowserWorkerResponseEnvelope | BrowserWorkerEventEnvelope,
): void {
  postPrivate({
    kind: 'public',
    version: PRIVATE_STREAM_PROTOCOL_VERSION,
    envelope,
  });
}

function postStreamStartFailed(
  queryId: string,
  error: QueryError,
  externalMemory?: PrivateExternalMemoryMetrics,
): void {
  postPrivate({
    kind: 'stream_start_failed',
    version: PRIVATE_STREAM_PROTOCOL_VERSION,
    query_id: queryId,
    error,
    ...(externalMemory ? { external_memory: externalMemory } : {}),
  });
}

function postStreamFault(
  queryId: string,
  error: QueryError,
  externalMemory?: PrivateExternalMemoryMetrics,
): void {
  postPrivate({
    kind: 'stream_fault',
    version: PRIVATE_STREAM_PROTOCOL_VERSION,
    query_id: queryId,
    error,
    ...(externalMemory ? { external_memory: externalMemory } : {}),
  });
}

function postPrivate(message: PrivateChildMessage, transfer: Transferable[] = []): void {
  childScope.postMessage(message, transfer);
}

function commandContext(command: BrowserWorkerCommand): BrowserWorkerEventContext {
  if ('register_arrow_ipc_table' in command) {
    const { request_id, name } = command.register_arrow_ipc_table;
    return { phase: 'open', request_id, table_name: name };
  }
  if ('open_delta_table' in command) {
    return {
      phase: 'open',
      request_id: command.open_delta_table.request_id,
      table_name: command.open_delta_table.name,
    };
  }
  if ('open_parquet_dataset' in command) {
    return {
      phase: 'open',
      request_id: command.open_parquet_dataset.request_id,
      table_name: command.open_parquet_dataset.name,
    };
  }
  if ('inspect_parquet' in command) {
    return {
      phase: 'inspect',
      request_id: command.inspect_parquet.request_id,
      table_name: command.inspect_parquet.name,
    };
  }
  if ('sql' in command) {
    return {
      phase: 'query',
      request_id: command.sql.request_id,
      query_id: command.sql.request_id,
      table_name: command.sql.name,
    };
  }
  if ('cancel' in command) {
    return {
      phase: 'query',
      request_id: command.cancel.request_id,
      query_id: command.cancel.query_id ?? command.cancel.request_id,
    };
  }
  if ('open_table' in command) {
    return {
      phase: 'open',
      request_id: command.open_table.request_id,
      table_name: command.open_table.name,
    };
  }
  return {
    phase: 'open',
    request_id: command.dispose.request_id,
    table_name: command.dispose.name,
  };
}

function requestId(command: BrowserWorkerCommand): string {
  if ('register_arrow_ipc_table' in command) return command.register_arrow_ipc_table.request_id;
  if ('open_delta_table' in command) return command.open_delta_table.request_id;
  if ('open_parquet_dataset' in command) return command.open_parquet_dataset.request_id;
  if ('inspect_parquet' in command) return command.inspect_parquet.request_id;
  if ('sql' in command) return command.sql.request_id;
  if ('cancel' in command) return command.cancel.request_id;
  if ('open_table' in command) return command.open_table.request_id;
  return command.dispose.request_id;
}

function normalizeQueryError(error: unknown): QueryError {
  if (isQueryError(error)) return redactQueryError(error);
  if (typeof error === 'string') {
    const parsed = parseQueryErrorJson(error);
    return parsed ? redactQueryError(parsed) : queryError('execution_failed', error);
  }
  if (error instanceof Error) {
    const parsed = parseQueryErrorJson(error.message);
    return parsed ? redactQueryError(parsed) : queryError('execution_failed', error.message);
  }
  return queryError('execution_failed', String(error));
}

function parseQueryErrorJson(value: string): QueryError | undefined {
  try {
    const parsed = JSON.parse(value) as unknown;
    return isQueryError(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function isQueryError(value: unknown): value is QueryError {
  if (!value || typeof value !== 'object') return false;
  const candidate = value as Partial<QueryError>;
  return (
    typeof candidate.code === 'string' &&
    typeof candidate.message === 'string' &&
    candidate.target === 'browser_wasm'
  );
}

function redactQueryError(error: QueryError): QueryError {
  return { ...error, message: redactUrlSecrets(error.message) };
}

function queryError(
  code: QueryError['code'],
  message: string,
  resourceDetails?: QueryError['resource_details'],
): QueryError {
  return {
    code,
    message: redactUrlSecrets(message),
    target: 'browser_wasm',
    resource_details: resourceDetails,
  };
}

function decimalNumber(value: DecimalString | number): number {
  return typeof value === 'number' ? value : Number.parseInt(value, 10);
}

function requirePositiveInteger(value: unknown, path: string): number {
  if (typeof value === 'number' && Number.isInteger(value) && value > 0) return value;
  throw queryError('invalid_request', `${path} must be a positive integer`);
}

function requireNonNegativeInteger(value: unknown, path: string): number {
  if (typeof value === 'number' && Number.isInteger(value) && value >= 0) return value;
  throw queryError('invalid_request', `${path} must be a non-negative integer`);
}

function optionalPositiveInteger(value: unknown, defaultValue: number, path: string): number {
  return value === undefined ? defaultValue : requirePositiveInteger(value, path);
}
