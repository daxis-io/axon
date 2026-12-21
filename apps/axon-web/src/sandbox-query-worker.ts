import {
  ARROW_IPC_STREAM_CONTENT_TYPE,
  MAX_LOCAL_ARROW_IPC_INPUT_BYTES,
  type BrowserWorkerCancelCommand,
  type BrowserWorkerCommand,
  type BrowserWorkerDataFusionMemoryMetrics,
  type BrowserWorkerExternalMemoryMetrics,
  type BrowserWorkerEventContext,
  type BrowserWorkerEventEnvelope,
  type BrowserWorkerLogLevel,
  type BrowserWorkerProgressStage,
  type BrowserWorkerResultPage,
  type BrowserWorkerResultPreview,
  type BrowserWorkerSqlDelivery,
  type BrowserWorkerSqlCommand,
  type FallbackReason,
  type QueryError,
  type QueryMetricsSummary,
  type QueryResponse,
  type WireBrowserWorkerResponseEnvelope,
  redactUrlSecrets,
} from './axon-browser-sdk';
import {
  CoordinatorMemoryBudget,
  CoordinatorQueryLifecycle,
  MAX_COORDINATOR_REQUESTS,
  MAX_COORDINATOR_STAGED_ARROW_IPC_BYTES,
  coordinatorHasCapacity,
  coordinatorMaxArrowIpcBytes,
} from './sandbox-query-coordinator-policy';
import {
  PRIVATE_STREAM_PROTOCOL_VERSION,
  QueryStage,
  QueryStageLimitError,
  requireProtocolVersion,
  requireTerminalMetadata,
  type PrivateChildMessage,
  type PrivateCoordinatorMessage,
  type PrivateDataFusionMemoryMetrics,
  type PrivateExternalMemoryMetrics,
  type PrivateTerminalMetadata,
  type PrivateTerminalStatus,
} from './sandbox-query-stream-protocol';
import { isBrowserDataFusionCancellation } from './services/query-cancellation.ts';
import { querySessionInvalidationMessage } from './services/query-session-invalidation.ts';
import {
  BROWSER_MEMORY_PROFILE_QUERY_PARAM,
  parseBrowserMemoryProfileMib,
} from './browser-memory-profile.ts';

type DecimalString = string;

type SandboxCacheMetrics = {
  session_cached_bytes: DecimalString;
  session_table_count: DecimalString;
  max_session_cached_bytes: DecimalString;
};

type SandboxWireResultPreview = Omit<BrowserWorkerResultPreview, 'row_count'> & {
  row_count: DecimalString;
};

type SandboxTerminalMetadata = PrivateTerminalMetadata & {
  response?: QueryResponse;
  preview?: SandboxWireResultPreview;
  result_page?: BrowserWorkerResultPage;
  preview_string_bytes?: DecimalString;
  preview_duration_ms?: DecimalString;
  cache_metrics?: SandboxCacheMetrics;
  cursor_metrics?: {
    peak_input_batch_bytes: DecimalString;
    peak_pending_encoded_bytes: DecimalString;
    peak_pending_encoded_capacity: DecimalString;
    peak_transport_chunk_bytes: DecimalString;
  };
};

type PublicWorkerScope = {
  readonly name: string;
  location: { href: string };
  addEventListener(
    type: 'message',
    listener: (event: MessageEvent<BrowserWorkerCommand>) => void,
  ): void;
  postMessage(
    message: WireBrowserWorkerResponseEnvelope | BrowserWorkerEventEnvelope,
    transfer?: Transferable[],
  ): void;
};

type ActiveCoordinatorQuery = {
  command: BrowserWorkerSqlCommand;
  context: BrowserWorkerEventContext;
  delivery: BrowserWorkerSqlDelivery;
  lifecycle: CoordinatorQueryLifecycle;
  stage: QueryStage;
  memoryReleased: boolean;
  deadline: ReturnType<typeof setTimeout>;
  watchdog?: ReturnType<typeof setTimeout>;
};

type PendingForwardedCommand = {
  arrowIpcBytes?: number;
  deadline?: ReturnType<typeof setTimeout>;
  context: BrowserWorkerEventContext;
  cancellableCheckpointOpen: boolean;
};

type ChildPhase = 'boot' | 'runtime';

type ChildHealth = 'booting' | 'ready' | 'unrecoverable';

type CoordinatorRuntimeConfig = {
  deadlineMs: number;
  watchdogMs: number;
  maxRequests: number;
  maxStagedBytes: number;
  bootTimeoutMs: number;
  maxBootFailures: number;
  maxRuntimeCrashes: number;
  crashOnCommandNumber?: number;
  firstChildUrl?: string;
};

type CoordinatorConfiguredScope = PublicWorkerScope & {
  __AXON_SANDBOX_QUERY_COORDINATOR_TEST_CONFIG__?: Partial<CoordinatorRuntimeConfig>;
};

const DEFAULT_PRIVATE_QUERY_DEADLINE_MS = 120_000;
const DEFAULT_PRIVATE_QUERY_WATCHDOG_MS = 5_000;
// `ready` is posted before the child touches wasm, so it lands in well under a second in practice.
const DEFAULT_CHILD_BOOT_TIMEOUT_MS = 10_000;
// One boot retry. A child whose script will not load will not load on the third attempt either,
// and without a cap the coordinator spawns a fresh worker per failure forever.
const DEFAULT_MAX_CHILD_BOOT_FAILURES = 2;
const DEFAULT_MAX_CHILD_RUNTIME_CRASHES = 5;
// The first respawn stays synchronous so the very next query still reaches a live child.
const CHILD_RESPAWN_BACKOFF_MS = [0, 250, 500, 1_000, 2_000];
const workerScope = self as unknown as PublicWorkerScope;
const runtimeConfig = coordinatorRuntimeConfig(self as unknown as CoordinatorConfiguredScope);
const memoryBudget = new CoordinatorMemoryBudget(runtimeConfig.maxStagedBytes);
const activeQueries = new Map<string, ActiveCoordinatorQuery>();
const pendingForwardedCommands = new Map<string, PendingForwardedCommand>();
let childCreationCount = 0;
let coordinatorCommandCount = 0;
// A child that dies before it posts `ready` failed to load its script or evaluate its module; one
// that dies after `ready` trapped at runtime. The two need very different fixes, so the crash
// reason records which happened.
let childPhase: ChildPhase = 'boot';
let childHealth: ChildHealth = 'booting';
let consecutiveBootFailures = 0;
let consecutiveRuntimeCrashes = 0;
let unrecoverableReason: string | undefined;
let bootTimer: ReturnType<typeof setTimeout> | undefined;
let respawnTimer: ReturnType<typeof setTimeout> | undefined;
// Tables the page opens live only in the child's session, so a child that received commands takes
// them with it when it is replaced.
let childReceivedCommands = false;
// Set when a recycle dropped that session without failing any request, which happens when every
// in-flight query was already draining or the child died idle. The next request is failed with it
// so the page discards its session and reopens instead of querying an empty replacement.
let unreportedSessionInvalidation: QueryError | undefined;
let child = createChild();

workerScope.addEventListener('message', (event) => {
  const command = event.data;
  if ('cancel' in command) {
    handleCancel(command.cancel);
    return;
  }
  if ('sql' in command) {
    startCoordinatedQuery(command.sql);
    return;
  }
  forwardCommand(command);
});

function forwardCommand(command: BrowserWorkerCommand): void {
  const requestId = commandRequestId(command);
  const context = commandContext(command);
  const lostSession = takeUnreportedSessionInvalidation();
  if (lostSession) {
    postQueryError(requestId, context, lostSession);
    return;
  }
  const unavailable = childUnavailableError();
  if (unavailable) {
    postQueryError(requestId, context, unavailable);
    return;
  }
  if (activeQueries.has(requestId) || pendingForwardedCommands.has(requestId)) {
    postQueryError(
      requestId,
      context,
      queryError('invalid_request', `request '${requestId}' is already active in the coordinator`),
    );
    return;
  }
  if (
    !coordinatorHasCapacity(
      activeQueries.size,
      pendingForwardedCommands.size,
      runtimeConfig.maxRequests,
    )
  ) {
    postQueryError(
      requestId,
      context,
      queryError(
        'fallback_required',
        `browser coordinator request capacity (${runtimeConfig.maxRequests}) is exhausted`,
        'browser_runtime_constraint',
      ),
    );
    return;
  }
  let buffer: ArrayBuffer | undefined;
  if ('register_arrow_ipc_table' in command) {
    const { bytes } = command.register_arrow_ipc_table;
    if (
      !(bytes instanceof Uint8Array) ||
      !(bytes.buffer instanceof ArrayBuffer) ||
      bytes.byteLength === 0 ||
      bytes.byteLength !== bytes.buffer.byteLength ||
      bytes.byteLength > MAX_LOCAL_ARROW_IPC_INPUT_BYTES
    ) {
      postQueryError(
        requestId,
        context,
        queryError(
          'invalid_request',
          'local Arrow IPC input must use an exact-sized buffer of at most 8 MiB',
        ),
      );
      return;
    }
    let inFlight = bytes.byteLength;
    for (const pending of pendingForwardedCommands.values()) {
      inFlight += pending.arrowIpcBytes ?? 0;
    }
    if (inFlight > MAX_LOCAL_ARROW_IPC_INPUT_BYTES) {
      postQueryError(
        requestId,
        context,
        queryError('resource_exhausted', 'pending local Arrow IPC input exceeds 8 MiB', undefined, {
          resource: 'operator_memory',
          reason: 'quota_exceeded',
        }),
      );
      return;
    }
    buffer = bytes.buffer;
  }
  const pending: PendingForwardedCommand = {
    context,
    cancellableCheckpointOpen:
      'open_delta_table' in command && 'snapshot_selection' in command.open_delta_table.snapshot,
    arrowIpcBytes: buffer?.byteLength,
  };
  if (buffer) {
    // A timed-out import may already have committed, so recycle its session before allowing retry.
    pending.deadline = setTimeout(() => {
      handleChildCrash(
        `sandbox query child did not settle Arrow IPC registration '${requestId}' within ${runtimeConfig.deadlineMs}ms`,
      );
    }, runtimeConfig.deadlineMs);
  }
  pendingForwardedCommands.set(requestId, pending);
  try {
    postToChild(
      { kind: 'command', version: PRIVATE_STREAM_PROTOCOL_VERSION, command },
      buffer ? [buffer] : [],
    );
  } catch (error) {
    finishForwardedCommand(requestId);
    postQueryError(requestId, context, normalizeQueryError(error));
  }
}

function finishForwardedCommand(requestId: string): void {
  clearTimeout(pendingForwardedCommands.get(requestId)?.deadline);
  pendingForwardedCommands.delete(requestId);
}

function createChild(): Worker {
  const configuredFirstChildUrl =
    childCreationCount === 0 ? runtimeConfig.firstChildUrl : undefined;
  childCreationCount += 1;
  // Only the test override has a URL known ahead of time. The default child is addressed by the
  // inline `new URL(..., import.meta.url)` below and its real location is reported by the browser
  // on the error event, so diagnostics prefer that over anything computed here.
  const configuredUrl = configuredFirstChildUrl
    ? new URL(configuredFirstChildUrl, workerScope.location.href).href
    : undefined;
  childPhase = 'boot';
  childHealth = 'booting';
  childReceivedCommands = false;
  clearBootTimer();
  const workerSearchParams = new URL(globalThis.location.href).searchParams;
  const workerNameParams = new URLSearchParams(workerScope.name.split('?', 2)[1] ?? '');
  const childConfig = new URLSearchParams();
  const requestedMemoryProfileMiB =
    workerNameParams.get(BROWSER_MEMORY_PROFILE_QUERY_PARAM) ??
    workerSearchParams.get(BROWSER_MEMORY_PROFILE_QUERY_PARAM) ??
    workerNameParams.get('datafusion_memory_profile_mib') ??
    workerSearchParams.get('datafusion_memory_profile_mib');
  const memoryProfileParams = new URLSearchParams();
  if (requestedMemoryProfileMiB !== null) {
    memoryProfileParams.set(BROWSER_MEMORY_PROFILE_QUERY_PARAM, requestedMemoryProfileMiB);
  }
  childConfig.set(
    BROWSER_MEMORY_PROFILE_QUERY_PARAM,
    String(parseBrowserMemoryProfileMib(memoryProfileParams)),
  );
  const pageIndexMode = workerSearchParams.get('page_index_mode');
  if (pageIndexMode !== null) childConfig.set('page_index_mode', pageIndexMode);
  const pageIndexErrorMarginUs = workerSearchParams.get('page_index_error_margin_us');
  if (pageIndexErrorMarginUs !== null) {
    childConfig.set('page_index_error_margin_us', pageIndexErrorMarginUs);
  }
  const serializedChildConfig = childConfig.toString();
  const childName =
    serializedChildConfig.length === 0
      ? 'axon-sandbox-query-child'
      : `axon-sandbox-query-child?${serializedChildConfig}`;
  let next: Worker;
  try {
    // The default branch must keep `new URL('./sandbox-query-child-worker.ts', import.meta.url)`
    // inline inside `new Worker(...)`. That exact shape is what makes the bundler compile the child
    // into a worker chunk; hand it a precomputed URL and it copies the TypeScript source through as
    // a static asset instead, which parses only on a dev server that transpiles it on the fly.
    next = configuredUrl
      ? new Worker(new URL(configuredUrl), {
          type: 'module',
          name: childName,
        })
      : new Worker(new URL('./sandbox-query-child-worker.ts', import.meta.url), {
          type: 'module',
          name: childName,
        });
  } catch (error) {
    // Construction throws rather than firing `error` when the environment refuses the worker
    // outright, such as a host that cannot route nested module workers.
    const reason = `child worker spawn rejected: ${describeErrorValue(error)}`;
    console.error('[axon] sandbox query child worker could not be constructed', {
      url: configuredUrl ?? '(bundled child worker chunk)',
      error,
    });
    emitLog({ phase: 'instantiate' }, 'error', reason);
    throw new Error(reason, { cause: error });
  }
  next.addEventListener('message', (event: MessageEvent<PrivateChildMessage>) => {
    if (child !== next) return;
    handleChildMessage(event.data);
  });
  next.addEventListener('error', (event) => {
    if (child !== next) return;
    // Keep preventDefault so the error does not also propagate to the coordinator's global scope,
    // but log the detail first: preventDefault suppresses the browser's own console report, which
    // is why these crashes previously left no trace anywhere.
    event.preventDefault();
    const phase = childPhase;
    // A script that loaded but failed to parse — the shape a host takes when it answers the worker
    // request with HTML or TypeScript — reports its real URL here.
    const reportedUrl = event.filename || configuredUrl;
    handleChildCrash(childErrorReason(event, reportedUrl, phase));
    if (phase === 'boot' && reportedUrl) void reportChildScriptProbe(reportedUrl);
  });
  next.addEventListener('messageerror', (event) => {
    if (child !== next) return;
    console.error('[axon] sandbox query child worker sent an uncloneable message', {
      url: configuredUrl ?? '(bundled child worker chunk)',
      data: event.data,
    });
    handleChildCrash(
      `child worker emitted an invalid structured-clone message: ${describeMessagePayload(event.data)}`,
    );
  });
  bootTimer = setTimeout(() => {
    if (child !== next || childHealth !== 'booting') return;
    handleChildCrash(`child worker never signalled ready within ${runtimeConfig.bootTimeoutMs}ms`);
  }, runtimeConfig.bootTimeoutMs);
  return next;
}

function clearBootTimer(): void {
  if (bootTimer === undefined) return;
  clearTimeout(bootTimer);
  bootTimer = undefined;
}

function describeErrorValue(value: unknown): string {
  if (value instanceof Error) return value.stack ?? `${value.name}: ${value.message}`;
  if (typeof value === 'string') return value;
  if (value === undefined || value === null) return '';
  try {
    return String(value);
  } catch {
    return '(unstringifiable error value)';
  }
}

function describeMessagePayload(value: unknown): string {
  if (value === undefined || value === null) return '(no payload)';
  const name = (value as { constructor?: { name?: string } }).constructor?.name;
  return name ?? typeof value;
}

function childErrorReason(event: ErrorEvent, url: string | undefined, phase: ChildPhase): string {
  // A WebAssembly trap arrives as a RuntimeError whose stack carries the wasm frame offsets, so
  // prefer the error object over the bare message when both are present.
  const detail = event.message || describeErrorValue(event.error) || '(empty ErrorEvent)';
  const at = event.filename ? ` at ${event.filename}:${event.lineno}:${event.colno}` : '';
  console.error('[axon] sandbox query child worker error', {
    phase,
    url: url ?? '(bundled child worker chunk)',
    message: event.message,
    filename: event.filename,
    lineno: event.lineno,
    colno: event.colno,
    error: event.error,
  });
  return `child worker crashed (${phase}): ${detail}${at}`;
}

async function reportChildScriptProbe(url: string): Promise<void> {
  // Browsers report a worker script that failed to fetch as an ErrorEvent with an empty message,
  // so the status and content-type of the script itself are the only way to tell a 404 from a
  // wrong MIME type from an SPA fallback that answered 200 with HTML.
  const probe = await probeChildScript(url);
  console.error('[axon] sandbox query child script probe', { url, probe });
  emitLog({ phase: 'instantiate' }, 'error', `child worker boot failure; ${probe}`);
}

async function probeChildScript(url: string): Promise<string> {
  try {
    const response = await fetch(url, { cache: 'no-store' });
    const contentType = response.headers.get('content-type') ?? '(no content-type)';
    return `child script probe: ${response.status} ${contentType}`;
  } catch (error) {
    return `child script probe failed: ${describeErrorValue(error)}`;
  }
}

function startCoordinatedQuery(command: BrowserWorkerSqlCommand): void {
  const queryId = command.request_id;
  const context = commandContext({ sql: command });
  const lostSession = takeUnreportedSessionInvalidation();
  if (lostSession) {
    postQueryError(queryId, context, lostSession);
    return;
  }
  const unavailable = childUnavailableError();
  if (unavailable) {
    postQueryError(queryId, context, unavailable);
    return;
  }
  if (activeQueries.has(queryId) || pendingForwardedCommands.has(queryId)) {
    postQueryError(
      queryId,
      context,
      queryError('invalid_request', `query '${queryId}' is already active in the coordinator`),
    );
    return;
  }
  if (
    !coordinatorHasCapacity(
      activeQueries.size,
      pendingForwardedCommands.size,
      runtimeConfig.maxRequests,
    )
  ) {
    postQueryError(
      queryId,
      context,
      queryError(
        'fallback_required',
        `browser coordinator request capacity (${runtimeConfig.maxRequests}) is exhausted`,
        'browser_runtime_constraint',
      ),
    );
    return;
  }
  const delivery = command.delivery ?? 'single_buffer';
  if (delivery !== 'single_buffer' && delivery !== 'chunked_buffers') {
    postQueryError(
      queryId,
      context,
      queryError('invalid_request', `unsupported Arrow IPC delivery '${String(delivery)}'`),
    );
    return;
  }
  let maxBytes: number;
  try {
    maxBytes = coordinatorMaxArrowIpcBytes(command);
  } catch (error) {
    postQueryError(
      queryId,
      context,
      queryError('invalid_request', error instanceof Error ? error.message : String(error)),
    );
    return;
  }
  if (!memoryBudget.tryReserve(queryId, maxBytes)) {
    const memory = memoryBudget.snapshot();
    postQueryError(
      queryId,
      context,
      queryError(
        'resource_exhausted',
        `browser coordinator aggregate staging capacity (${memory.currentReservedBytes} of ${memory.limitBytes} bytes reserved) cannot admit ${maxBytes} bytes`,
        undefined,
        {
          resource: 'result_output',
          reason: 'unavailable',
        },
      ),
    );
    return;
  }
  const deadline = setTimeout(() => {
    const active = activeQueries.get(queryId);
    if (!active) return;
    beginAuthoritativeDrain(
      active,
      'deadline_exceeded',
      queryError(
        'execution_failed',
        'browser DataFusion query deadline exceeded in the coordinator',
      ),
      'deadline_exceeded',
    );
  }, runtimeConfig.deadlineMs);
  const active: ActiveCoordinatorQuery = {
    command,
    context,
    delivery,
    lifecycle: new CoordinatorQueryLifecycle(),
    stage: new QueryStage(queryId, maxBytes),
    memoryReleased: false,
    deadline,
  };
  activeQueries.set(queryId, active);
  postToChild({
    kind: 'command',
    version: PRIVATE_STREAM_PROTOCOL_VERSION,
    command: { sql: command },
  });
}

function handleCancel(command: BrowserWorkerCancelCommand): void {
  const queryId = command.query_id ?? command.request_id;
  const active = activeQueries.get(queryId);
  if (!active) {
    if (pendingForwardedCommands.get(queryId)?.cancellableCheckpointOpen) {
      postToChild({
        kind: 'cancel',
        version: PRIVATE_STREAM_PROTOCOL_VERSION,
        query_id: queryId,
        reason: 'cancelled',
      });
    }
    return;
  }
  beginAuthoritativeDrain(
    active,
    'cancelled',
    queryError(
      'execution_failed',
      'experimental browser DataFusion query cancelled in the coordinator',
    ),
    'cancelled',
  );
}

function handleChildMessage(message: PrivateChildMessage): void {
  try {
    requireProtocolVersion(message.version);
    if (message.kind === 'ready') {
      childPhase = 'runtime';
      childHealth = 'ready';
      consecutiveBootFailures = 0;
      clearBootTimer();
      return;
    }
    if (message.kind === 'public') {
      workerScope.postMessage(message.envelope);
      const requestId = responseRequestId(message.envelope);
      if (requestId) finishForwardedCommand(requestId);
      return;
    }
    if (message.kind === 'child_fault') {
      // Carries no query_id: the child failed outside any one query, so report it on its own
      // channel and let the per-query error arrive through the normal command failure path.
      console.error('[axon] sandbox query child fault', {
        stage: message.stage,
        error: message.error,
      });
      emitLog({ phase: 'instantiate' }, 'error', message.error.message);
      return;
    }
    const active = activeQueries.get(message.query_id);
    if (!active) return;
    if (active.lifecycle.state === 'draining') {
      if (message.kind === 'stream_terminal') {
        finishActiveQuery(
          message.query_id,
          normalizePrivateDataFusionMemoryMetrics(message.metadata.datafusion_memory),
          normalizePrivateExternalMemoryMetrics(message.metadata.external_memory),
        );
      } else if (message.kind !== 'stream_chunk') {
        finishActiveQuery(
          message.query_id,
          undefined,
          normalizePrivateExternalMemoryMetrics(message.external_memory),
        );
      }
      return;
    }

    if (message.kind === 'stream_chunk') {
      const credit = active.stage.stage(message);
      memoryBudget.recordStaged(message.query_id, credit.byte_length);
      postToChild({
        kind: 'credit',
        version: PRIVATE_STREAM_PROTOCOL_VERSION,
        query_id: message.query_id,
        sequence: message.sequence,
        credit_class: credit.credit_class,
        bytes: credit.byte_length,
      });
      return;
    }
    if (message.kind === 'stream_terminal') {
      finishFromTerminal(active, message.metadata);
      return;
    }
    if (!active.lifecycle.beginDrain('failed')) return;
    active.stage.discard();
    const externalMemory = normalizePrivateExternalMemoryMetrics(message.external_memory);
    releaseActiveMemory(active, undefined, externalMemory);
    postQueryError(message.query_id, active.context, message.error);
    finishActiveQuery(message.query_id, undefined, externalMemory);
  } catch (error) {
    const queryId = 'query_id' in message ? message.query_id : undefined;
    if (!queryId) return;
    const active = activeQueries.get(queryId);
    if (!active) return;
    beginAuthoritativeDrain(
      active,
      'failed',
      error instanceof QueryStageLimitError
        ? queryError('resource_exhausted', error.message, undefined, {
            resource: 'result_output',
            reason: 'unavailable',
          })
        : normalizeQueryError(error),
      'cancelled',
    );
  }
}

function finishFromTerminal(
  active: ActiveCoordinatorQuery,
  metadataValue: PrivateTerminalMetadata,
): void {
  requireTerminalMetadata(metadataValue);
  const metadata = metadataValue as SandboxTerminalMetadata;
  const datafusionMemory = normalizePrivateDataFusionMemoryMetrics(metadata.datafusion_memory);
  const externalMemory = normalizePrivateExternalMemoryMetrics(metadata.external_memory);
  if (metadata.status !== 'succeeded') {
    if (!active.lifecycle.beginDrain(metadata.status)) return;
    active.stage.discard();
    const error =
      metadata.error ??
      queryError(
        'execution_failed',
        metadata.status === 'deadline_exceeded'
          ? 'browser DataFusion query deadline exceeded'
          : metadata.status === 'cancelled'
            ? 'experimental browser DataFusion query cancelled during Arrow IPC cursor pull'
            : 'browser DataFusion query failed without structured error metadata',
      );
    releaseActiveMemory(active, datafusionMemory, externalMemory);
    postQueryError(active.command.request_id, active.context, error, metadata.status);
    finishActiveQuery(active.command.request_id, datafusionMemory, externalMemory);
    return;
  }

  let chunks: Uint8Array[];
  try {
    chunks = active.stage.commit(metadata);
    if (!active.lifecycle.beginDrain('succeeded')) return;
    // The child completed a query, so any earlier crash streak is not a persistent fault.
    consecutiveRuntimeCrashes = 0;
    commitSuccessfulQuery(active, metadata, chunks, datafusionMemory, externalMemory);
  } catch (error) {
    active.lifecycle.beginDrain('failed');
    active.stage.discard();
    releaseActiveMemory(active, datafusionMemory, externalMemory);
    postQueryError(active.command.request_id, active.context, normalizeQueryError(error));
  } finally {
    finishActiveQuery(active.command.request_id, datafusionMemory, externalMemory);
  }
}

function commitSuccessfulQuery(
  active: ActiveCoordinatorQuery,
  metadata: SandboxTerminalMetadata,
  chunks: Uint8Array[],
  datafusionMemory: BrowserWorkerDataFusionMemoryMetrics | undefined,
  externalMemory: BrowserWorkerExternalMemoryMetrics | undefined,
): void {
  if (
    !metadata.response ||
    !metadata.preview ||
    !metadata.cache_metrics ||
    !metadata.cursor_metrics
  ) {
    throw queryError('execution_failed', 'successful child terminal omitted response metadata');
  }
  const arrowIpcByteLength = decimalNumber(metadata.arrow_ipc_byte_length);
  const preview = normalizePreview(metadata.preview);
  const previewStringBytes = decimalNumber(metadata.preview_string_bytes ?? '0');
  const previewDurationMs = decimalNumber(metadata.preview_duration_ms ?? '0');
  const publicChunkCount =
    active.delivery === 'chunked_buffers' ? chunks.length : arrowIpcByteLength === 0 ? 0 : 1;
  const response: QueryResponse = {
    ...metadata.response,
    metrics: {
      ...metadata.response.metrics,
      arrow_ipc_bytes: arrowIpcByteLength,
      arrow_ipc_chunk_count: publicChunkCount,
      preview_rows: preview.rows.length,
      preview_string_bytes: previewStringBytes,
      preview_duration_ms: previewDurationMs,
      coordinator_peak_staged_bytes: active.stage.peakStagedByteLength,
      coordinator_staging_limit_bytes: active.stage.stagingLimitBytes,
      cursor_peak_pending_encoded_bytes: decimalNumber(
        metadata.cursor_metrics.peak_pending_encoded_bytes,
      ),
      cursor_peak_transport_chunk_bytes: decimalNumber(
        metadata.cursor_metrics.peak_transport_chunk_bytes,
      ),
    },
  };

  emitRangeReadMetrics(active.context, response.metrics);
  if (response.fallback_reason) emitFallback(active.context, response.fallback_reason);
  emitCacheMetrics(active.context, metadata.cache_metrics);
  emitProgress(active.context, 'arrow_ipc_ready');

  if (active.delivery === 'chunked_buffers') {
    postCommittedChunks(active.context, active.command.request_id, chunks);
    releaseActiveMemory(active, datafusionMemory, externalMemory);
    emitProgress(active.context, 'finished');
    postResponse({
      success: {
        request_id: active.command.request_id,
        response,
        result: {
          format: 'stream',
          content_type: ARROW_IPC_STREAM_CONTENT_TYPE,
          delivery: 'chunked_buffers',
          byte_length: arrowIpcByteLength,
          chunk_count: publicChunkCount,
        },
        preview,
        ...(metadata.result_page ? { result_page: metadata.result_page } : {}),
      },
    });
    return;
  }

  const bytes = checkedSingleBuffer(chunks, arrowIpcByteLength);
  chunks.length = 0;
  releaseActiveMemory(active, datafusionMemory, externalMemory);
  emitProgress(active.context, 'finished');
  postResponse(
    {
      success: {
        request_id: active.command.request_id,
        response,
        result: {
          format: 'stream',
          content_type: ARROW_IPC_STREAM_CONTENT_TYPE,
          delivery: 'single_buffer',
          bytes,
          byte_length: arrowIpcByteLength,
          chunk_count: publicChunkCount,
        },
        preview,
        ...(metadata.result_page ? { result_page: metadata.result_page } : {}),
      },
    },
    [bytes.buffer],
  );
}

function postCommittedChunks(
  context: BrowserWorkerEventContext,
  requestId: string,
  chunks: Uint8Array[],
): void {
  let byteOffset = 0;
  for (let sequence = 0; sequence < chunks.length; sequence += 1) {
    const chunk = chunks[sequence];
    requireExactSizedChunk(chunk);
    const chunkByteLength = chunk.byteLength;
    workerScope.postMessage(
      {
        arrow_ipc_chunk: {
          context,
          request_id: requestId,
          sequence,
          byte_offset: byteOffset,
          byte_length: chunkByteLength,
          bytes: chunk,
        },
      },
      [chunk.buffer],
    );
    byteOffset += chunkByteLength;
  }
}

function checkedSingleBuffer(chunks: Uint8Array[], expectedLength: number): Uint8Array {
  if (!Number.isSafeInteger(expectedLength) || expectedLength < 0) {
    throw queryError('execution_failed', 'Arrow IPC terminal length was not a safe integer');
  }
  const output = new Uint8Array(expectedLength);
  let offset = 0;
  for (const chunk of chunks) {
    requireExactSizedChunk(chunk);
    const next = offset + chunk.byteLength;
    if (!Number.isSafeInteger(next) || next > output.byteLength) {
      throw queryError('execution_failed', 'Arrow IPC staged chunks exceeded terminal length');
    }
    output.set(chunk, offset);
    offset = next;
  }
  if (offset !== output.byteLength) {
    throw queryError('execution_failed', 'Arrow IPC staged chunks did not fill terminal length');
  }
  return output;
}

function requireExactSizedChunk(chunk: Uint8Array): void {
  if (chunk.byteOffset !== 0 || chunk.byteLength !== chunk.buffer.byteLength) {
    throw queryError('execution_failed', 'Arrow IPC staged chunk was not exact-sized');
  }
}

function beginAuthoritativeDrain(
  active: ActiveCoordinatorQuery,
  status: PrivateTerminalStatus,
  error: QueryError,
  cancelReason: 'cancelled' | 'deadline_exceeded',
): void {
  if (!active.lifecycle.beginDrain(status)) return;
  clearTimeout(active.deadline);
  active.stage.discard();
  postQueryError(active.command.request_id, active.context, error, status);
  postToChild({
    kind: 'cancel',
    version: PRIVATE_STREAM_PROTOCOL_VERSION,
    query_id: active.command.request_id,
    reason: cancelReason,
  });
  active.watchdog = setTimeout(() => {
    const current = activeQueries.get(active.command.request_id);
    if (current !== active || active.lifecycle.state !== 'draining') return;
    handleChildCrash(
      `sandbox query child did not drain '${active.command.request_id}' within ${runtimeConfig.watchdogMs}ms`,
    );
  }, runtimeConfig.watchdogMs);
}

function finishActiveQuery(
  queryId: string,
  datafusionMemory?: BrowserWorkerDataFusionMemoryMetrics,
  externalMemory?: BrowserWorkerExternalMemoryMetrics,
): void {
  const active = activeQueries.get(queryId);
  if (!active) return;
  clearTimeout(active.deadline);
  if (active.watchdog) clearTimeout(active.watchdog);
  if (active.lifecycle.state === 'draining') active.lifecycle.finishDrain();
  releaseActiveMemory(active, datafusionMemory, externalMemory);
  activeQueries.delete(queryId);
}

function handleChildCrash(invalidationReason: string): void {
  recycleChild(invalidationReason);
}

function recycleChild(invalidationReason: string): void {
  const invalidationError = queryError(
    'execution_failed',
    querySessionInvalidationMessage(invalidationReason),
  );
  const hadInFlightWork = activeQueries.size > 0 || pendingForwardedCommands.size > 0;
  let reportedInvalidation = pendingForwardedCommands.size > 0;
  for (const [queryId, active] of activeQueries) {
    active.stage.discard();
    releaseActiveMemory(active);
    if (active.lifecycle.beginDrain('failed')) {
      postQueryError(queryId, active.context, invalidationError);
      reportedInvalidation = true;
    }
    clearTimeout(active.deadline);
    if (active.watchdog) clearTimeout(active.watchdog);
    if (active.lifecycle.state === 'draining') active.lifecycle.finishDrain();
  }
  activeQueries.clear();
  for (const [requestId, pending] of pendingForwardedCommands) {
    finishForwardedCommand(requestId);
    postQueryError(requestId, pending.context, invalidationError);
  }
  // A child that dies with nothing in flight — the common shape of a boot failure — reports through
  // neither loop above, so surface the reason on its own channel too.
  if (!hadInFlightWork) {
    emitLog({ phase: 'instantiate' }, 'error', invalidationError.message);
  }
  if (reportedInvalidation) {
    unreportedSessionInvalidation = undefined;
  } else if (childReceivedCommands) {
    unreportedSessionInvalidation = invalidationError;
  }

  const previousChild = child;
  const crashedPhase = childPhase;
  clearBootTimer();

  let exhausted: boolean;
  let backoffMs: number;
  if (crashedPhase === 'boot') {
    consecutiveBootFailures += 1;
    exhausted = consecutiveBootFailures >= runtimeConfig.maxBootFailures;
    backoffMs = 0;
  } else {
    consecutiveRuntimeCrashes += 1;
    exhausted = consecutiveRuntimeCrashes >= runtimeConfig.maxRuntimeCrashes;
    backoffMs =
      CHILD_RESPAWN_BACKOFF_MS[
        Math.min(consecutiveRuntimeCrashes - 1, CHILD_RESPAWN_BACKOFF_MS.length - 1)
      ] ?? 0;
  }

  if (exhausted) {
    enterUnrecoverable(invalidationReason, crashedPhase);
    previousChild.terminate();
    return;
  }

  if (backoffMs === 0) {
    respawnChild(previousChild, invalidationReason, crashedPhase);
    return;
  }
  respawnTimer = setTimeout(() => {
    respawnTimer = undefined;
    respawnChild(previousChild, invalidationReason, crashedPhase);
  }, backoffMs);
}

function respawnChild(previousChild: Worker, reason: string, phase: ChildPhase): void {
  try {
    child = createChild();
  } catch (error) {
    // createChild only throws when the environment refuses to construct the worker at all, which
    // no amount of retrying will fix.
    enterUnrecoverable(`${reason}; respawn failed: ${describeErrorValue(error)}`, phase);
    previousChild.terminate();
    return;
  }
  previousChild.terminate();
}

function enterUnrecoverable(reason: string, phase: ChildPhase): void {
  childHealth = 'unrecoverable';
  unrecoverableReason = reason;
  clearBootTimer();
  console.error('[axon] sandbox query child is unrecoverable; no further respawns', {
    phase,
    reason,
    bootFailures: consecutiveBootFailures,
    runtimeCrashes: consecutiveRuntimeCrashes,
  });
  emitLog(
    { phase: 'instantiate' },
    'error',
    querySessionInvalidationMessage(`${reason} (session unrecoverable)`),
  );
}

function takeUnreportedSessionInvalidation(): QueryError | undefined {
  const error = unreportedSessionInvalidation;
  unreportedSessionInvalidation = undefined;
  return error;
}

// Returns the error that should reject new work, or undefined when the child can accept it.
function childUnavailableError(): QueryError | undefined {
  if (childHealth === 'unrecoverable') {
    return queryError(
      'execution_failed',
      querySessionInvalidationMessage(`${unrecoverableReason} (session unrecoverable)`),
    );
  }
  if (respawnTimer !== undefined) {
    return queryError(
      'fallback_required',
      'browser query child worker is restarting after a crash',
      'browser_runtime_constraint',
    );
  }
  return undefined;
}

function coordinatorRuntimeConfig(scope: CoordinatorConfiguredScope): CoordinatorRuntimeConfig {
  const configured = scope.__AXON_SANDBOX_QUERY_COORDINATOR_TEST_CONFIG__;
  return {
    deadlineMs: configuredPositiveInteger(
      configured?.deadlineMs,
      DEFAULT_PRIVATE_QUERY_DEADLINE_MS,
    ),
    watchdogMs: configuredPositiveInteger(
      configured?.watchdogMs,
      DEFAULT_PRIVATE_QUERY_WATCHDOG_MS,
    ),
    maxRequests: configuredPositiveInteger(configured?.maxRequests, MAX_COORDINATOR_REQUESTS),
    maxStagedBytes: configuredPositiveInteger(
      configured?.maxStagedBytes,
      MAX_COORDINATOR_STAGED_ARROW_IPC_BYTES,
    ),
    bootTimeoutMs: configuredPositiveInteger(
      configured?.bootTimeoutMs,
      DEFAULT_CHILD_BOOT_TIMEOUT_MS,
    ),
    maxBootFailures: configuredPositiveInteger(
      configured?.maxBootFailures,
      DEFAULT_MAX_CHILD_BOOT_FAILURES,
    ),
    maxRuntimeCrashes: configuredPositiveInteger(
      configured?.maxRuntimeCrashes,
      DEFAULT_MAX_CHILD_RUNTIME_CRASHES,
    ),
    ...(typeof configured?.crashOnCommandNumber === 'number'
      ? {
          crashOnCommandNumber: configuredPositiveInteger(configured.crashOnCommandNumber, 1),
        }
      : {}),
    ...(typeof configured?.firstChildUrl === 'string'
      ? { firstChildUrl: configured.firstChildUrl }
      : {}),
  };
}

function releaseActiveMemory(
  active: ActiveCoordinatorQuery,
  datafusionMemory?: BrowserWorkerDataFusionMemoryMetrics,
  externalMemory?: BrowserWorkerExternalMemoryMetrics,
): void {
  if (active.memoryReleased) return;
  memoryBudget.release(active.command.request_id);
  active.memoryReleased = true;
  const coordinator = memoryBudget.snapshot();
  postEvent({
    owned_memory_metrics: {
      context: active.context,
      coordinator: {
        limit_bytes: coordinator.limitBytes,
        reserved_bytes: coordinator.currentReservedBytes,
        staged_bytes: coordinator.currentStagedBytes,
        peak_reserved_bytes: coordinator.peakReservedBytes,
        peak_staged_bytes: coordinator.peakStagedBytes,
      },
      ...(datafusionMemory ? { datafusion: datafusionMemory } : {}),
      ...(externalMemory ? { external_memory: externalMemory } : {}),
    },
  });
}

function normalizePrivateDataFusionMemoryMetrics(
  metrics: PrivateDataFusionMemoryMetrics | undefined,
): BrowserWorkerDataFusionMemoryMetrics | undefined {
  if (!metrics) return undefined;
  return {
    limit_bytes: decimalNumber(metrics.limit_bytes),
    reserved_bytes: decimalNumber(metrics.reserved_bytes),
    peak_bytes: decimalNumber(metrics.peak_bytes),
  };
}

function normalizePrivateExternalMemoryMetrics(
  metrics: PrivateExternalMemoryMetrics | undefined,
): BrowserWorkerExternalMemoryMetrics | undefined {
  if (!metrics) return undefined;
  return {
    backend: 'opfs',
    storage_limit_bytes: decimalNumber(metrics.storage_limit_bytes),
    bytes_written: decimalNumber(metrics.bytes_written),
    bytes_read: decimalNumber(metrics.bytes_read),
    files_created: decimalNumber(metrics.files_created),
    peak_active_bytes: decimalNumber(metrics.peak_active_bytes),
    active_files: decimalNumber(metrics.active_files),
    merge_passes: decimalNumber(metrics.merge_passes),
    cleanup_count: decimalNumber(metrics.cleanup_count),
    abandoned_cleanup_count: decimalNumber(metrics.abandoned_cleanup_count),
    ...(metrics.working_set_limit_bytes === undefined
      ? {}
      : { working_set_limit_bytes: decimalNumber(metrics.working_set_limit_bytes) }),
    ...(metrics.peak_reservation_bytes === undefined
      ? {}
      : { peak_reservation_bytes: decimalNumber(metrics.peak_reservation_bytes) }),
    ...(metrics.error_reason === undefined ? {} : { error_reason: metrics.error_reason }),
  };
}

function configuredPositiveInteger(value: number | undefined, fallback: number): number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function postQueryError(
  requestId: string,
  context: BrowserWorkerEventContext,
  error: QueryError,
  status?: PrivateTerminalStatus,
): void {
  const normalized = redactQueryError(normalizeArrowOutputBudgetError(error));
  emitErrorEvents(context, normalized, status);
  postResponse({ error: { request_id: requestId, error: normalized } });
}

function postToChild(message: PrivateCoordinatorMessage, transfer: Transferable[] = []): void {
  child.postMessage(message, transfer);
  if (message.kind === 'command') {
    childReceivedCommands = true;
    coordinatorCommandCount += 1;
    if (runtimeConfig.crashOnCommandNumber === coordinatorCommandCount) {
      handleChildCrash('injected sandbox query child crash');
    }
  }
}

function normalizePreview(preview: SandboxWireResultPreview): BrowserWorkerResultPreview {
  return { ...preview, row_count: decimalNumber(preview.row_count) };
}

function emitProgress(context: BrowserWorkerEventContext, stage: BrowserWorkerProgressStage): void {
  postEvent({ progress: { context, stage } });
}

function emitLog(
  context: BrowserWorkerEventContext,
  level: BrowserWorkerLogLevel,
  message: string,
): void {
  postEvent({ log: { context, level, message } });
}

function emitRangeReadMetrics(
  context: BrowserWorkerEventContext,
  metrics: QueryMetricsSummary,
): void {
  postEvent({
    range_read_metrics: {
      context,
      bytes_fetched: metrics.bytes_fetched,
      files_touched: metrics.files_touched,
      files_skipped: metrics.files_skipped,
      prebootstrap_fail_open_count: metrics.prebootstrap_fail_open_count,
      prebootstrap_files_pruned: metrics.prebootstrap_files_pruned,
      footer_reads_avoided: metrics.footer_reads_avoided,
      prebootstrap_candidate_files: metrics.prebootstrap_candidate_files,
      row_groups_touched: metrics.row_groups_touched ?? 0,
      row_groups_skipped: metrics.row_groups_skipped ?? 0,
      footer_reads: metrics.footer_reads,
      bootstrap_footer_range_reads: metrics.bootstrap_footer_range_reads,
      scan_footer_range_reads: metrics.scan_footer_range_reads,
      scan_data_range_reads: metrics.scan_data_range_reads,
      duplicate_range_reads: metrics.duplicate_range_reads,
      coalesced_range_reads: metrics.coalesced_range_reads,
      coalesced_gap_bytes_fetched: metrics.coalesced_gap_bytes_fetched,
      scan_overfetch_bytes: metrics.scan_overfetch_bytes,
      footer_cache_hits: metrics.footer_cache_hits,
      footer_cache_misses: metrics.footer_cache_misses,
      footer_range_reads_avoided: metrics.footer_range_reads_avoided,
      footer_cache_degraded_identity_reads: metrics.footer_cache_degraded_identity_reads,
      identity_present_range_reads: metrics.identity_present_range_reads,
      identity_missing_range_reads: metrics.identity_missing_range_reads,
      range_cache_hits: metrics.range_cache_hits,
      range_cache_misses: metrics.range_cache_misses,
      range_cache_bytes_reused: metrics.range_cache_bytes_reused,
      range_cache_bytes_stored: metrics.range_cache_bytes_stored,
      range_cache_validation_misses: metrics.range_cache_validation_misses,
      range_cache_degraded_identity_reads: metrics.range_cache_degraded_identity_reads,
      range_readahead_requests: metrics.range_readahead_requests,
      range_readahead_bytes_fetched: metrics.range_readahead_bytes_fetched,
      range_readahead_bytes_used: metrics.range_readahead_bytes_used,
      range_readahead_wasted_bytes: metrics.range_readahead_wasted_bytes,
      descriptor_resolution_count: metrics.descriptor_resolution_count,
      delta_log_manifest_list_count: metrics.delta_log_manifest_list_count,
      delta_log_manifest_list_duration_ms: metrics.delta_log_manifest_list_duration_ms,
      snapshot_resolve_count: metrics.snapshot_resolve_count,
      snapshot_resolve_duration_ms: metrics.snapshot_resolve_duration_ms,
      descriptor_cache_hit: metrics.descriptor_cache_hit,
      session_reuse_count: metrics.session_reuse_count,
      opened_table_reuse_count: metrics.opened_table_reuse_count,
      identity_refresh_count: metrics.identity_refresh_count,
      access_envelope_refresh_count: metrics.access_envelope_refresh_count,
      rows_emitted: metrics.rows_emitted ?? 0,
      snapshot_bootstrap_duration_ms: metrics.snapshot_bootstrap_duration_ms,
      access_mode: metrics.access_mode,
      arrow_ipc_bytes: metrics.arrow_ipc_bytes,
      arrow_ipc_chunk_count: metrics.arrow_ipc_chunk_count,
      preview_rows: metrics.preview_rows,
      preview_string_bytes: metrics.preview_string_bytes,
      planning_duration_ms: metrics.planning_duration_ms,
      arrow_ipc_encode_duration_ms: metrics.arrow_ipc_encode_duration_ms,
      preview_duration_ms: metrics.preview_duration_ms,
      coordinator_peak_staged_bytes: metrics.coordinator_peak_staged_bytes,
      coordinator_staging_limit_bytes: metrics.coordinator_staging_limit_bytes,
      cursor_peak_pending_encoded_bytes: metrics.cursor_peak_pending_encoded_bytes,
      cursor_peak_transport_chunk_bytes: metrics.cursor_peak_transport_chunk_bytes,
    },
  });
}

function emitCacheMetrics(context: BrowserWorkerEventContext, metrics: SandboxCacheMetrics): void {
  postEvent({
    cache_metrics: {
      context,
      session_cached_bytes: decimalNumber(metrics.session_cached_bytes),
      session_table_count: decimalNumber(metrics.session_table_count),
      max_session_cached_bytes: decimalNumber(metrics.max_session_cached_bytes),
    },
  });
}

function emitFallback(context: BrowserWorkerEventContext, reason: FallbackReason): void {
  postEvent({ fallback: { context, reason } });
}

function emitErrorEvents(
  context: BrowserWorkerEventContext,
  error: QueryError,
  status?: PrivateTerminalStatus,
): void {
  if (error.fallback_reason) emitFallback(context, error.fallback_reason);
  emitLog(context, 'error', error.message);
  if (status === 'cancelled' || isBrowserDataFusionCancellation(error)) {
    postEvent({ cancellation: { context, error } });
    return;
  }
  postEvent({ terminal_error: { context, error } });
}

function postEvent(event: BrowserWorkerEventEnvelope): void {
  workerScope.postMessage(event);
}

function postResponse(
  response: WireBrowserWorkerResponseEnvelope,
  transfer: Transferable[] = [],
): void {
  workerScope.postMessage(response, transfer);
}

function commandContext(command: BrowserWorkerCommand): BrowserWorkerEventContext {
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

function commandRequestId(command: BrowserWorkerCommand): string {
  if ('register_arrow_ipc_table' in command) return command.register_arrow_ipc_table.request_id;
  if ('open_delta_table' in command) return command.open_delta_table.request_id;
  if ('open_parquet_dataset' in command) return command.open_parquet_dataset.request_id;
  if ('inspect_parquet' in command) return command.inspect_parquet.request_id;
  if ('sql' in command) return command.sql.request_id;
  if ('cancel' in command) return command.cancel.request_id;
  if ('open_table' in command) return command.open_table.request_id;
  return command.dispose.request_id;
}

function responseRequestId(
  envelope: WireBrowserWorkerResponseEnvelope | BrowserWorkerEventEnvelope,
): string | undefined {
  if ('opened' in envelope) return envelope.opened.request_id;
  if ('success' in envelope) return envelope.success.request_id;
  if ('parquet_inspection' in envelope) return envelope.parquet_inspection.request_id;
  if ('disposed' in envelope) return envelope.disposed.request_id;
  if ('error' in envelope) return envelope.error.request_id;
  return undefined;
}

function normalizeQueryError(error: unknown): QueryError {
  if (isQueryError(error)) return redactQueryError(error);
  if (error instanceof Error) return queryError('execution_failed', error.message);
  return queryError('execution_failed', String(error));
}

function normalizeArrowOutputBudgetError(error: QueryError): QueryError {
  if (!error.message.includes('max_output_ipc_bytes')) return error;
  return {
    ...error,
    message: redactUrlSecrets(
      `resource limit runtime_limits.max_arrow_ipc_bytes exceeded: ${error.message.replaceAll(
        'max_output_ipc_bytes',
        'max_arrow_ipc_bytes',
      )}`,
    ),
  };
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
  fallbackReason?: FallbackReason,
  resourceDetails?: QueryError['resource_details'],
): QueryError {
  return {
    code,
    message: redactUrlSecrets(message),
    target: 'browser_wasm',
    ...(fallbackReason ? { fallback_reason: fallbackReason } : {}),
    ...(resourceDetails ? { resource_details: resourceDetails } : {}),
  };
}

function decimalNumber(value: DecimalString | number): number {
  const parsed = typeof value === 'number' ? value : Number.parseInt(value, 10);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw queryError('execution_failed', 'child terminal decimal exceeded a safe integer');
  }
  return parsed;
}
