import {
  useCallback,
  useEffect,
  lazy,
  useMemo,
  useRef,
  useSyncExternalStore,
  Suspense,
  type CSSProperties,
  type MouseEvent,
} from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  ExecutionRejectionReason,
  ExecutionTarget as ContractExecutionTarget,
} from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import { catalogQueryOptions, commitsQueryOptions } from '../query/catalog.ts';
import {
  appendHistoryEntry,
  historyQueryOptions,
  saveSavedQuery,
  savedQueriesQueryOptions,
} from '../query/local.ts';
import {
  CAPABILITY_ORDER,
  defaultCapabilityMatrix,
  overlayCapabilityReport,
} from '../services/capabilities.ts';
import { subscribeEngineStatus } from '../services/engine.ts';
import { CONNECTOR_FEATURES } from '../services/connector-features.ts';
import { sameCanonicalTableIdentity } from '../services/canonical-table-identity.ts';
import { hasLocalDeltaRuntime } from '../services/local-delta-session.ts';
import {
  browserQueryRequest,
  browserReadSnapshotVersion,
  canLoadMoreResultRows,
  queryResultPageRun,
  queryResultPageRunRequest,
  resolveNextResultPage,
  sameQueryResultPageRun,
  type QueryResultPageRun,
} from '../services/query-pagination.ts';
import {
  connectedTableLocationForRef,
  resolveQuerySourceSelection,
  type ActiveConnectedTableRef,
  type AvailableQuerySourceSelection,
} from '../services/query-source.ts';
import { SERVER_QUERY_FALLBACK_ENABLED } from '../services/server-fallback.ts';
import type { QueryEvent } from '../services/types.ts';
import {
  selectActiveConnectedTableRef,
  selectActiveSqlTab,
  selectAvailableConnectedCatalogs,
  selectConnectionActions,
  selectDefaultTarget,
  selectEngineActions,
  selectEngineStatus,
  selectFreshCatalogId,
  selectLayout,
  selectLayoutActions,
  selectRunActions,
  selectRunCapabilities,
  selectRunIsRunning,
  selectRunLoadingMoreRows,
  selectRunResultData,
  selectRunResultPageRun,
  selectRunState,
  selectTabActions,
  selectTabs,
  selectUi,
  selectUiActions,
  useAxonClientStore,
} from '../state/hooks.ts';
import { axonClientStore } from '../state/store.ts';
import { coerceDefaultTargetForAvailability } from '../state/slices/settings.ts';
import type { EngineActions } from '../state/slices/engine.ts';
import type { RunUiState } from '../state/slices/run.ts';
import type { SqlTab } from '../state/slices/tabs.ts';
import { CapabilityPopover } from './components/Capabilities.tsx';
import { Editor } from './components/Editor.tsx';
import { RunResultsPanel } from './components/RunResultsPanel.tsx';
import { SaveDialog } from './components/SaveDialog.tsx';
import { Sidebar } from './components/Sidebar.tsx';
import {
  connectionMutationPending,
  runConnectionMutationLifecycle,
  subscribeConnectionMutationPending,
} from './connect/connection-lifecycle.ts';
import {
  IconChevDownTiny,
  IconDatabase,
  IconFormat,
  IconHistory,
  IconPlay,
  IconPlus,
  IconRefresh,
  IconSave,
  IconSettings,
  IconStop,
  IconTable,
} from './components/icons.tsx';
import { ConnectedCatalogsPanel } from './connect/ConnectedCatalogs.tsx';
import { catalogTableSqlPath, savedQueryPath } from './catalog-navigation.ts';
import type { ConnectedCatalog, ConnectResult } from './connect/types.ts';
import { formatBytes, formatRows, prettifySql } from './lib/format.ts';
import { navigate } from './router.tsx';
import {
  activeEditorExecutionId,
  cancelActiveEditorExecution,
  claimActiveEditorExecution,
  displaceActiveEditorExecution,
  editorExecutionController,
  executionMayPublish,
  releaseActiveEditorExecution,
} from './execution-ownership.ts';

const ConnectModal = lazy(() =>
  import('./connect/ConnectModal.tsx').then((module) => ({ default: module.ConnectModal })),
);

const TARGET_OPTIONS = SERVER_QUERY_FALLBACK_ENABLED
  ? [
      { id: 'auto' as const, short: 'Auto', cls: 'auto' },
      { id: 'browser_wasm' as const, short: 'Browser', cls: 'browser' },
      { id: 'native' as const, short: 'Native', cls: 'native' },
    ]
  : [{ id: 'browser_wasm' as const, short: 'Browser', cls: 'browser' }];

const EDITOR_EXECUTION_TIMEOUT_MS = 120_000;

export function clearOwnedRunTimer(
  timerRef: { current: number | null },
  ownedTimer: number,
  clearTimer: (timer: number) => void = (timer) => window.clearInterval(timer),
): void {
  clearTimer(ownedTimer);
  if (timerRef.current === ownedTimer) timerRef.current = null;
}

export function sessionTableCountLabel(tableCount: number): string {
  return `${tableCount.toLocaleString()} ${tableCount === 1 ? 'table' : 'tables'}`;
}

function targetTitle(id: SqlTab['preferred']): string {
  if (!SERVER_QUERY_FALLBACK_ENABLED) {
    return 'Run in Browser (WASM)';
  }
  if (id === 'auto') {
    return 'Router picks browser_wasm when possible, native otherwise';
  }
  if (id === 'browser_wasm') {
    return 'Prefer browser (WASM) — falls back to native when needed';
  }
  return 'Run on native DataFusion runtime';
}

function contractExecutionTarget(target: SqlTab['preferred']): ContractExecutionTarget {
  return target === 'native'
    ? ContractExecutionTarget.NATIVE
    : ContractExecutionTarget.BROWSER_WASM;
}

export function subscribeAppEngineStatus(
  engineActions: Pick<EngineActions, 'setStatus'>,
  subscribe: typeof subscribeEngineStatus = subscribeEngineStatus,
): () => void {
  return subscribe(engineActions.setStatus);
}

export function executionMayUpdateUi(runState: RunUiState, executionId: string): boolean {
  return runState.status !== 'idle' && runState.executionId === executionId;
}

export function browserProviderRejectionReason(error: unknown): ExecutionRejectionReason {
  const reason =
    typeof error === 'object' && error !== null && 'rejectionReason' in error
      ? error.rejectionReason
      : undefined;
  switch (reason) {
    case ExecutionRejectionReason.INVALID_REQUEST:
    case ExecutionRejectionReason.UNSUPPORTED:
    case ExecutionRejectionReason.ACCESS_DENIED:
    case ExecutionRejectionReason.UNAVAILABLE:
      return reason;
    default:
      return ExecutionRejectionReason.UNAVAILABLE;
  }
}

function sameSelectedTable(
  left: AvailableQuerySourceSelection,
  right: AvailableQuerySourceSelection,
): boolean {
  return left.kind === right.kind && sameCanonicalTableIdentity(left.ref, right.ref);
}

function connectedTableForRef(
  catalogs: ConnectedCatalog[],
  ref?: ActiveConnectedTableRef,
): ConnectedCatalog['schemas'][number]['tables'][number] | undefined {
  if (!ref) return undefined;
  return connectedTableLocationForRef(catalogs, ref)?.table as
    | ConnectedCatalog['schemas'][number]['tables'][number]
    | undefined;
}

export function activeTableForEditorRender(
  routeTable: ActiveConnectedTableRef | undefined,
  storedTable: ActiveConnectedTableRef | undefined,
): ActiveConnectedTableRef | undefined {
  return routeTable ?? storedTable;
}

export function App({ routeTable }: { routeTable?: ActiveConnectedTableRef } = {}) {
  const { sidebarW, resultsH } = useAxonClientStore(selectLayout);
  const layoutActions = useAxonClientStore(selectLayoutActions);
  const configuredDefaultTarget = useAxonClientStore(selectDefaultTarget);
  const defaultTarget = coerceDefaultTargetForAvailability(
    configuredDefaultTarget,
    SERVER_QUERY_FALLBACK_ENABLED,
  );
  const availableConnectedCatalogs = useAxonClientStore(selectAvailableConnectedCatalogs);
  const storedActiveTableRef = useAxonClientStore(selectActiveConnectedTableRef);
  const activeTableRef = activeTableForEditorRender(routeTable, storedActiveTableRef);
  const freshCatalogId = useAxonClientStore(selectFreshCatalogId);
  const connectionActions = useAxonClientStore(selectConnectionActions);
  const tabsState = useAxonClientStore(selectTabs);
  const activeSqlTab = useAxonClientStore(selectActiveSqlTab);
  const tabActions = useAxonClientStore(selectTabActions);
  const engine = useAxonClientStore(selectEngineStatus);
  const engineActions = useAxonClientStore(selectEngineActions);
  const {
    saveOpen,
    capsOpen,
    toast,
    connectModalOpen,
    connectInitialStep,
    connectInitialSource,
    connectedPanelOpen,
  } = useAxonClientStore(selectUi);
  const uiActions = useAxonClientStore(selectUiActions);
  const tabs = tabsState.items;
  const activeTabId = tabsState.activeTabId;
  const active = activeSqlTab ?? tabs[0]!;
  const queryClient = useQueryClient();
  const subscribeToConnectionLifecycle = useCallback(
    (listener: () => void) => subscribeConnectionMutationPending(queryClient, listener),
    [queryClient],
  );
  const readConnectionLifecycle = useCallback(
    () => connectionMutationPending(queryClient),
    [queryClient],
  );
  const connectionLifecycleBusy = useSyncExternalStore(
    subscribeToConnectionLifecycle,
    readConnectionLifecycle,
    readConnectionLifecycle,
  );
  const querySelection = useMemo(
    () => resolveQuerySourceSelection(availableConnectedCatalogs, activeTableRef),
    [activeTableRef, availableConnectedCatalogs],
  );
  const { data: catalog } = useQuery({
    ...catalogQueryOptions(querySelection),
    enabled: !connectionLifecycleBusy && querySelection.kind !== 'unavailable',
  });
  const { data: commits = [] } = useQuery({
    ...commitsQueryOptions(querySelection),
    enabled: !connectionLifecycleBusy && querySelection.kind !== 'unavailable',
  });
  const { data: history = [] } = useQuery(historyQueryOptions());
  const { data: saved = [] } = useQuery(savedQueriesQueryOptions());
  const querySource = querySelection.kind === 'unavailable' ? undefined : querySelection.source;

  const brokered = querySource?.kind === 'brokered_delta';
  const snapshotPin = brokered ? querySource.snapshot : active.pin;
  const tableMeta = catalog?.tables[0];

  const runIsRunning = useAxonClientStore(selectRunIsRunning);
  const resultPageRun = selectRunResultPageRun(axonClientStore.getState());
  const runActions = useAxonClientStore(selectRunActions);

  const runTimer = useRef<number | null>(null);
  const activeConnectedTable = useMemo(
    () => connectedTableForRef(availableConnectedCatalogs, activeTableRef),
    [activeTableRef, availableConnectedCatalogs],
  );
  const localAccessNeedsReselect =
    querySource?.kind === 'local_delta' &&
    activeConnectedTable?.localPersistence === 'metadata_only_reselect' &&
    !hasLocalDeltaRuntime(querySource.localRegistryId);

  const activeResultPageRun = useMemo(() => {
    if (
      querySelection.kind === 'unavailable' ||
      !resultPageRun ||
      !sameSelectedTable(resultPageRun.selection, querySelection)
    ) {
      return undefined;
    }
    return queryResultPageRun(
      resultPageRun.table,
      browserQueryRequest({
        sql: active.sql,
        preferredTarget: contractExecutionTarget(active.preferred),
      }),
      querySelection,
      snapshotPin ?? undefined,
      resultPageRun.readSnapshotVersion,
    );
  }, [snapshotPin, active.preferred, active.sql, querySelection, resultPageRun]);
  const activeResultPageRunRef = useRef<QueryResultPageRun | undefined>(undefined);

  useEffect(() => {
    activeResultPageRunRef.current = activeResultPageRun;
  }, [activeResultPageRun]);

  const showToast = useCallback(
    (message: string, kind: 'ok' | 'warn' = 'ok') => {
      uiActions.showToast(message, kind);
      window.setTimeout(() => uiActions.clearToast(), 2400);
    },
    [uiActions],
  );

  const reselectLocalFolder = useCallback(() => {
    uiActions.closeConnectedPanel();
    uiActions.openConnectModal(2, 'local');
  }, [uiActions]);

  const handleConnected = useCallback(
    async (result: ConnectResult) => {
      const mutation = await runConnectionMutationLifecycle(
        queryClient,
        () => connectionActions.connect(result),
        { cancelActiveExecution: () => void displaceActiveEditorExecution() },
      );
      uiActions.closeConnectModal();
      window.setTimeout(() => connectionActions.clearFreshCatalogId(), 4500);
      showToast(
        `${mutation.replaced.length > 0 ? 'Updated' : 'Connected'} · ${
          mutation.catalogAlias ?? 'catalog'
        } · ${mutation.tableCount} tables`,
      );
    },
    [connectionActions, queryClient, showToast, uiActions],
  );

  const removeConnectedCatalog = useCallback(
    async (id: string) => {
      await runConnectionMutationLifecycle(queryClient, () => connectionActions.removeCatalog(id), {
        cancelActiveExecution: () => void displaceActiveEditorExecution(),
      });
    },
    [connectionActions, queryClient],
  );

  const navigateToConnectedTable = useCallback((ref: ActiveConnectedTableRef) => {
    navigate(catalogTableSqlPath(ref));
  }, []);

  // ─── Subscribe to engine status ─────────────────────────
  useEffect(() => {
    return subscribeAppEngineStatus(engineActions);
  }, [engineActions]);

  useEffect(() => () => void displaceActiveEditorExecution(), []);

  // ─── Tab editing ───────────────────────────────────────
  const updateActiveSql = useCallback(
    (sql: string) => {
      tabActions.updateActiveSql(sql);
    },
    [tabActions],
  );

  const insertAtCursor = useCallback(
    (text: string) => {
      tabActions.insertIntoActiveSql(text);
    },
    [tabActions],
  );

  const setActivePreferred = useCallback(
    (target: SqlTab['preferred']) => {
      tabActions.setActivePreferred(target);
    },
    [tabActions],
  );

  const togglePin = useCallback(() => {
    tabActions.toggleActivePin(tableMeta?.snapshot);
  }, [tabActions, tableMeta?.snapshot]);

  // ─── Run lifecycle ─────────────────────────────────────
  const runActive = useCallback(async () => {
    if (runIsRunning) return;
    if (connectionMutationPending(queryClient)) {
      showToast('Wait for catalog connection cleanup before running SQL.', 'warn');
      return;
    }
    const tab = active;
    if (querySelection.kind === 'unavailable') {
      showToast('Select a queryable table before running SQL.', 'warn');
      return;
    }
    const selectedSelection = querySelection;
    const selectedSource = selectedSelection.source;
    if (localAccessNeedsReselect) {
      runActions.clearForLocalAccessReselect();
      reselectLocalFolder();
      showToast('Reselect this local Delta folder to restore browser file access.', 'warn');
      return;
    }

    cancelActiveEditorExecution();
    const ctrl = new AbortController();
    const deadlineCtrl = new AbortController();
    const target = tab.preferred === 'native' ? 'native' : 'browser_wasm';
    const query = browserQueryRequest({
      sql: tab.sql,
      preferredTarget: contractExecutionTarget(tab.preferred),
    });
    const prepared = editorExecutionController.prepare({ timeoutMs: EDITOR_EXECUTION_TIMEOUT_MS });
    if (prepared.kind === 'rejected') {
      showToast('Execution history is full; wait for prior executions to expire.', 'warn');
      return;
    }

    const { execution } = prepared;
    const executionId = execution.executionId;
    claimActiveEditorExecution(executionId, (cancelledExecutionId) =>
      runActions.requestRunCancellation(cancelledExecutionId),
    );
    runActions.createRun(executionId, target);
    editorExecutionController.attachCancellation(executionId, () => ctrl.abort());
    const unsubscribe = editorExecutionController.subscribe(executionId, (delivery) => {
      if (delivery.kind === 'terminal') {
        if (delivery.state === 'failed' && delivery.reason === 'deadline') {
          deadlineCtrl.abort();
          runActions.finishRunError({
            status: 'failed',
            executionId,
            target,
            ms: EDITOR_EXECUTION_TIMEOUT_MS,
            message: 'Execution deadline exceeded.',
            code: 'deadline',
          });
          showToast('Execution deadline exceeded.', 'warn');
        }
        return;
      }
      const event = delivery.payload as QueryEvent;
      if (!executionMayPublish(executionId)) return;
      if (!SERVER_QUERY_FALLBACK_ENABLED && event.kind === 'fallback') return;
      runActions.appendRunEvent(executionId, event);
    });

    if (runTimer.current != null) window.clearInterval(runTimer.current);
    const startedAt = performance.now();
    const ownedTimer = window.setInterval(() => {
      runActions.updateRunElapsed(executionId, performance.now() - startedAt);
    }, 80);
    runTimer.current = ownedTimer;

    let admitted = false;
    try {
      const { resolveQueryExecuteInput, runQuery } = await import('../services/query.ts');
      const browserInput = await resolveQueryExecuteInput({
        selection: selectedSelection,
        query,
        snapshotVersion: snapshotPin ?? undefined,
        execution,
        signal: ctrl.signal,
      });
      const pageRun = queryResultPageRun(
        browserInput.table,
        query,
        selectedSelection,
        snapshotPin ?? undefined,
        browserReadSnapshotVersion(browserInput.request),
      );
      const admission = editorExecutionController.admit(browserInput.request);
      if (admission.admission.outcome.case !== 'accepted') {
        const rejection =
          admission.admission.outcome.case === 'rejected'
            ? admission.admission.outcome.value
            : {
                reason: ExecutionRejectionReason.INVALID_REQUEST,
                message: 'Execution admission returned no outcome.',
              };
        if (rejection.reason === ExecutionRejectionReason.CANCELLED) {
          runActions.finishRunCancelled({
            status: 'cancelled',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message: rejection.message,
          });
        } else if (rejection.reason === ExecutionRejectionReason.DEADLINE_EXPIRED) {
          runActions.finishRunError({
            status: 'failed',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message: 'Execution deadline exceeded.',
            code: 'deadline',
          });
        } else {
          runActions.rejectRun({
            status: 'rejected',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message: rejection.message,
            code: 'admission_rejected',
          });
        }
        showToast(rejection.message || 'Execution admission rejected.', 'warn');
        return;
      }
      if (!admission.admission.outcome.value.launch) {
        runActions.rejectRun({
          status: 'rejected',
          executionId,
          target,
          ms: Math.round(performance.now() - startedAt),
          message: 'Execution admission replay did not launch duplicate work.',
          code: 'admission_replay',
        });
        return;
      }
      admitted = true;
      runActions.startRun(executionId);
      const outcome = await runQuery(
        browserInput,
        (event) => editorExecutionController.publishFrame(executionId, event),
        selectedSource,
        ctrl.signal,
        deadlineCtrl.signal,
      );
      if (!executionMayPublish(executionId)) {
        const terminal = editorExecutionController.confirmCancelled(executionId, outcome);
        if (terminal.kind === 'transitioned') {
          runActions.finishRunCancelled({
            status: 'cancelled',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message: 'Query cancelled because its catalog connection changed.',
          });
        }
        return;
      }

      if (outcome.status === 'done') {
        const terminal = editorExecutionController.complete(executionId, outcome);
        if (terminal.kind !== 'transitioned') return;
        const fb = SERVER_QUERY_FALLBACK_ENABLED ? outcome.fallback_reason : undefined;
        const fallbackPretty =
          typeof fb === 'string'
            ? { code: fb, detail: 'rerouted to native runtime' }
            : fb && 'capability_gate' in fb
              ? {
                  code: 'capability_gate',
                  detail: `${fb.capability_gate.capability} required (${fb.capability_gate.required_state})`,
                }
              : null;
        runActions.finishRunSuccess({
          runState: {
            status: 'completed',
            executionId,
            target: outcome.executed_on,
            ms: outcome.elapsed_ms,
            rows: outcome.result.row_count,
            fallback: fallbackPretty,
          },
          resultData: outcome.result,
          resultPageRun: pageRun,
          metrics: outcome.metrics,
          plan: outcome.explain ? { tree: outcome.explain } : undefined,
          capabilities: overlayCapabilityReport(
            defaultCapabilityMatrix(),
            outcome.capabilities.capabilities,
            outcome.executed_on,
          ),
        });
        await appendHistoryEntry(queryClient, {
          ms: outcome.elapsed_ms,
          rows: outcome.result.row_count,
          status: 'ok',
          target: outcome.executed_on,
          fallback: SERVER_QUERY_FALLBACK_ENABLED
            ? typeof fb === 'string'
              ? fb
              : fb
                ? 'capability_gate'
                : null
            : null,
          sql: tab.sql,
        });
        if (!executionMayUpdateUi(selectRunState(axonClientStore.getState()), executionId)) return;
        showToast(
          `Query OK · ${outcome.result.row_count.toLocaleString()} rows · ${outcome.elapsed_ms} ms · ${
            outcome.executed_on === 'browser_wasm' ? 'browser' : 'native'
          }`,
        );
        const latestTab = axonClientStore.getState().tabs.items.find((item) => item.id === tab.id);
        if (latestTab?.kind === 'sql' && latestTab.sql === tab.sql) {
          tabActions.markActiveClean(tab.id);
        }
        return;
      }

      if (outcome.code === 'cancelled') {
        const terminal = editorExecutionController.confirmCancelled(executionId, outcome);
        if (terminal.kind === 'transitioned') {
          runActions.finishRunCancelled({
            status: 'cancelled',
            executionId,
            target: outcome.target ?? target,
            ms: outcome.elapsed_ms,
            message: outcome.message,
          });
          showToast('Query cancelled', 'warn');
        }
        return;
      }

      if (outcome.code === 'deadline') {
        editorExecutionController.fail(executionId, 'deadline', outcome);
        return;
      }

      const terminal = editorExecutionController.fail(
        executionId,
        outcome.code ?? 'query_error',
        outcome,
      );
      if (terminal.kind !== 'transitioned') return;
      runActions.finishRunError({
        status: 'failed',
        executionId,
        target: outcome.target ?? target,
        ms: outcome.elapsed_ms,
        message: outcome.message,
        code: outcome.code,
      });
      await appendHistoryEntry(queryClient, {
        ms: outcome.elapsed_ms,
        rows: 0,
        status: 'error',
        target: outcome.target ?? target,
        fallback:
          SERVER_QUERY_FALLBACK_ENABLED && outcome.fallback_reason
            ? typeof outcome.fallback_reason === 'string'
              ? outcome.fallback_reason
              : 'capability_gate'
            : null,
        sql: tab.sql,
      });
      if (!executionMayUpdateUi(selectRunState(axonClientStore.getState()), executionId)) return;
      showToast(outcome.message, 'warn');
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (!admitted) {
        const recordedReason =
          editorExecutionController.lifecycle.getSnapshot(executionId)?.rejectionReason;
        const reason = recordedReason ?? browserProviderRejectionReason(error);
        if (recordedReason === undefined) {
          editorExecutionController.reject(executionId, reason, message);
        }
        if (reason === ExecutionRejectionReason.CANCELLED) {
          runActions.finishRunCancelled({
            status: 'cancelled',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message: 'Query cancelled',
          });
        } else if (reason === ExecutionRejectionReason.DEADLINE_EXPIRED) {
          runActions.finishRunError({
            status: 'failed',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message: 'Execution deadline exceeded.',
            code: 'deadline',
          });
        } else {
          runActions.rejectRun({
            status: 'rejected',
            executionId,
            target,
            ms: Math.round(performance.now() - startedAt),
            message,
            code: 'resolution_rejected',
          });
        }
        showToast(message, 'warn');
        return;
      }
      const terminal = editorExecutionController.fail(executionId, 'adapter_error', error);
      if (terminal.kind === 'transitioned') {
        runActions.finishRunError({
          status: 'failed',
          executionId,
          target,
          ms: Math.round(performance.now() - startedAt),
          message,
          code: 'adapter_error',
        });
        showToast(message, 'warn');
      }
    } finally {
      clearOwnedRunTimer(runTimer, ownedTimer);
      unsubscribe();
      releaseActiveEditorExecution(
        executionId,
        selectedSource.kind === 'brokered_delta' ? ctrl : undefined,
      );
    }
  }, [
    active,
    snapshotPin,
    localAccessNeedsReselect,
    queryClient,
    querySelection,
    reselectLocalFolder,
    runIsRunning,
    runActions,
    showToast,
    tabActions,
  ]);

  const loadMoreRows = useCallback(async () => {
    if (connectionMutationPending(queryClient)) {
      showToast('Wait for catalog connection cleanup before loading more rows.', 'warn');
      return;
    }
    const runSnapshot = axonClientStore.getState();
    if (selectRunIsRunning(runSnapshot) || selectRunLoadingMoreRows(runSnapshot)) return;
    const currentResult = selectRunResultData(runSnapshot);
    const runForPage = selectRunResultPageRun(runSnapshot);
    const activeRun = activeResultPageRun;
    if (!currentResult || !runForPage || !activeRun) return;
    const page = currentResult.page;
    if (!canLoadMoreResultRows(page) || page?.next_offset == null) return;
    if (!sameQueryResultPageRun(runForPage, activeRun)) {
      showToast('Run the current query before loading more rows.', 'warn');
      return;
    }
    // Later pages must read the snapshot the loaded rows came from (see resolveNextResultPage).
    if (runForPage.readSnapshotVersion === undefined) {
      showToast('Run the query again before loading more rows.', 'warn');
      return;
    }

    const ctrl = new AbortController();
    const deadlineCtrl = new AbortController();
    const req = queryResultPageRunRequest(runForPage, {
      offset: page.next_offset,
      size: page.size,
    });
    const prepared = editorExecutionController.prepare({ timeoutMs: EDITOR_EXECUTION_TIMEOUT_MS });
    if (prepared.kind === 'rejected') {
      showToast('Execution history is full; wait for prior executions to expire.', 'warn');
      return;
    }
    const { execution } = prepared;
    const executionId = execution.executionId;
    claimActiveEditorExecution(executionId, (cancelledExecutionId) =>
      runActions.finishLoadMoreRows(cancelledExecutionId),
    );
    editorExecutionController.attachCancellation(executionId, () => ctrl.abort());
    runActions.startLoadMoreRows(executionId);
    const unsubscribe = editorExecutionController.subscribe(executionId, (delivery) => {
      if (delivery.kind === 'terminal') {
        if (delivery.state === 'failed' && delivery.reason === 'deadline') {
          deadlineCtrl.abort();
          runActions.finishLoadMoreRows(executionId);
          showToast('Result-page execution deadline exceeded.', 'warn');
        }
        return;
      }
      const event = delivery.payload as QueryEvent;
      if (!executionMayPublish(executionId)) return;
      if (!SERVER_QUERY_FALLBACK_ENABLED && event.kind === 'fallback') return;
      runActions.appendRunEvent(executionId, event);
    });

    let admitted = false;
    try {
      const { resolveQueryExecuteInput, runQuery } = await import('../services/query.ts');
      const browserInput = await resolveNextResultPage(runForPage, (snapshotVersion) =>
        resolveQueryExecuteInput({
          selection: runForPage.selection,
          table: runForPage.table,
          query: req,
          snapshotVersion,
          execution,
          signal: ctrl.signal,
        }),
      );
      const admission = editorExecutionController.admit(browserInput.request);
      if (
        admission.admission.outcome.case !== 'accepted' ||
        !admission.admission.outcome.value.launch
      ) {
        runActions.finishLoadMoreRows(executionId);
        const message =
          admission.admission.outcome.case === 'rejected'
            ? admission.admission.outcome.value.message
            : 'Result-page execution replay did not launch duplicate work.';
        showToast(message, 'warn');
        return;
      }
      admitted = true;
      const outcome = await runQuery(
        browserInput,
        (event) => editorExecutionController.publishFrame(executionId, event),
        runForPage.selection.source,
        ctrl.signal,
        deadlineCtrl.signal,
      );
      if (!executionMayPublish(executionId)) {
        editorExecutionController.confirmCancelled(executionId, outcome);
        runActions.finishLoadMoreRows(executionId);
        return;
      }

      if (outcome.status === 'done') {
        const terminal = editorExecutionController.complete(executionId, outcome);
        if (terminal.kind !== 'transitioned') return;
        const latestResultRun = selectRunResultPageRun(axonClientStore.getState());
        const latestActiveRun = activeResultPageRunRef.current;
        if (
          !latestResultRun ||
          !latestActiveRun ||
          !sameQueryResultPageRun(latestResultRun, runForPage) ||
          !sameQueryResultPageRun(latestActiveRun, runForPage)
        ) {
          runActions.finishLoadMoreRows(executionId);
          showToast('Result batch discarded because the query changed.', 'warn');
          return;
        }

        const update = runActions.finishLoadMoreRowsSuccess({
          executionId,
          runForPage,
          activeRun: latestActiveRun,
          resultData: outcome.result,
          metrics: outcome.metrics,
          plan: outcome.explain ? { tree: outcome.explain } : undefined,
          elapsedMs: outcome.elapsed_ms,
        });
        if (update.discarded) {
          showToast('Result batch discarded because the query changed.', 'warn');
          return;
        }
        showToast(`Loaded ${outcome.result.rows.length.toLocaleString()} more rows`);
        return;
      }

      const terminal =
        outcome.code === 'cancelled'
          ? editorExecutionController.confirmCancelled(executionId, outcome)
          : editorExecutionController.fail(executionId, outcome.code ?? 'query_error', outcome);
      if (terminal.kind === 'transitioned') {
        runActions.finishLoadMoreRows(executionId);
        showToast(outcome.message, 'warn');
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (!admitted) {
        const recordedReason =
          editorExecutionController.lifecycle.getSnapshot(executionId)?.rejectionReason;
        const reason = recordedReason ?? browserProviderRejectionReason(error);
        if (recordedReason === undefined) {
          editorExecutionController.reject(executionId, reason, message);
        }
        runActions.finishLoadMoreRows(executionId);
        showToast(
          reason === ExecutionRejectionReason.CANCELLED ? 'Query cancelled' : message,
          'warn',
        );
        return;
      }
      const terminal = editorExecutionController.fail(executionId, 'adapter_error', error);
      if (terminal.kind === 'transitioned') {
        runActions.finishLoadMoreRows(executionId);
        showToast(message, 'warn');
      }
    } finally {
      unsubscribe();
      releaseActiveEditorExecution(
        executionId,
        runForPage.selection.source.kind === 'brokered_delta' ? ctrl : undefined,
      );
    }
  }, [activeResultPageRun, queryClient, runActions, showToast]);

  const cancelRun = useCallback(() => {
    if (!activeEditorExecutionId()) return;
    cancelActiveEditorExecution();
    if (runTimer.current != null) clearOwnedRunTimer(runTimer, runTimer.current);
    showToast('Cancellation requested', 'warn');
  }, [showToast]);

  const formatSql = useCallback(() => {
    tabActions.formatActiveSql(prettifySql);
    showToast('Formatted');
  }, [showToast, tabActions]);

  const addTab = useCallback(() => {
    tabActions.addSqlTab(defaultTarget);
  }, [defaultTarget, tabActions]);

  const closeTab = useCallback(
    (id: string, e: MouseEvent) => {
      e.stopPropagation();
      tabActions.closeTab(id);
    },
    [tabActions],
  );

  // ─── Resize handles ────────────────────────────────────
  const startResizeSidebar = useCallback(
    (e: MouseEvent) => {
      e.preventDefault();
      const sx = e.clientX;
      const sw = sidebarW;
      const move = (ev: globalThis.MouseEvent) => layoutActions.setSidebarW(sw + ev.clientX - sx);
      const up = () => {
        window.removeEventListener('mousemove', move);
        window.removeEventListener('mouseup', up);
      };
      window.addEventListener('mousemove', move);
      window.addEventListener('mouseup', up);
    },
    [layoutActions, sidebarW],
  );

  const startResizeResults = useCallback(
    (e: MouseEvent) => {
      e.preventDefault();
      const sy = e.clientY;
      const sh = resultsH;
      const move = (ev: globalThis.MouseEvent) =>
        layoutActions.setResultsH(sh - (ev.clientY - sy), { viewportHeight: window.innerHeight });
      const up = () => {
        window.removeEventListener('mousemove', move);
        window.removeEventListener('mouseup', up);
      };
      window.addEventListener('mousemove', move);
      window.addEventListener('mouseup', up);
    },
    [layoutActions, resultsH],
  );

  // ─── Save handlers ─────────────────────────────────────
  const onSaveConfirm = useCallback(
    (name: string) => {
      const tab = active;
      const target = tab.preferred === 'native' ? 'native' : 'browser_wasm';
      void saveSavedQuery(queryClient, { name, sql: tab.sql, target }).then((entry) => {
        uiActions.closeSaveDialog();
        tabActions.markActiveSaved(`${entry.name}.sql`, tab.id, entry.id);
        showToast(`Saved · ${entry.name}`);
      });
    },
    [active, queryClient, showToast, tabActions, uiActions],
  );

  // ─── Keyboard shortcuts ────────────────────────────────
  useEffect(() => {
    const h = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key === 's') {
        e.preventDefault();
        uiActions.openSaveDialog();
      }
    };
    window.addEventListener('keydown', h);
    return () => window.removeEventListener('keydown', h);
  }, [uiActions]);

  const supportedCount = CAPABILITY_ORDER.length;
  const capMatrix = selectRunCapabilities(axonClientStore.getState(), querySelection);

  return (
    <div
      className="shell"
      style={
        {
          ['--sidebar-w' as string]: sidebarW + 'px',
          ['--results-h' as string]: resultsH + 'px',
        } as CSSProperties
      }
    >
      <header className="topbar">
        <div className="brand">
          <div className="brand-mark">A</div>
          <div className="brand-name">
            axon <span>· query</span>
          </div>
        </div>

        <button
          className="conn-pill"
          title={
            availableConnectedCatalogs.length
              ? `${availableConnectedCatalogs.length} connected catalog(s) · click to manage`
              : 'Switch catalog'
          }
          onClick={() => availableConnectedCatalogs.length > 0 && uiActions.openConnectedPanel()}
        >
          <span className="conn-dot" />
          <span className="conn-name">
            {querySelection.kind === 'unavailable' ? (
              <>
                Select table <span className="sep">/</span>{' '}
                <span className="db">{querySelection.reason}</span>
              </>
            ) : (
              <>
                {querySelection.source.catalogName} <span className="sep">/</span>{' '}
                <span className="db">
                  {catalog?.region ?? querySelection.source.region} · delta
                </span>
              </>
            )}
          </span>
          {availableConnectedCatalogs.length > 0 && (
            <span className="cat-count" title="Connected catalogs">
              +{availableConnectedCatalogs.length}
            </span>
          )}
          <IconChevDownTiny size={9} className="chev" />
        </button>

        <button
          className="btn ghost"
          onClick={() => uiActions.openConnectModal(1)}
          title="Connect a Delta source (local file, object storage, Unity Catalog, or Delta Sharing)"
        >
          <IconPlus size={11} /> Connect
        </button>

        <div className="topbar-spacer" />

        <button
          className="engine-chip"
          data-cap-trigger
          onClick={uiActions.toggleCapabilityPopover}
          title="Engine capabilities"
        >
          <span className="dot" />
          <span className="label">Capabilities</span>
          <span className="v">{supportedCount}</span>
          <IconChevDownTiny size={9} />
        </button>

        <div className="target-seg" role="group" aria-label="Execution target">
          {TARGET_OPTIONS.map((opt) => (
            <button
              key={opt.id}
              className={(active.preferred === opt.id ? 'active ' : '') + opt.cls}
              onClick={() => setActivePreferred(opt.id)}
              title={targetTitle(opt.id)}
            >
              <span className="ico-dot" />
              {opt.short}
            </button>
          ))}
        </div>

        <span className="tb-divider" />

        <div className="tb-actions">
          <button className="btn ghost" onClick={formatSql} title="Format (⌘⇧F)">
            <IconFormat size={13} /> Format
          </button>
          <button
            className="btn ghost icon"
            title="Settings"
            aria-label="Open settings"
            onClick={() => navigate('/settings')}
          >
            <IconSettings size={13} />
          </button>
          <button className="btn ghost icon" title="Save (⌘S)" onClick={uiActions.openSaveDialog}>
            <IconSave size={13} />
          </button>
        </div>

        <span className="tb-divider" />

        <div className="run-group">
          {runIsRunning ? (
            <button
              className="btn primary"
              onClick={cancelRun}
              style={{ background: 'var(--danger)', borderColor: 'var(--danger)' }}
            >
              <IconStop size={11} /> Cancel
              <span className="kbd">esc</span>
            </button>
          ) : (
            <>
              <button
                className="btn primary"
                onClick={runActive}
                disabled={connectionLifecycleBusy || querySelection.kind === 'unavailable'}
                title={
                  connectionLifecycleBusy
                    ? 'Wait for catalog connection cleanup before running SQL'
                    : querySelection.kind === 'unavailable'
                      ? 'Select a queryable table before running SQL'
                      : 'Run query'
                }
              >
                <IconPlay size={11} /> Run
                <span className="kbd">⌘</span>
                <span className="kbd">⏎</span>
              </button>
              <button className="btn primary" title="Run options">
                <IconChevDownTiny size={9} />
              </button>
            </>
          )}
        </div>

        {capsOpen && (
          <CapabilityPopover
            matrix={capMatrix}
            serverFallbackEnabled={SERVER_QUERY_FALLBACK_ENABLED}
            onClose={uiActions.closeCapabilityPopover}
            anchorRight={300}
            anchorTop={50}
          />
        )}
      </header>

      <div className="main">
        <Sidebar
          catalog={catalog}
          sourceUnavailable={querySelection.kind === 'unavailable'}
          connectedCatalogs={availableConnectedCatalogs}
          activeTable={activeTableRef}
          saved={saved}
          history={history}
          serverFallbackEnabled={SERVER_QUERY_FALLBACK_ENABLED}
          width={sidebarW}
          onInsert={insertAtCursor}
          onResize={startResizeSidebar}
          onPickConnectedTable={navigateToConnectedTable}
          onOpenSavedQuery={(query) => navigate(savedQueryPath(query.id))}
        />

        <div className="workspace">
          <div className="tabbar">
            {tabs.map((tb) => (
              <div
                key={tb.id}
                className={
                  'qtab ' + (tb.id === activeTabId ? 'active ' : '') + (tb.dirty ? 'dirty ' : '')
                }
                onClick={() => tabActions.selectTab(tb.id)}
              >
                <span className="name">{tb.title}</span>
                <span
                  className="x"
                  onClick={(e) => closeTab(tb.id, e)}
                  title={tb.dirty ? 'Close (unsaved changes)' : 'Close'}
                >
                  <span className="x-dot" aria-hidden="true" />
                  <span className="x-close" aria-hidden="true">
                    ×
                  </span>
                </span>
              </div>
            ))}
            <div className="new-tab" onClick={addTab} title="New query (⌘T)">
              +
            </div>
            <div className="spacer" />
          </div>

          <div className="queryref-bar">
            <span className="lbl">From</span>
            <span className="qref" title={tableMeta?.uri}>
              <IconTable size={11} />
              {tableMeta?.name ?? '—'}
              <span className="v">v{tableMeta?.snapshot ?? '—'}</span>
            </span>
            {localAccessNeedsReselect && (
              <button
                className="btn ghost qref-action warn"
                onClick={reselectLocalFolder}
                title="Reselect this local Delta folder to restore browser file access"
              >
                <IconRefresh size={11} /> Reselect folder
              </button>
            )}
            <button
              className={'snap-pill ' + (snapshotPin != null ? 'pinned' : '')}
              disabled={brokered}
              onClick={togglePin}
              title={
                brokered
                  ? 'Version selected at Connect'
                  : active.pin != null
                    ? 'Unpin snapshot'
                    : 'Pin snapshot version (time travel)'
              }
            >
              <IconHistory size={10} />
              {snapshotPin != null ? (
                <>
                  pinned <span className="v">v{snapshotPin}</span>
                </>
              ) : (
                'latest'
              )}
            </button>
            <span className="qref-sep" />
            {tableMeta?.partition_columns.length ? (
              <span className="qref-info">
                partitions:{' '}
                <span className="qref-info-val">
                  {tableMeta.partition_columns.map((p) => p.name).join(', ')}
                </span>
              </span>
            ) : brokered ? null : (
              <span className="qref-info muted">unpartitioned</span>
            )}
            {tableMeta && !brokered && (
              <span className="qref-stats">
                {formatBytes(tableMeta.size_bytes)} · {formatRows(tableMeta.row_count)} rows ·{' '}
                {tableMeta.file_count} files
              </span>
            )}
          </div>

          <div className="split">
            <Editor
              value={active.sql}
              catalog={catalog}
              running={runIsRunning}
              onChange={updateActiveSql}
              onRun={runActive}
              onFormat={formatSql}
            />
            <div className="split-resizer" onMouseDown={startResizeResults} />
            <RunResultsPanel
              history={history}
              serverFallbackEnabled={SERVER_QUERY_FALLBACK_ENABLED}
              commits={commits}
              snapshotPin={snapshotPin}
              tableSnapshot={tableMeta?.snapshot}
              tableFileCount={tableMeta?.file_count}
              tableUri={tableMeta?.uri}
              selectedSource={querySource}
              activeResultPageRun={activeResultPageRun}
              onLoadMoreRows={loadMoreRows}
              protocolVersion={
                tableMeta
                  ? {
                      reader: tableMeta.protocol.minReaderVersion,
                      writer: tableMeta.protocol.minWriterVersion,
                      features: tableMeta.protocol.features,
                    }
                  : undefined
              }
            />
          </div>
        </div>
      </div>

      <footer className="statusbar">
        <span className="grp">
          <span className="dot" />
          <span>{catalog ? 'Connected' : 'Connecting'}</span>
        </span>
        <span className="sep" />
        <span className="grp">
          <IconDatabase size={11} />
          <span className="mono">{catalog?.storage ?? '—'}</span>
        </span>
        <span className="sep" />
        <span className="grp">
          <span>WASM</span>
          <span className="mono">{engine?.bundle_tier ?? '—'}</span>
        </span>
        {engine && engine.cold_start_ms > 0 && (
          <>
            <span className="sep" />
            <span className="grp">
              <span>Cold start</span>
              <span className="mono">{engine.cold_start_ms} ms</span>
            </span>
          </>
        )}
        {engine && engine.cache.opfs_budget_mb > 0 && (
          <>
            <span className="sep" />
            <span className="grp" title="Retained browser query session tables">
              <span>Session</span>
              <span className="mono">{sessionTableCountLabel(engine.cache.extents)}</span>
            </span>
          </>
        )}
        <span className="spacer" />
        <span className="grp">
          <span className="mono">{engine?.proto ?? '—'}</span>
        </span>
        <span className="sep" />
        <span className="grp">
          <span>Ln {active.sql.split('\n').length}, Col 1</span>
        </span>
        <span className="sep" />
        <span className="grp">
          <span>SQL</span>
        </span>
      </footer>

      <div className={'toast ' + (toast ? 'show' : '')}>
        <span
          className="dot"
          style={{
            background: toast?.kind === 'warn' ? 'var(--warning)' : 'var(--success)',
          }}
        />
        <span>{toast?.message ?? ''}</span>
      </div>

      {saveOpen && (
        <SaveDialog
          initialName={active.title.replace(/\.sql$/, '')}
          onCancel={uiActions.closeSaveDialog}
          onSave={onSaveConfirm}
        />
      )}

      {connectModalOpen && (
        <Suspense fallback={null}>
          <ConnectModal
            initialStep={connectInitialStep}
            initialSource={connectInitialSource}
            serverFallbackEnabled={SERVER_QUERY_FALLBACK_ENABLED}
            connectorFeatures={CONNECTOR_FEATURES}
            onClose={uiActions.closeConnectModal}
            onConnect={handleConnected}
          />
        </Suspense>
      )}

      {connectedPanelOpen && (
        <ConnectedCatalogsPanel
          catalogs={availableConnectedCatalogs}
          activeTable={activeTableRef}
          freshId={freshCatalogId}
          onActivate={navigateToConnectedTable}
          onAdd={() => {
            uiActions.closeConnectedPanel();
            uiActions.openConnectModal(1);
          }}
          onRemove={removeConnectedCatalog}
          onClose={uiActions.closeConnectedPanel}
        />
      )}
    </div>
  );
}
