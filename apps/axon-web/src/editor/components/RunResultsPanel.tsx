import {
  canLoadMoreResultRows,
  sameQueryResultPageRun,
  type QueryResultPageRun,
} from '../../services/query-pagination.ts';
import type { CommitEntry, HistoryEntry } from '../../services/types.ts';
import {
  selectRunEvents,
  selectRunLoadingMoreRows,
  selectRunMetrics,
  selectRunPlan,
  selectRunResultData,
  selectRunResultPageRun,
  selectRunState,
  useAxonClientStore,
} from '../../state/hooks.ts';
import { sameQuerySource, type QueryTableSource } from '../../services/query-source.ts';
import { createDefaultRunState } from '../../state/slices/run.ts';
import { Results } from './Results.tsx';

const idle = createDefaultRunState();

type RunResultsPanelProps = {
  selectedSource: QueryTableSource | undefined;
  history: HistoryEntry[];
  serverFallbackEnabled: boolean;
  commits: CommitEntry[];
  snapshotPin: number | null;
  tableSnapshot: number | undefined;
  tableFileCount: number | undefined;
  tableUri: string | undefined;
  protocolVersion: { reader: number; writer: number; features: string[] } | undefined;
  activeResultPageRun: QueryResultPageRun | undefined;
  onLoadMoreRows: () => void;
};

export function RunResultsPanel({
  selectedSource,
  history,
  serverFallbackEnabled,
  commits,
  snapshotPin,
  tableSnapshot,
  tableFileCount,
  tableUri,
  protocolVersion,
  activeResultPageRun,
  onLoadMoreRows,
}: RunResultsPanelProps) {
  const runState = useAxonClientStore(selectRunState);
  const resultData = useAxonClientStore(selectRunResultData);
  const resultPageRun = useAxonClientStore(selectRunResultPageRun);
  const loadingMoreRows = useAxonClientStore(selectRunLoadingMoreRows);
  const metrics = useAxonClientStore(selectRunMetrics);
  const events = useAxonClientStore(selectRunEvents);
  const plan = useAxonClientStore(selectRunPlan);
  const previous = resultPageRun?.selection.source;
  const privateSelectionChanged =
    previous &&
    (previous.kind === 'brokered_delta' || selectedSource?.kind === 'brokered_delta') &&
    (!selectedSource || !sameQuerySource(previous, selectedSource));
  const visible = privateSelectionChanged
    ? idle
    : { runState, resultData, metrics, events, plan, loadingMoreRows };
  const canLoadMoreRows =
    !privateSelectionChanged &&
    canLoadMoreResultRows(resultData?.page) &&
    resultPageRun !== undefined &&
    activeResultPageRun !== undefined &&
    sameQueryResultPageRun(resultPageRun, activeResultPageRun);

  return (
    <Results
      {...visible}
      history={history}
      serverFallbackEnabled={serverFallbackEnabled}
      commits={commits}
      snapshotPin={snapshotPin}
      tableSnapshot={tableSnapshot}
      tableFileCount={tableFileCount}
      tableUri={tableUri}
      onLoadMoreRows={canLoadMoreRows ? onLoadMoreRows : undefined}
      protocolVersion={protocolVersion}
    />
  );
}
