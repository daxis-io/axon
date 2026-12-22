type SnapshotResolver = (
  manifest: string,
  tableUri: string,
  version?: number,
  cancellation?: Promise<void>,
) => Promise<string>;

// Numbers each opening of a local folder, so that its Kernel work can be told apart from a query's.
// The number means nothing outside this page. The signal that the open already owns carries it.
const FOLDER_OPEN_MARK = 'axon.local_delta.folder_open';
const folderOpens = new WeakMap<AbortSignal, number>();
let folderOpenCount = 0;

export function markFolderOpen(signal: AbortSignal): void {
  folderOpens.set(signal, ++folderOpenCount);
  markFolder(signal, '');
}

// Does nothing for a signal that is not a folder's. Marks say what happened and when, never why.
function markFolder(
  signal: AbortSignal | undefined,
  step: '' | '.kernel_started' | '.kernel_completed' | '.kernel_refused' | '.kernel_cancelled',
): void {
  const open = signal && folderOpens.get(signal);
  if (open === undefined) return;
  performance.clearMarks(FOLDER_OPEN_MARK + step);
  performance.mark(FOLDER_OPEN_MARK + step, { detail: { open } });
}

export async function resolveKernelSnapshot(
  resolve: SnapshotResolver,
  manifest: string,
  tableUri: string,
  version?: number,
  signal?: AbortSignal,
): Promise<string> {
  signal?.throwIfAborted();
  let notify = () => {};
  const cancellation = new Promise<void>((resolve) => {
    notify = () => resolve();
  });
  signal?.addEventListener('abort', notify, { once: true });
  markFolder(signal, '.kernel_started');
  try {
    const result = signal
      ? await resolve(manifest, tableUri, version, cancellation)
      : await resolve(manifest, tableUri, version);
    const selected = JSON.parse(result);
    if (selected.snapshot_reader === 'delta_kernel') {
      performance.clearMarks('axon.delta_kernel.snapshot');
      performance.mark('axon.delta_kernel.snapshot', {
        detail: { snapshot_version: selected.snapshot_version, usage: selected.kernel_replay_usage },
      });
      markFolder(signal, '.kernel_completed');
    }
    return result;
  } catch (error) {
    markFolder(signal, signal?.aborted ? '.kernel_cancelled' : '.kernel_refused');
    signal?.throwIfAborted();
    throw error;
  } finally {
    signal?.removeEventListener('abort', notify);
  }
}
