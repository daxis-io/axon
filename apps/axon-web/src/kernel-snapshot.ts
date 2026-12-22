type SnapshotResolver = (
  manifest: string,
  tableUri: string,
  version?: number,
  cancellation?: Promise<void>,
) => Promise<string>;

const SNAPSHOT_MARK = 'axon.delta_kernel.snapshot';

// Says only that it happened and when. The reason for a refusal stays with the thrown error.
function markSnapshot(state: 'started' | 'refused' | 'cancelled') {
  performance.clearMarks(`${SNAPSHOT_MARK}.${state}`);
  performance.mark(`${SNAPSHOT_MARK}.${state}`);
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
  markSnapshot('started');
  try {
    const result = signal
      ? await resolve(manifest, tableUri, version, cancellation)
      : await resolve(manifest, tableUri, version);
    const selected = JSON.parse(result);
    if (selected.snapshot_reader === 'delta_kernel') {
      performance.clearMarks(SNAPSHOT_MARK);
      performance.mark(SNAPSHOT_MARK, {
        detail: { snapshot_version: selected.snapshot_version, usage: selected.kernel_replay_usage },
      });
    }
    return result;
  } catch (error) {
    markSnapshot(signal?.aborted ? 'cancelled' : 'refused');
    signal?.throwIfAborted();
    throw error;
  } finally {
    signal?.removeEventListener('abort', notify);
  }
}
