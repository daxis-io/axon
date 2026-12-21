type SnapshotResolver = (
  manifest: string,
  tableUri: string,
  version?: number,
  cancellation?: Promise<void>,
) => Promise<string>;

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
    }
    return result;
  } catch (error) {
    signal?.throwIfAborted();
    throw error;
  } finally {
    signal?.removeEventListener('abort', notify);
  }
}
