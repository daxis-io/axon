import { resolve_delta_snapshot_from_manifest } from './wasm/axon_web_wasm.js';

export async function resolveKernelSnapshot(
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
    const resolve = resolve_delta_snapshot_from_manifest as (
      manifest: string,
      tableUri: string,
      version?: number,
      cancellation?: Promise<void>,
    ) => Promise<string>;
    const result = signal
      ? await resolve(manifest, tableUri, version, cancellation)
      : await resolve(manifest, tableUri, version);
    if (JSON.parse(result).snapshot_reader === 'delta_kernel') {
      performance.clearMarks('axon.delta_kernel.snapshot');
      performance.mark('axon.delta_kernel.snapshot');
    }
    return result;
  } catch (error) {
    signal?.throwIfAborted();
    throw error;
  } finally {
    signal?.removeEventListener('abort', notify);
  }
}
