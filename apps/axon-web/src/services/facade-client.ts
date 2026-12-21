import { assertFacadeMode } from './connector-features.ts';

export type FacadeIdentity = {
  tableId: string;
  fullName: string;
  tableRoot: string;
  expiresAtEpochMs: number;
};
export type FacadeResult = {
  provider: string;
  version: number;
  schema: { fields: Array<{ name: string; type: unknown; nullable: boolean }> };
  bytes: Uint8Array<ArrayBuffer>;
  bytesFetched: number;
  filesTouched: number;
  refreshes: number;
};
export type FacadeQuery = { sql: string; maxBytes: number };
export type FacadeOpen = {
  fullName: string;
  version: number;
  requestId: string;
  mode?: 'turntable_preview';
};

export async function authorizeFacade(input: FacadeOpen, signal: AbortSignal, deadline: number) {
  assertFacadeMode(input.mode);
  const remaining = Math.ceil(deadline - Date.now());
  if (remaining <= 0) throw new Error('Private Delta execution deadline expired.');
  const lifetime = AbortSignal.any([signal, AbortSignal.timeout(remaining)]);
  lifetime.throwIfAborted();
  const worker = new Worker(new URL('../brokered-delta-worker.ts', import.meta.url), {
    type: 'module',
  });
  let closed = false;
  const close = () => {
    if (closed) return;
    closed = true;
    lifetime.removeEventListener('abort', close);
    worker.terminate();
  };
  lifetime.addEventListener('abort', close, { once: true });
  async function exchange<T>(command: FacadeOpen | FacadeQuery, abort: AbortSignal): Promise<T> {
    abort.throwIfAborted();
    if (closed) throw new Error('Private Delta execution has closed.');
    let detach: (() => void) | undefined;
    try {
      return await new Promise<T>((resolve, reject) => {
        const cancel = () => reject(abort.reason);
        abort.addEventListener('abort', cancel, { once: true });
        detach = () => abort.removeEventListener('abort', cancel);
        worker.onerror = () => reject(new Error('Private Delta worker failed.'));
        worker.onmessageerror = () => reject(new Error('Invalid private Delta worker response.'));
        worker.onmessage = ({ data }) =>
          data.error ? reject(new Error(data.error)) : resolve(data);
        worker.postMessage(command);
      });
    } finally {
      detach?.();
    }
  }
  try {
    const identity = await exchange<FacadeIdentity>(input, lifetime);
    return {
      identity,
      version: input.version,
      requestId: input.requestId,
      close,
      async query(command: FacadeQuery, runSignal: AbortSignal) {
        try {
          return await exchange<FacadeResult>(command, AbortSignal.any([lifetime, runSignal]));
        } finally {
          close();
        }
      },
    };
  } catch (error) {
    close();
    throw error;
  }
}
