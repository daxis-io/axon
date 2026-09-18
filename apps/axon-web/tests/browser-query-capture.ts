export type CapturedFrame = {
  worker: number;
  at_ms: number;
  message: Record<string, unknown>;
  ipc_base64?: string;
};

// Self-contained so Playwright can serialize this function into the page before app startup.
// This observes the application's Worker; it never replaces its constructor or runtime.
export function installQueryCapture(options: {
  captureIpc: boolean;
  maxBytes: number;
  maxEvents: number;
}) {
  for (const limit of [options.maxBytes, options.maxEvents]) {
    if (!Number.isSafeInteger(limit) || limit <= 0) throw new Error('invalid capture limit');
  }
  type Pending = Omit<CapturedFrame, 'ipc_base64'> & { bytes?: Uint8Array };
  const scope = window as typeof window & Record<string, unknown>;
  const legacy: unknown[] = [];
  let frames: Pending[] = [];
  let retainedBytes = 0;
  const errors = new Set<string>();
  const workers = new WeakMap<Worker, number>();
  const workerReferences: WeakRef<Worker>[] = [];
  let nextWorker = 0;
  let draining = false;
  const original = Worker.prototype.addEventListener;
  const capture = {
    retainedBytes: () => retainedBytes,
    async requestDrain(workerId: number, nonce: string) {
      const worker = workerReferences[workerId]?.deref();
      if (!worker || !/^[A-Za-z0-9_-]{1,64}$/.test(nonce)) throw new Error('invalid drain target');
      if (draining) throw new Error('probe already pending');
      draining = true;
      const channel = new MessageChannel();
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await new Promise<Record<string, unknown>>((resolve, reject) => {
          timer = setTimeout(() => reject(new Error('qualification drain timeout')), 6000);
          channel.port1.onmessage = (event) => {
            const reply = event.data;
            if (!reply || typeof reply !== 'object' || reply.nonce !== nonce)
              reject(new Error('invalid drain reply'));
            else resolve(reply);
          };
          channel.port1.onmessageerror = () =>
            reject(new Error('qualification drain message error'));
          worker.postMessage({ __axonQualificationProbe: 'drain', nonce }, [channel.port2]);
        });
      } finally {
        if (timer !== undefined) clearTimeout(timer);
        channel.port1.close();
        channel.port2.close();
        draining = false;
      }
    },
    take() {
      const pending = frames;
      frames = [];
      retainedBytes = 0;
      legacy.length = 0;
      try {
        return {
          frames: pending.map(({ bytes, ...frame }): CapturedFrame => {
            if (!bytes) return frame;
            // Export only after the measured query; bounded blocks avoid argument-stack overflow.
            let binary = '';
            for (let offset = 0; offset < bytes.length; offset += 32768) {
              binary += String.fromCharCode(...bytes.subarray(offset, offset + 32768));
            }
            return { ...frame, ipc_base64: btoa(binary) };
          }),
          errors: [...errors],
        };
      } finally {
        errors.clear();
        pending.length = 0;
      }
    },
  };
  Object.defineProperty(scope, '__axonQueryTerminalCapture', { value: legacy, configurable: true });
  Object.defineProperty(scope, '__axonQualificationCapture', {
    value: capture,
    configurable: true,
  });
  Object.defineProperty(Worker.prototype, 'addEventListener', {
    configurable: true,
    writable: true,
    value: function (
      this: Worker,
      type: string,
      listener: EventListenerOrEventListenerObject,
      listenerOptions?: boolean | AddEventListenerOptions,
    ) {
      if (type === 'message' && !workers.has(this)) {
        const worker = nextWorker++;
        workers.set(this, worker);
        if (options.captureIpc) {
          if (workerReferences.length < 128) workerReferences.push(new WeakRef(this));
          else errors.add('capture worker limit exceeded');
        }
        const observe = (value: unknown) => {
          const at_ms = performance.now();
          if (!value || typeof value !== 'object') return;
          let message = value as Record<string, unknown>;
          let bytes: Uint8Array | undefined;
          if (options.captureIpc) {
            const chunk = message.arrow_ipc_chunk as Record<string, unknown> | undefined;
            const success = message.success as Record<string, unknown> | undefined;
            const result = success?.result as Record<string, unknown> | undefined;
            const raw = chunk?.bytes ?? result?.bytes;
            if (raw !== undefined) {
              if (raw instanceof Uint8Array) bytes = raw;
              else if (raw instanceof ArrayBuffer) bytes = new Uint8Array(raw);
              else errors.add('unsupported captured IPC byte representation');
              if (chunk) {
                const metadata = { ...chunk };
                delete metadata.bytes;
                message = { ...message, arrow_ipc_chunk: metadata };
              } else if (success && result) {
                const metadata = { ...result };
                delete metadata.bytes;
                message = { ...message, success: { ...success, result: metadata } };
              }
            }
          }
          if ('success' in message || 'error' in message) {
            if (options.captureIpc && legacy.length >= options.maxEvents)
              errors.add('capture event limit exceeded');
            else legacy.push(message);
          }
          if (!options.captureIpc) return;
          if (frames.length >= options.maxEvents) {
            errors.add('capture event limit exceeded');
            return;
          }
          if (bytes && bytes.byteLength > options.maxBytes - retainedBytes) {
            errors.add('capture byte limit exceeded');
            return;
          }
          retainedBytes += bytes?.byteLength ?? 0;
          frames.push({ worker, at_ms, message, bytes });
        };
        original.call(this, 'message', (event) => observe((event as MessageEvent).data));
        if (options.captureIpc) {
          original.call(this, 'error', (event) =>
            observe({ worker_error: { message: (event as ErrorEvent).message } }),
          );
          original.call(this, 'messageerror', () =>
            observe({ worker_error: { message: 'message deserialization failed' } }),
          );
        }
      }
      original.call(this, type, listener, listenerOptions);
    },
  });
  return capture;
}
