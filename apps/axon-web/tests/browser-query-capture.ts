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
  let nextWorker = 0;
  const original = Worker.prototype.addEventListener;
  const capture = {
    retainedBytes: () => retainedBytes,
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
