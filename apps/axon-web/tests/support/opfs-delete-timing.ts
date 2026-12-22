// Loaded only by the opt-in Chromium corpus route, inside the query child worker.
export const EVENT_CAP = 512;

type Target = { scope: number; file: number };
type Operation = 'writer_file' | 'access_open' | 'file_delete' | 'scope_delete' | 'close';
type Outcome = 'issued' | 'fulfilled' | 'rejected' | 'returned' | 'threw';
type Event = {
  seq: number;
  ms: number;
  kind: Operation | 'delete_file_timeout_reported' | 'delete_scope_timeout_reported';
  outcome?: Outcome;
  op?: number;
  scope?: number;
  file?: number;
};

export type OpfsTimingSnapshot = {
  events: Event[];
  droppedEvents: number;
  untrackedScopes: number;
};

export function installOpfsDeleteTiming() {
  const events: Event[] = [];
  const scopes = new Map<string, number>();
  const excludedScopes = new WeakSet<FileSystemDirectoryHandle>();
  const files = new WeakMap<FileSystemFileHandle, Target>();
  const handles = new WeakMap<FileSystemSyncAccessHandle, Target>();
  let seq = 0;
  let op = 0;
  let untrackedScopes = 0;

  function record(event: Omit<Event, 'seq' | 'ms'>) {
    events[seq % EVENT_CAP] = { ...event, seq: ++seq, ms: performance.now() };
  }

  function observe<T>(
    kind: Operation,
    target: Target,
    invoke: () => Promise<T>,
    opened?: (value: T) => void,
  ) {
    const id = ++op;
    record({ ...target, kind, op: id, outcome: 'issued' });
    try {
      const original = invoke();
      void original.then(
        (value) => {
          opened?.(value);
          record({ ...target, kind, op: id, outcome: 'fulfilled' });
        },
        () => record({ ...target, kind, op: id, outcome: 'rejected' }),
      );
      return original;
    } catch (error) {
      record({ ...target, kind, op: id, outcome: 'threw' });
      throw error;
    }
  }

  const directory = FileSystemDirectoryHandle.prototype;
  const getFile = directory.getFileHandle;
  directory.getFileHandle = function (name, options) {
    const match = /^(?:lease|spill-([0-9a-f]{1,8}))$/.exec(name);
    const namespace = this.name;
    if (!match || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(namespace)) {
      return getFile.call(this, name, options);
    }
    let scope = scopes.get(namespace);
    if (scope === undefined) {
      if (scopes.size >= 16) {
        if (!excludedScopes.has(this)) {
          excludedScopes.add(this);
          untrackedScopes += 1;
        }
        return getFile.call(this, name, options);
      }
      scope = scopes.size + 1;
      scopes.set(namespace, scope);
    }
    const target = { scope, file: match[1] ? Number.parseInt(match[1], 16) : 0 };
    const invoke = () => getFile.call(this, name, options);
    if (target.file && options?.create) {
      return observe('writer_file', target, invoke, (file) => files.set(file, target));
    }
    const original = invoke();
    void original.then(
      (file) => files.set(file, target),
      () => undefined,
    );
    return original;
  };

  const file = FileSystemFileHandle.prototype;
  const open = file.createSyncAccessHandle;
  file.createSyncAccessHandle = function (...args: Parameters<typeof open>) {
    const target = files.get(this);
    if (!target) return open.apply(this, args);
    return observe(
      'access_open',
      target,
      () => open.apply(this, args),
      (handle) => handles.set(handle, target),
    );
  };

  const access = FileSystemSyncAccessHandle.prototype;
  const close = access.close;
  access.close = function () {
    const target = handles.get(this);
    if (!target) return close.call(this);
    const id = ++op;
    try {
      const result = close.call(this);
      record({ ...target, kind: 'close', op: id, outcome: 'returned' });
      return result;
    } catch (error) {
      record({ ...target, kind: 'close', op: id, outcome: 'threw' });
      throw error;
    }
  };

  const remove = directory.removeEntry;
  directory.removeEntry = function (name, options) {
    const spillFile = /^spill-([0-9a-f]{1,8})$/.exec(name);
    const parent = this.name === 'v1' && options?.recursive === true;
    const scope = scopes.get(parent ? name : this.name);
    if (scope === undefined || (!parent && !spillFile)) return remove.call(this, name, options);
    return observe(
      parent ? 'scope_delete' : 'file_delete',
      { scope, file: spillFile ? Number.parseInt(spillFile[1], 16) : 0 },
      () => remove.call(this, name, options),
    );
  };

  // The worker warning exposes the operation and TimeoutError, without a native request ID.
  const warn = console.warn;
  console.warn = function (...args: unknown[]) {
    const [message, detail] = args as [unknown, { operation?: string; error_name?: string }?];
    if (message === '[axon] OPFS spill operation failed' && detail?.error_name === 'TimeoutError') {
      if (detail.operation === 'delete_file') record({ kind: 'delete_file_timeout_reported' });
      if (detail.operation === 'delete_scope') record({ kind: 'delete_scope_timeout_reported' });
    }
    warn.apply(this, args);
  };

  return (): OpfsTimingSnapshot => {
    const droppedEvents = Math.max(seq - EVENT_CAP, 0);
    const start = droppedEvents % EVENT_CAP;
    return {
      events: [...events.slice(start), ...events.slice(0, start)],
      droppedEvents,
      untrackedScopes,
    };
  };
}
