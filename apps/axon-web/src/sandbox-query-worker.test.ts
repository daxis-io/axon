import { afterEach, describe, expect, it, vi } from 'vitest';
import { createAxonBrowserClient, type QueryError } from './axon-browser-sdk.ts';
import { isQuerySessionInvalidation } from './services/query-session-invalidation.ts';

type Listener = (event: unknown) => void;
type CoordinatorPageMessage = {
  error?: { request_id: string; error: QueryError };
  log?: { message: string };
};

// Stands in for the private child worker. The coordinator only talks to it through the Worker
// interface, so a scripted child exercises the real coordinator recycle path.
class FakeChild {
  static all: FakeChild[] = [];
  readonly inbox: Array<{ kind: string; command?: Record<string, { request_id: string }> }> = [];
  readonly listeners = new Map<string, Listener[]>();
  terminated = false;

  constructor() {
    FakeChild.all.push(this);
  }

  addEventListener(type: string, listener: Listener): void {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }

  removeEventListener(): void {}

  postMessage(message: FakeChild['inbox'][number]): void {
    this.inbox.push(message);
  }

  terminate(): void {
    this.terminated = true;
  }

  deliver(data: unknown): void {
    for (const listener of this.listeners.get('message') ?? []) listener({ data });
  }

  crash(message: string): void {
    for (const listener of this.listeners.get('error') ?? []) {
      listener({ message, filename: '', lineno: 0, colno: 0, preventDefault() {} });
    }
  }

  commandIds(kind: string): string[] {
    return this.inbox.flatMap((message) =>
      message.kind === 'command' && message.command?.[kind]
        ? [message.command[kind].request_id]
        : [],
    );
  }
}

const tick = (ms = 0) => new Promise((resolve) => setTimeout(resolve, ms));

async function bootCoordinator(config: { watchdogMs?: number; deadlineMs?: number } = {}) {
  vi.resetModules();
  vi.spyOn(console, 'error').mockImplementation(() => undefined);
  FakeChild.all = [];
  const toPage: CoordinatorPageMessage[] = [];
  const transport = new EventTarget();
  let coordinatorListener: Listener | undefined;
  vi.stubGlobal('self', {
    name: '',
    location: { href: 'http://localhost/sandbox-query-worker.js' },
    __AXON_SANDBOX_QUERY_COORDINATOR_TEST_CONFIG__: config,
    addEventListener(type: string, listener: Listener) {
      if (type === 'message') coordinatorListener = listener;
    },
    postMessage(message: CoordinatorPageMessage) {
      toPage.push(message);
      transport.dispatchEvent(new MessageEvent('message', { data: message }));
    },
  });
  vi.stubGlobal('location', { href: 'http://localhost/' });
  vi.stubGlobal('Worker', FakeChild);
  await import('./sandbox-query-worker.ts');
  FakeChild.all[0]!.deliver({ kind: 'ready', version: 1 });
  return {
    worker: Object.assign(transport, {
      postMessage: (command: unknown) => coordinatorListener!({ data: command }),
      terminate() {},
    }) as unknown as Worker,
    send: (command: unknown) => coordinatorListener!({ data: command }),
    errorsFor: (requestId: string) =>
      toPage.flatMap((message) =>
        message.error?.request_id === requestId ? [message.error.error] : [],
      ),
  };
}

it('bounds forwarded local Arrow IPC bytes and releases admission on child responses', async () => {
  const coordinator = await bootCoordinator();
  const child = FakeChild.all[0]!;
  const send = (request_id: string, bytes: Uint8Array) =>
    coordinator.send({
      register_arrow_ipc_table: { request_id, name: 'events', bytes },
    });
  send('view', new Uint8Array(16).subarray(1));
  send('first', new Uint8Array(8 * 1024 * 1024));
  send('blocked', Uint8Array.of(1));
  expect(coordinator.errorsFor('view')[0]?.code).toBe('invalid_request');
  expect(coordinator.errorsFor('blocked')[0]?.code).toBe('resource_exhausted');
  expect(child.commandIds('register_arrow_ipc_table')).toEqual(['first']);

  child.deliver({
    kind: 'public',
    version: 1,
    envelope: { opened: { request_id: 'first', name: 'events' } },
  });
  send('next', Uint8Array.of(1));
  expect(child.commandIds('register_arrow_ipc_table')).toEqual(['first', 'next']);
  opened(child, 'next');
});

it.each(['deadline', 'crash'])(
  'settles an interrupted IPC import after a child %s',
  async (cause) => {
    const coordinator = await bootCoordinator({ deadlineMs: 20 });
    const first = FakeChild.all[0]!;
    const client = createAxonBrowserClient({ worker: coordinator.worker });
    const bytes = new Uint8Array(8 * 1024 * 1024);
    const failed = client.registerArrowIpcTable('events', bytes, { requestId: 'interrupted' });
    const rejected = expect(failed).rejects.toMatchObject({
      queryError: { code: 'execution_failed' },
    });
    if (cause === 'crash') first.crash('interrupted registration');
    await rejected;

    const [error] = coordinator.errorsFor('interrupted');
    expect(isQuerySessionInvalidation(error!)).toBe(true);
    if (cause === 'deadline')
      expect(error!.message).toContain('did not settle Arrow IPC registration');
    expect(first.terminated).toBe(true);
    const replacement = FakeChild.all[1]!;
    replacement.deliver({ kind: 'ready', version: 1 });

    const retried = client.registerArrowIpcTable('events', bytes, { requestId: 'retry' });
    expect(replacement.commandIds('register_arrow_ipc_table')).toEqual(['retry']);
    const summary = {
      name: 'events',
      input_bytes: bytes.byteLength,
      retained_bytes: 1024,
      row_count: 1,
      batch_count: 1,
    };
    replacement.deliver({
      kind: 'public',
      version: 1,
      envelope: { opened: { request_id: 'retry', name: 'events', arrow_ipc: summary } },
    });
    await expect(retried).resolves.toEqual(summary);
    client.terminate();
  },
);

function openTable(requestId: string) {
  return {
    open_delta_table: {
      request_id: requestId,
      name: 't',
      snapshot: { table_uri: 'https://example.test/t', snapshot_version: 0 },
    },
  };
}

function sql(requestId: string) {
  return {
    sql: {
      request_id: requestId,
      name: 't',
      query: { sql: 'SELECT 1', options: {} },
      browser_safe_defaults: true,
    },
  };
}

function opened(child: FakeChild, requestId: string): void {
  child.deliver({
    kind: 'public',
    version: 1,
    envelope: { opened: { request_id: requestId, name: 't' } },
  });
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe('sandbox query coordinator child recycle', () => {
  it('invalidates the session on the next command after a drain watchdog recycle', async () => {
    const coordinator = await bootCoordinator({ watchdogMs: 20 });
    const first = FakeChild.all[0]!;
    coordinator.send(openTable('open-1'));
    opened(first, 'open-1');
    coordinator.send(sql('query-1'));
    coordinator.send({ cancel: { request_id: 'cancel-1', query_id: 'query-1' } });
    expect(coordinator.errorsFor('query-1').map(isQuerySessionInvalidation)).toEqual([false]);

    // The child never drains the cancelled query, so the watchdog replaces it.
    await tick(60);
    expect(first.terminated).toBe(true);
    const replacement = FakeChild.all[1]!;
    replacement.deliver({ kind: 'ready', version: 1 });

    // The replacement has an empty session. The page still believes its table is open, so the
    // next query must tell it to discard the session rather than reach the empty child.
    coordinator.send(sql('query-2'));
    const [invalidation] = coordinator.errorsFor('query-2');
    expect(invalidation).toBeDefined();
    expect(isQuerySessionInvalidation(invalidation!)).toBe(true);
    expect(invalidation!.message).toContain("did not drain 'query-1'");
    expect(replacement.commandIds('sql')).toEqual([]);

    // The reopened session reaches the replacement child normally.
    coordinator.send(openTable('open-2'));
    opened(replacement, 'open-2');
    coordinator.send(sql('query-3'));
    expect(replacement.commandIds('open_delta_table')).toEqual(['open-2']);
    expect(replacement.commandIds('sql')).toEqual(['query-3']);
    expect(coordinator.errorsFor('open-2')).toEqual([]);
    expect(coordinator.errorsFor('query-3')).toEqual([]);
  });

  it('invalidates the session on the next command after an idle child that held tables crashes', async () => {
    const coordinator = await bootCoordinator();
    const first = FakeChild.all[0]!;
    coordinator.send(openTable('open-1'));
    opened(first, 'open-1');

    first.crash('idle trap');
    expect(first.terminated).toBe(true);
    FakeChild.all[1]!.deliver({ kind: 'ready', version: 1 });

    coordinator.send(sql('query-1'));
    expect(coordinator.errorsFor('query-1').map(isQuerySessionInvalidation)).toEqual([true]);
    coordinator.send(sql('query-2'));
    expect(FakeChild.all[1]!.commandIds('sql')).toEqual(['query-2']);
  });

  it('does not invalidate twice when the recycle already failed in-flight work', async () => {
    const coordinator = await bootCoordinator();
    const first = FakeChild.all[0]!;
    coordinator.send(openTable('open-1'));
    opened(first, 'open-1');
    coordinator.send(sql('query-1'));

    first.crash('trap during query');
    expect(coordinator.errorsFor('query-1').map(isQuerySessionInvalidation)).toEqual([true]);
    FakeChild.all[1]!.deliver({ kind: 'ready', version: 1 });

    coordinator.send(openTable('open-2'));
    expect(coordinator.errorsFor('open-2')).toEqual([]);
    expect(FakeChild.all[1]!.commandIds('open_delta_table')).toEqual(['open-2']);
  });

  it('does not invalidate work sent after a child that never received any crashes', async () => {
    const coordinator = await bootCoordinator();
    FakeChild.all[0]!.crash('idle trap before any command');
    FakeChild.all[1]!.deliver({ kind: 'ready', version: 1 });

    coordinator.send(openTable('open-1'));
    expect(coordinator.errorsFor('open-1')).toEqual([]);
    expect(FakeChild.all[1]!.commandIds('open_delta_table')).toEqual(['open-1']);
  });
});
