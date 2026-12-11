import { expect, test, vi } from 'vitest';
import { SandboxQuerySession } from './wasm/axon_web_wasm.js';
import { loadWasmQueryGlue, runSqlStream } from './wasm-query-session-test-harness.ts';

test('cancelling stream startup aborts the pending HTTP footer read', async () => {
  loadWasmQueryGlue();
  const session = new SandboxQuerySession();
  const table = { name: 'events', tableUri: 's3://fixture/events', snapshotVersion: 2 };
  await session.open_delta_table(
    table.name,
    JSON.stringify({
      table_uri: table.tableUri,
      snapshot_version: table.snapshotVersion,
      active_files: [
        {
          path: 'one.parquet',
          url: 'https://fixture.invalid/one.parquet',
          size_bytes: 256,
          partition_values: {},
        },
      ],
    }),
  );
  // Browser timers return numeric IDs. Node's Timeout supports the same ID via coercion.
  const nodeTimeout = globalThis.setTimeout;
  vi.stubGlobal('setTimeout', (callback: () => void, ms: number) =>
    Number(nodeTimeout(callback, ms)),
  );
  const cancellation = session.cancellation();
  const held = Promise.withResolvers<Request>();
  const response = Promise.withResolvers<Response>();
  const fetch = vi.spyOn(globalThis, 'fetch').mockImplementationOnce((input) => {
    if (!(input instanceof Request)) throw new Error('expected an HTTP request');
    held.resolve(input);
    return response.promise;
  });
  const query = runSqlStream(session, table, 'SELECT count(*) FROM events');
  try {
    const request = await Promise.race([
      held.promise,
      query.then((result) => {
        throw new Error(JSON.stringify(result));
      }),
    ]);
    expect(request.headers.get('range')).toBe('bytes=248-255');
    cancellation.cancel();
    await vi.waitFor(() => expect(request.signal.aborted).toBe(true));
    expect((await query).error).toMatchObject({
      code: 'execution_failed',
      message: expect.stringMatching(/cancel/i),
    });
  } finally {
    response.resolve(new Response(null, { status: 503 }));
    fetch.mockRestore();
    await query;
    cancellation.free();
    session.free();
    vi.unstubAllGlobals();
  }
});
