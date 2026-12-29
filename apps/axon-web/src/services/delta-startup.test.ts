import { expect, it, vi } from 'vitest';
import { compileDeltaModule, prepareDeltaRead, startDeltaExecutor } from './delta-startup.ts';

it('loads both assets before admission but gates listing and initialization on dispatch', async () => {
  const glue = Promise.withResolvers<string>();
  const wasm = Promise.withResolvers<Response>();
  const listing = Promise.withResolvers<string[]>();
  const ready = Promise.withResolvers<void>();
  const initialize = vi.fn(() => ready.promise);
  const loadGlue = vi.fn(() => glue.promise);
  const loadWasm = vi.fn(() => wasm.promise);
  const list = vi.fn(() => listing.promise);
  const done = vi.fn();
  const assets = startDeltaExecutor(loadGlue, loadWasm);
  await Promise.resolve();
  expect(loadGlue).toHaveBeenCalledOnce();
  expect(loadWasm).toHaveBeenCalledOnce();
  expect(initialize).not.toHaveBeenCalled();
  expect(list).not.toHaveBeenCalled();

  const result = prepareDeltaRead(assets, initialize, list);
  void result.then(done);
  expect(list).toHaveBeenCalledOnce();
  const response = new Response();
  glue.resolve('api');
  wasm.resolve(response);
  await vi.waitFor(() => expect(initialize).toHaveBeenCalledWith('api', response));
  expect(response.bodyUsed).toBe(false);
  listing.resolve(['log']);
  await new Promise((resolve) => setImmediate(resolve));
  expect(done).not.toHaveBeenCalled();
  ready.resolve();
  await expect(result).resolves.toEqual(['api', ['log']]);
  expect(loadGlue).toHaveBeenCalledOnce();
  expect(loadWasm).toHaveBeenCalledOnce();
});

it.each(['glue', 'wasm', 'init', 'list'])('fails closed when %s rejects', async (failed) => {
  async function step(name: string) {
    if (name === failed) throw new Error(name);
    return name;
  }
  const assets = startDeltaExecutor(
    () => step('glue'),
    () => step('wasm'),
  );
  // An asset may fail while the broker is still responding. An unhandled
  // rejection here would escape before the query has attached its handler.
  await new Promise((resolve) => setImmediate(resolve));
  await expect(
    prepareDeltaRead(
      assets,
      () => step('init'),
      () => step('list'),
    ),
  ).rejects.toThrow(failed);
});

it('observes both failures even if the grant is denied and the assets are abandoned', async () => {
  startDeltaExecutor(
    () => {
      throw new Error('glue');
    },
    () => Promise.reject(new Error('wasm')),
  );
  await new Promise((resolve) => setImmediate(resolve));
});

it('compiles a streaming module without instantiation and retains the bindgen MIME fallback', async () => {
  const empty = new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0]);
  const stream = new Response(empty, { headers: { 'content-type': 'application/wasm' } });
  await expect(compileDeltaModule(stream)).resolves.toBeInstanceOf(WebAssembly.Module);
  const other = new Response(empty);
  await expect(compileDeltaModule(other)).resolves.toBe(other);
  expect(other.bodyUsed).toBe(false);
  await expect(compileDeltaModule(new Response(null, { status: 403 }))).rejects.toThrow(
    'unavailable',
  );
});
