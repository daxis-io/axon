import { expect, it, vi } from 'vitest';
import { prepareDeltaRead } from './delta-startup.ts';

it('starts all three requests together and waits for initialization and listing', async () => {
  const glue = Promise.withResolvers<string>();
  const wasm = Promise.withResolvers<Response>();
  const listing = Promise.withResolvers<string[]>();
  const ready = Promise.withResolvers<void>();
  const initialize = vi.fn(() => ready.promise);
  const started: string[] = [];
  const done = vi.fn();
  const result = prepareDeltaRead(
    () => {
      started.push('glue');
      return glue.promise;
    },
    () => {
      started.push('wasm');
      return wasm.promise;
    },
    initialize,
    () => {
      started.push('list');
      return listing.promise;
    },
  );
  void result.then(done);
  expect(started).toEqual(['glue', 'wasm', 'list']);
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
});

it.each(['glue', 'wasm', 'init', 'list'])('fails closed when %s rejects', async (failed) => {
  async function step(name: string) {
    if (name === failed) throw new Error(name);
    return name;
  }
  await expect(
    prepareDeltaRead(
      () => step('glue'),
      () => step('wasm'),
      () => step('init'),
      () => step('list'),
    ),
  ).rejects.toThrow(failed);
});
