import { afterEach, expect, test } from 'vitest';

import { markFolderOpen, resolveKernelSnapshot } from './kernel-snapshot.ts';

const FOLDER = 'axon.local_delta.folder_open';
const SECRET = 'SENTINEL_SECRET';
const KERNEL = JSON.stringify({ snapshot_reader: 'delta_kernel', snapshot_version: 3 });
const seen: { name: string; open: unknown }[] = [];
// Reads marks as they are made, because each one replaces the last of its kind.
const mark = performance.mark.bind(performance);
performance.mark = (name, options) => {
  if (name.startsWith(FOLDER)) {
    seen.push({ name: name.slice(FOLDER.length), open: options?.detail?.open });
    expect(Object.keys(options?.detail ?? {})).toEqual(['open']);
  }
  return mark(name, options);
};

afterEach(() => {
  performance.clearMarks();
  seen.length = 0;
});

function folder() {
  const controller = new AbortController();
  markFolderOpen(controller.signal);
  return { controller, open: seen.at(-1)!.open as number };
}
const deferred = () => {
  let resolve!: (value: string) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<string>((...settle) => ([resolve, reject] = settle));
  return { promise, resolve, reject };
};
const resolveFor = (signal: AbortSignal | undefined, result: Promise<string>) =>
  resolveKernelSnapshot(() => result, SECRET, SECRET, undefined, signal);

test('marks the start and completion of a folder open with its own number', async () => {
  const { controller, open } = folder();
  expect(await resolveFor(controller.signal, Promise.resolve(KERNEL))).toBe(KERNEL);
  expect(seen).toEqual([
    { name: '', open },
    { name: '.kernel_started', open },
    { name: '.kernel_completed', open },
  ]);
  expect(folder().open).toBe(open + 1);
});

test('marks a refusal without its reason and rethrows the same error', async () => {
  const refusal = `{"message":"${SECRET}"}`;
  const { controller } = folder();
  await expect(resolveFor(controller.signal, Promise.reject(refusal))).rejects.toBe(refusal);
  expect(seen.map(({ name }) => name)).toEqual(['', '.kernel_started', '.kernel_refused']);
  expect(JSON.stringify(performance.getEntriesByType('mark'))).not.toContain(SECRET);
});

test('marks a cancellation separately from a refusal', async () => {
  const { controller } = folder();
  const kernel = deferred();
  const result = resolveFor(controller.signal, kernel.promise);
  controller.abort();
  kernel.reject('cancelled');
  await expect(result).rejects.toMatchObject({ name: 'AbortError' });
  expect(seen.at(-1)!.name).toBe('.kernel_cancelled');
});

test('makes no folder mark for a query, whether or not a folder is open', async () => {
  const { controller, open } = folder();
  const kernel = deferred();
  const opening = resolveFor(controller.signal, kernel.promise);
  await resolveFor(undefined, Promise.resolve(KERNEL));
  await resolveFor(new AbortController().signal, Promise.resolve(KERNEL));
  await expect(resolveFor(undefined, Promise.reject('no'))).rejects.toBe('no');
  expect(seen).toEqual([
    { name: '', open },
    { name: '.kernel_started', open },
  ]);
  // The mark that queries already made is unchanged.
  expect(performance.getEntriesByName('axon.delta_kernel.snapshot')).toHaveLength(1);
  kernel.resolve(KERNEL);
  await opening;
  expect(seen.at(-1)).toEqual({ name: '.kernel_completed', open });
});

test('keeps the number of each folder when they finish out of order', async () => {
  const [first, second] = [folder(), folder()];
  const [slow, fast] = [deferred(), deferred()];
  const opening = resolveFor(first.controller.signal, slow.promise);
  const next = resolveFor(second.controller.signal, fast.promise);
  fast.reject('no');
  await expect(next).rejects.toBe('no');
  slow.resolve(KERNEL);
  await opening;
  expect(seen.slice(-2)).toEqual([
    { name: '.kernel_refused', open: second.open },
    { name: '.kernel_completed', open: first.open },
  ]);
});
