import { afterEach, expect, test } from 'vitest';

import { resolveKernelSnapshot } from './kernel-snapshot.ts';

const NAME = 'axon.delta_kernel.snapshot';
const SECRET = 'SENTINEL_SECRET';
const kernelMarks = () =>
  performance
    .getEntriesByType('mark')
    .filter((mark) => mark.name.startsWith(NAME))
    .map((mark) => mark.name.slice(NAME.length));

afterEach(() => performance.clearMarks());

test('marks the start and completion of a Kernel snapshot', async () => {
  const result = JSON.stringify({ snapshot_reader: 'delta_kernel', snapshot_version: 3 });
  expect(await resolveKernelSnapshot(async () => result, SECRET, SECRET)).toBe(result);
  expect(kernelMarks()).toEqual(['.started', '']);
});

test('marks a refusal without its reason and rethrows the same error', async () => {
  const refusal = `{"message":"${SECRET}"}`;
  await expect(resolveKernelSnapshot(() => Promise.reject(refusal), SECRET, SECRET)).rejects.toBe(
    refusal,
  );
  expect(kernelMarks()).toEqual(['.started', '.refused']);
  expect(JSON.stringify(performance.getEntriesByType('mark'))).not.toContain(SECRET);
});

test('marks a cancellation separately from a refusal', async () => {
  const controller = new AbortController();
  await expect(
    resolveKernelSnapshot(
      async () => {
        controller.abort();
        throw new Error('cancelled');
      },
      '{}',
      'table',
      undefined,
      controller.signal,
    ),
  ).rejects.toMatchObject({ name: 'AbortError' });
  expect(kernelMarks()).toEqual(['.started', '.cancelled']);
});

test('keeps only the latest mark of each kind', async () => {
  const refuse = () => resolveKernelSnapshot(() => Promise.reject('no'), '{}', 'table');
  await expect(refuse()).rejects.toBe('no');
  await expect(refuse()).rejects.toBe('no');
  expect(kernelMarks()).toEqual(['.started', '.refused']);
});
