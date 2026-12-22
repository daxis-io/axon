import { afterEach, expect, test, vi } from 'vitest';
import { EVENT_CAP, installOpfsDeleteTiming } from '../tests/support/opfs-delete-timing.ts';

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

test('observes original OPFS promises and the delete timeout warning in worker order', async () => {
  const nativeDelete = Promise.withResolvers<void>();
  const rejectedDelete = Promise.withResolvers<void>();
  const nextWriter = Promise.withResolvers<NativeFile>();
  const error = new DOMException('private name', 'NotAllowedError');
  let closeError: Error | undefined;
  class NativeAccess {
    close() {
      if (closeError) throw closeError;
    }
  }

  class NativeDirectory {
    constructor(readonly name: string) {}
    getFileHandle(name: string) {
      return name === 'spill-1' ? firstWriter : nextWriter.promise;
    }
    removeEntry(name: string) {
      if (name === 'spill-1') return nativeDelete.promise;
      if (name === 'spill-2') return rejectedDelete.promise;
      return Promise.resolve();
    }
  }

  class NativeFile {
    createSyncAccessHandle() {
      return open;
    }
  }

  const access = new NativeAccess();
  const writer = new NativeFile();
  const firstWriter = Promise.resolve(writer);
  const open = Promise.resolve(access);
  vi.stubGlobal('FileSystemDirectoryHandle', NativeDirectory);
  vi.stubGlobal('FileSystemFileHandle', NativeFile);
  vi.stubGlobal('FileSystemSyncAccessHandle', NativeAccess);
  vi.spyOn(console, 'warn').mockImplementation(() => undefined);
  const snapshot = installOpfsDeleteTiming();
  const scope = new NativeDirectory('00000000-0000-0000-0000-000000000001');
  const parent = new NativeDirectory('v1');

  let ms = 0;
  vi.spyOn(performance, 'now').mockImplementation(() => ms);
  const dir = scope as unknown as FileSystemDirectoryHandle;
  const parentDir = parent as unknown as FileSystemDirectoryHandle;
  const file = dir.getFileHandle('spill-1', { create: true });
  expect(file).toBe(firstWriter);
  await file;
  expect(writer.createSyncAccessHandle()).toBe(open);
  await open;
  access.close();
  closeError = error;
  expect(() => access.close()).toThrow(error);
  closeError = undefined;
  expect(dir.removeEntry('spill-1')).toBe(nativeDelete.promise);

  ms = 1_000;
  console.warn('[axon] OPFS spill operation failed', {
    operation: 'delete_file',
    error_name: 'TimeoutError',
  });
  expect(dir.getFileHandle('spill-2', { create: true })).toBe(nextWriter.promise);
  await parentDir.removeEntry(scope.name, { recursive: true });
  expect(
    snapshot().events.filter(
      ({ kind, outcome }) => kind === 'file_delete' && outcome === 'fulfilled',
    ),
  ).toEqual([]);

  ms = 1_023;
  nativeDelete.resolve();
  await nativeDelete.promise;
  const rejected = dir.removeEntry('spill-2');
  expect(rejected).toBe(rejectedDelete.promise);
  rejectedDelete.reject(error);
  await expect(rejected).rejects.toBe(error);
  const result = snapshot();
  expect(result.events.map(({ kind, outcome }) => [kind, outcome])).toEqual([
    ['writer_file', 'issued'],
    ['writer_file', 'fulfilled'],
    ['access_open', 'issued'],
    ['access_open', 'fulfilled'],
    ['close', 'returned'],
    ['close', 'threw'],
    ['file_delete', 'issued'],
    ['delete_file_timeout_reported', undefined],
    ['writer_file', 'issued'],
    ['scope_delete', 'issued'],
    ['scope_delete', 'fulfilled'],
    ['file_delete', 'fulfilled'],
    ['file_delete', 'issued'],
    ['file_delete', 'rejected'],
  ]);
  expect(result.events[7]).toEqual({ seq: 8, ms: 1_000, kind: 'delete_file_timeout_reported' });
  expect(result.events[11]).toMatchObject({
    seq: 12,
    ms: 1_023,
    scope: 1,
    file: 1,
    op: result.events[6].op,
  });
  expect(JSON.stringify(result)).not.toMatch(/private name|00000000|spill-1/);

  for (let i = 0; i < EVENT_CAP; i += 1) access.close();
  expect(snapshot().events).toHaveLength(EVENT_CAP);
  expect(snapshot().events[0]?.seq).toBe(result.events.length + 1);
  expect(snapshot().droppedEvents).toBe(result.events.length);
});
