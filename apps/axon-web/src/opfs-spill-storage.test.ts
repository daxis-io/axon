import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  BROWSER_SPILL_CORPUS_MAX_OBSERVED_BYTES,
  BROWSER_SPILL_PRODUCTION_CAP_BYTES,
  acquireQueryScopedOpfsSpill,
  applyBrowserExternalMemoryTelemetry,
  beginOpfsSpillExecution,
  deriveProductionSpillCap,
  deriveRuntimeSpillLimit,
  probeBrowserExternalMemory,
  privateOpfsSpillMetrics,
  spillErrorName,
  SPILL_ERROR_UNAVAILABLE,
  sweepStaleOpfsSpillNamespaces,
  unregisterOpfsSpillExecution,
  type OpfsDirectory,
  type OpfsFile,
  type OpfsSpillExecution,
  type OpfsSyncAccessHandle,
} from './opfs-spill-storage.ts';

class FakeAccessHandle implements OpfsSyncAccessHandle {
  closed = false;

  constructor(readonly file: FakeFile) {}

  write(source: Uint8Array<ArrayBuffer>, options?: { at?: number }): number {
    this.file.writeLengths.push(source.length);
    if (this.file.writeError) throw this.file.writeError;
    if (this.file.shortWriteBytes !== undefined) return this.file.shortWriteBytes;
    const at = options?.at ?? 0;
    const next = new Uint8Array(Math.max(this.file.bytes.length, at + source.length));
    next.set(this.file.bytes);
    next.set(source, at);
    this.file.bytes = next;
    return source.length;
  }

  read(target: Uint8Array<ArrayBuffer>, options?: { at?: number }): number {
    if (this.file.readError) throw this.file.readError;
    const at = options?.at ?? 0;
    const available = this.file.bytes.subarray(at, at + target.length);
    target.set(available);
    return available.length;
  }

  flush(): void {
    if (this.file.flushError) throw this.file.flushError;
  }

  truncate(size: number): void {
    if (this.file.truncateError) throw this.file.truncateError;
    this.file.bytes = this.file.bytes.slice(0, size);
  }

  close(): void {
    if (this.file.closeError) throw this.file.closeError;
    this.closed = true;
  }
}

class FakeFile implements OpfsFile {
  bytes = new Uint8Array();
  accessHandleOpenCalls = 0;
  readonly writeLengths: number[] = [];
  readonly handles: FakeAccessHandle[] = [];
  flushError: Error | undefined;
  writeError: Error | undefined;
  shortWriteBytes: number | undefined;
  readError: Error | undefined;
  truncateError: Error | undefined;
  closeError: Error | undefined;
  accessHandleError: Error | undefined;
  deferredAccessHandle:
    | {
        promise: Promise<OpfsSyncAccessHandle>;
        resolve: (handle: OpfsSyncAccessHandle) => void;
      }
    | undefined;

  deferNextAccessHandle(): void {
    let resolve!: (handle: OpfsSyncAccessHandle) => void;
    const promise = new Promise<OpfsSyncAccessHandle>((accept) => {
      resolve = accept;
    });
    this.deferredAccessHandle = { promise, resolve };
  }

  async createSyncAccessHandle(): Promise<OpfsSyncAccessHandle> {
    this.accessHandleOpenCalls += 1;
    if (this.accessHandleError) throw this.accessHandleError;
    if (this.deferredAccessHandle) {
      return this.deferredAccessHandle.promise;
    }
    if (this.handles.some((handle) => !handle.closed)) {
      throw new DOMException('file is locked', 'NoModificationAllowedError');
    }
    const handle = new FakeAccessHandle(this);
    this.handles.push(handle);
    return handle;
  }
}

class FakeDirectory implements OpfsDirectory {
  readonly kind = 'directory' as const;
  readonly directories = new Map<string, FakeDirectory>();
  readonly files = new Map<string, FakeFile>();
  readonly removed: string[] = [];
  getFileError: Error | undefined;
  removeError: Error | undefined;

  constructor(readonly fileFactory: (name: string) => FakeFile = () => new FakeFile()) {}

  async getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<OpfsDirectory> {
    const existing = this.directories.get(name);
    if (existing) return existing;
    if (!options?.create) throw new Error('directory missing');
    const directory = new FakeDirectory(this.fileFactory);
    this.directories.set(name, directory);
    return directory;
  }

  async getFileHandle(name: string, options?: { create?: boolean }): Promise<OpfsFile> {
    if (this.getFileError) throw this.getFileError;
    const existing = this.files.get(name);
    if (existing) return existing;
    if (!options?.create) throw new Error('file missing');
    const file = this.fileFactory(name);
    this.files.set(name, file);
    return file;
  }

  async removeEntry(name: string, options?: { recursive?: boolean }): Promise<void> {
    if (this.removeError) throw this.removeError;
    if (options?.recursive) this.directories.delete(name);
    else this.files.delete(name);
    this.removed.push(name);
  }

  async *entries(): AsyncIterableIterator<[string, OpfsDirectory | OpfsFile]> {
    yield* this.directories;
    yield* this.files;
  }
}

async function completedOperation(
  execution: Awaited<ReturnType<typeof beginOpfsSpillExecution>>,
  operationId: number,
): Promise<[number, number]> {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    await Promise.resolve();
    const status = execution.operationStatus(operationId);
    if (status === 1) {
      return execution.takeOperationResult(operationId);
    }
    if (status === 2) {
      throw new Error(`operation failed with kind ${execution.operationErrorKind(operationId)}`);
    }
  }
  throw new Error('operation did not complete');
}

async function failedOperationKind(
  execution: Awaited<ReturnType<typeof beginOpfsSpillExecution>>,
  operationId: number,
): Promise<number> {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    await Promise.resolve();
    const status = execution.operationStatus(operationId);
    if (status === 2) return execution.operationErrorKind(operationId);
    if (status === 1) throw new Error('operation unexpectedly succeeded');
  }
  throw new Error('operation did not complete');
}

async function retirementExecution() {
  const root = new FakeDirectory();
  const execution = await beginOpfsSpillExecution({
    getRoot: async () => root,
    maxBytes: 4,
    randomId: () => 'retirement',
    wakeOperation: () => undefined,
  });
  const version = root.directories.get('axon-spill')?.directories.get('v1');
  const directory = version?.directories.get('retirement');
  if (!version || !directory) throw new Error('execution directory missing');
  const [scope] = await completedOperation(execution, execution.startCreateScope());
  return { execution, version, directory, scope };
}

describe('browser OPFS spill storage', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('freshly probes and creates exactly one spill execution for each query acquisition', async () => {
    const probe = vi.fn(async () => ({ state: 'supported' as const }));
    let nextId = 1;
    const beginExecution = vi.fn(async () => ({ id: nextId++ }) as unknown as OpfsSpillExecution);
    const estimateStorage = vi.fn(async () => ({ quota: 1024, usage: 0 }));
    const wakeOperation = vi.fn();

    const first = await acquireQueryScopedOpfsSpill({
      productionCapBytes: 128,
      probe,
      beginExecution,
      estimateStorage,
      wakeOperation,
    });
    const second = await acquireQueryScopedOpfsSpill({
      productionCapBytes: 128,
      probe,
      beginExecution,
      estimateStorage,
      wakeOperation,
    });

    expect(first).toMatchObject({ state: 'ready', execution: { id: 1 } });
    expect(second).toMatchObject({ state: 'ready', execution: { id: 2 } });
    expect(probe).toHaveBeenCalledTimes(2);
    expect(beginExecution).toHaveBeenCalledTimes(2);
  });

  it('reports typed unavailable storage when its fresh probe is unsupported', async () => {
    const beginExecution = vi.fn();

    await expect(
      acquireQueryScopedOpfsSpill({
        productionCapBytes: 128,
        probe: async () => ({ state: 'unsupported', reason: 'unavailable' }),
        beginExecution,
        wakeOperation: () => undefined,
      }),
    ).resolves.toEqual({ state: 'failed', reason: 'unavailable' });
    expect(beginExecution).not.toHaveBeenCalled();
  });

  it('sanitizes an unexpected probe failure as unavailable storage', async () => {
    const result = await acquireQueryScopedOpfsSpill({
      productionCapBytes: 128,
      probe: async () => {
        throw new Error('secret probe detail');
      },
      wakeOperation: () => undefined,
    });

    expect(result).toEqual({ state: 'failed', reason: 'unavailable' });
    expect(JSON.stringify(result)).not.toContain('secret');
  });

  it('classifies zero derived storage capacity as quota exhaustion', async () => {
    const beginExecution = vi.fn();

    await expect(
      acquireQueryScopedOpfsSpill({
        productionCapBytes: 128,
        probe: async () => ({ state: 'supported' }),
        estimateStorage: async () => ({ quota: 100, usage: 100 }),
        beginExecution,
        wakeOperation: () => undefined,
      }),
    ).resolves.toEqual({ state: 'failed', reason: 'quota_exceeded' });
    expect(beginExecution).not.toHaveBeenCalled();
  });

  it('sanitizes a synchronous storage-estimate failure without killing the query worker', async () => {
    await expect(
      acquireQueryScopedOpfsSpill({
        productionCapBytes: 128,
        probe: async () => ({ state: 'supported' }),
        estimateStorage: () => {
          throw new DOMException('private estimate detail', 'UnknownError');
        },
        wakeOperation: () => undefined,
      }),
    ).resolves.toEqual({ state: 'failed', reason: 'io_failure' });
  });

  it.each([
    [new DOMException('secret private detail', 'NotSupportedError'), 'unavailable'],
    [new DOMException('secret quota detail', 'QuotaExceededError'), 'quota_exceeded'],
    [new DOMException('secret I/O detail', 'UnknownError'), 'io_failure'],
  ] as const)('sanitizes query scope setup failure as %s -> %s', async (error, reason) => {
    const result = await acquireQueryScopedOpfsSpill({
      productionCapBytes: 128,
      probe: async () => ({ state: 'supported' }),
      estimateStorage: async () => ({}),
      beginExecution: async () => {
        throw error;
      },
      wakeOperation: () => undefined,
    });

    expect(result).toEqual({ state: 'failed', reason });
    expect(JSON.stringify(result)).not.toContain('secret');
  });

  it('classifies an absent Wasm wake bridge as unavailable before scope creation', async () => {
    const beginExecution = vi.fn();

    await expect(
      acquireQueryScopedOpfsSpill({
        productionCapBytes: 128,
        probe: async () => ({ state: 'supported' }),
        estimateStorage: async () => ({}),
        beginExecution,
      }),
    ).resolves.toEqual({ state: 'failed', reason: 'unavailable' });
    expect(beginExecution).not.toHaveBeenCalled();
  });

  it('reduces cleanup failures to a non-sensitive error class', () => {
    const error = new Error('signed_url=https://example.test/?token=secret');
    expect(spillErrorName(error)).toBe('Error');
    expect(JSON.stringify({ error_name: spillErrorName(error) })).not.toContain('secret');
  });

  it('probes write, flush, read, truncate, close, and delete behavior', async () => {
    const root = new FakeDirectory();
    await expect(
      probeBrowserExternalMemory({
        getRoot: async () => root,
        probeBytes: 64,
        randomId: () => 'opaque-probe',
      }),
    ).resolves.toEqual({ state: 'supported' });
    expect(root.directories.get('axon-spill')?.directories.get('v1')?.removed).toContain(
      'opaque-probe',
    );
  });

  it('uses a minimal liveness payload for the per-query capability probe', async () => {
    let scratchFile: FakeFile | undefined;
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'probe') scratchFile = file;
      return file;
    });

    await expect(
      probeBrowserExternalMemory({
        getRoot: async () => root,
        randomId: () => 'minimal-probe',
      }),
    ).resolves.toEqual({ state: 'supported' });

    expect(scratchFile?.writeLengths).toEqual([4]);
  });

  it.each(['NotSupportedError', 'UnknownError'])(
    'reports a sanitized operation and error name when the OPFS root fails with %s',
    async (errorName) => {
      const warning = vi.spyOn(console, 'warn').mockImplementation(() => undefined);

      await expect(
        probeBrowserExternalMemory({
          getRoot: async () => {
            throw new DOMException('private details must not be logged', errorName);
          },
          randomId: () => 'sensitive-probe-id',
        }),
      ).resolves.toEqual({ state: 'unsupported', reason: 'unavailable' });

      expect(warning).toHaveBeenCalledWith('[axon] OPFS capability probe failed', {
        operation: 'get_root',
        error_name: errorName,
      });
      expect(JSON.stringify(warning.mock.calls)).not.toContain('private details');
      expect(JSON.stringify(warning.mock.calls)).not.toContain('sensitive-probe-id');
    },
  );

  it('classifies WebKit synchronous-access-handle unavailability as unavailable storage', async () => {
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'probe') {
        file.accessHandleError = new DOMException('private WebKit detail', 'UnknownError');
      }
      return file;
    });

    await expect(
      probeBrowserExternalMemory({
        getRoot: async () => root,
        randomId: () => 'webkit-private-probe',
      }),
    ).resolves.toEqual({ state: 'unsupported', reason: 'unavailable' });
  });

  it('preserves quota exhaustion detected by the per-query capability probe', async () => {
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'probe') {
        file.writeError = new DOMException('private quota detail', 'QuotaExceededError');
      }
      return file;
    });

    await expect(
      acquireQueryScopedOpfsSpill({
        productionCapBytes: 128,
        probe: () =>
          probeBrowserExternalMemory({
            getRoot: async () => root,
            probeBytes: 64,
            randomId: () => 'opaque-probe',
          }),
        wakeOperation: () => undefined,
      }),
    ).resolves.toEqual({ state: 'failed', reason: 'quota_exceeded' });
  });

  it('preserves short-write I/O failure detected by the per-query capability probe', async () => {
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'probe') file.shortWriteBytes = 1;
      return file;
    });

    await expect(
      acquireQueryScopedOpfsSpill({
        productionCapBytes: 128,
        probe: () =>
          probeBrowserExternalMemory({
            getRoot: async () => root,
            probeBytes: 64,
            randomId: () => 'opaque-probe',
          }),
        wakeOperation: () => undefined,
      }),
    ).resolves.toEqual({ state: 'failed', reason: 'io_failure' });
  });

  it('externalizes a file behind numeric ids and cleans the complete execution namespace', async () => {
    const root = new FakeDirectory();
    const woken: number[] = [];
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'opaque-execution',
      wakeOperation: (operationId) => woken.push(operationId),
    });

    const [scopeId] = await completedOperation(execution, execution.startCreateScope());
    const [fileId, writerId] = await completedOperation(
      execution,
      execution.startCreateWriter(scopeId),
    );
    expect([scopeId, fileId, writerId].every(Number.isSafeInteger)).toBe(true);

    expect(execution.write(writerId, new Uint8Array([1, 2, 3, 4]), 0)).toBe(4);
    execution.flush(writerId);
    execution.close(writerId);

    const [readerId] = await completedOperation(execution, execution.startOpenReader(fileId));
    const output = new Uint8Array(4);
    expect(execution.read(readerId, output, 0)).toBe(4);
    expect([...output]).toEqual([1, 2, 3, 4]);
    execution.close(readerId);

    await completedOperation(execution, execution.startDeleteFile(fileId));
    expect(execution.accounting()).toMatchObject({
      bytes_written: 4,
      bytes_read: 4,
      active_bytes: 0,
      active_handles: 1,
    });
    expect(woken.length).toBeGreaterThanOrEqual(4);

    await execution.finish();
    expect(execution.accounting().active_handles).toBe(0);
    expect(root.directories.get('axon-spill')?.directories.get('v1')?.removed).toContain(
      'opaque-execution',
    );
  });

  it('makes quota failure authoritative without breaking execution startup', async () => {
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => new FakeDirectory(),
      maxBytes: 4,
      randomId: () => 'opaque-execution',
      wakeOperation: () => undefined,
    });
    const [scopeId] = await completedOperation(execution, execution.startCreateScope());
    const [, writerId] = await completedOperation(execution, execution.startCreateWriter(scopeId));

    expect(() => execution.write(writerId, new Uint8Array(5), 0)).toThrow(
      'spill storage quota exceeded',
    );
    expect(execution.accounting()).toMatchObject({
      error_operation: 'write',
      error_name: 'QuotaExceededError',
    });
    await execution.finish();
  });

  it('reclaims retired bytes before the next spill writer opens', async () => {
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => new FakeDirectory(),
      maxBytes: 4,
      randomId: () => 'retire-reuse',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.write(writer, new Uint8Array(4), 0);
    execution.close(writer);

    execution.retireFile(file);
    const [, nextWriter] = await completedOperation(execution, execution.startCreateWriter(scope));
    expect(execution.write(nextWriter, new Uint8Array(4), 0)).toBe(4);
    expect(execution.accounting()).toMatchObject({ active_bytes: 4, files_deleted: 1 });
    await execution.finish();
  });

  it('closes an abandoned reader before retiring its file', async () => {
    const spill = new FakeFile();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () =>
        new FakeDirectory((name) => (name === 'spill-1' ? spill : new FakeFile())),
      maxBytes: 64,
      randomId: () => 'retire-reader',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.close(writer);
    spill.deferNextAccessHandle();
    const operation = execution.startOpenReader(file);
    execution.releaseOperation(operation, false);
    execution.retireFile(file);
    await Promise.resolve();
    expect(execution.accounting().active_files).toBe(1);

    const lateReader = new FakeAccessHandle(spill);
    spill.deferredAccessHandle?.resolve(lateReader);
    await vi.waitFor(() => expect(execution.accounting().files_deleted).toBe(1));
    expect(lateReader.closed).toBe(true);
    expect(execution.accounting().active_handles).toBe(1);
    await execution.finish();
  });

  it('reclaims a retired file even if its abandoned reader never reports completion', async () => {
    vi.useFakeTimers();
    const spill = new FakeFile();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () =>
        new FakeDirectory((name) => (name === 'spill-1' ? spill : new FakeFile())),
      maxBytes: 4,
      randomId: () => 'stalled-reader',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.write(writer, new Uint8Array(4), 0);
    execution.close(writer);

    spill.deferNextAccessHandle();
    const operation = execution.startOpenReader(file);
    execution.releaseOperation(operation, false);
    execution.retireFile(file);
    const next = execution.startCreateWriter(scope);
    await vi.advanceTimersByTimeAsync(10_000);
    const [, nextWriter] = execution.takeOperationResult(next);
    expect(execution.write(nextWriter, new Uint8Array(4), 0)).toBe(4);

    let finished = false;
    void execution.finish().then(() => {
      finished = true;
    });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(finished).toBe(true);

    const lateReader = new FakeAccessHandle(spill);
    spill.deferredAccessHandle?.resolve(lateReader);
    await vi.advanceTimersByTimeAsync(0);
    expect(lateReader.closed).toBe(true);
    expect(execution.accounting()).toMatchObject({ active_files: 0, active_handles: 0 });
  });

  it('closes a late reader before finish when its spill file has already been retired', async () => {
    vi.useFakeTimers();
    const spill = new FakeFile();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () =>
        new FakeDirectory((name) => (name === 'spill-1' ? spill : new FakeFile())),
      maxBytes: 64,
      randomId: () => 'retired-before-reader',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.close(writer);
    spill.deferNextAccessHandle();
    const operation = execution.startOpenReader(file);
    execution.retireFile(file);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(execution.accounting().active_files).toBe(0);

    const lateReader = new FakeAccessHandle(spill);
    spill.deferredAccessHandle?.resolve(lateReader);
    await expect(failedOperationKind(execution, operation)).resolves.toBe(33);
    expect(lateReader.closed).toBe(true);
    expect(execution.accounting().active_handles).toBe(1);
    await execution.finish();
  });

  it('retires a cancelled writer while its native handle open is still pending', async () => {
    vi.useFakeTimers();
    const spill = new FakeFile();
    spill.deferNextAccessHandle();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () =>
        new FakeDirectory((name) => (name === 'spill-1' ? spill : new FakeFile())),
      maxBytes: 64,
      randomId: () => 'abandoned-writer-pending',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const operation = execution.startCreateWriter(scope);
    await vi.advanceTimersByTimeAsync(0);
    expect(execution.accounting().files_created).toBe(1);
    execution.releaseOperation(operation, false);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(execution.accounting()).toMatchObject({ active_files: 0, files_deleted: 1 });

    const lateWriter = new FakeAccessHandle(spill);
    spill.deferredAccessHandle?.resolve(lateWriter);
    await vi.advanceTimersByTimeAsync(0);
    expect(lateWriter.closed).toBe(true);
    expect(execution.accounting().active_handles).toBe(1);
    await execution.finish();
  });

  it('allows an active handle open to complete beyond the cleanup grace', async () => {
    vi.useFakeTimers();
    const spill = new FakeFile();
    spill.deferNextAccessHandle();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () =>
        new FakeDirectory((name) => (name === 'spill-1' ? spill : new FakeFile())),
      maxBytes: 64,
      randomId: () => 'slow-active-writer',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const operation = execution.startCreateWriter(scope);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(execution.operationStatus(operation)).toBe(0);

    const lateWriter = new FakeAccessHandle(spill);
    spill.deferredAccessHandle?.resolve(lateWriter);
    const [, writer] = await completedOperation(execution, operation);
    expect(execution.write(writer, new Uint8Array([1]), 0)).toBe(1);
    expect(lateWriter.closed).toBe(false);
    await execution.finish();
  });

  it('disposes a file entry created after its abandoned native call resolves', async () => {
    vi.useFakeTimers();
    const root = new FakeDirectory();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'late-file-entry',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const directory = root.directories
      .get('axon-spill')
      ?.directories.get('v1')
      ?.directories.get('late-file-entry');
    if (!directory) throw new Error('execution directory missing');
    const getFileHandle = directory.getFileHandle.bind(directory);
    let completeLookup!: () => void;
    const deferred = new Promise<void>((resolve) => {
      completeLookup = resolve;
    });
    vi.spyOn(directory, 'getFileHandle').mockImplementationOnce(async (name, options) => {
      await deferred;
      return getFileHandle(name, options);
    });

    const operation = execution.startCreateWriter(scope);
    execution.releaseOperation(operation, false);
    await vi.advanceTimersByTimeAsync(10_000);
    await execution.finish();
    completeLookup();
    await vi.advanceTimersByTimeAsync(0);
    expect(directory.removed).toContain('spill-1');
    expect(directory.files.has('spill-1')).toBe(false);
    expect(execution.accounting()).toMatchObject({ files_created: 0, active_handles: 0 });
  });

  it('removes an OPFS file when acquiring its writer handle fails', async () => {
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'spill-1')
        file.accessHandleError = new DOMException('sensitive', 'UnknownError');
      return file;
    });
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'failed-open',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    await expect(failedOperationKind(execution, execution.startCreateWriter(scope))).resolves.toBe(
      32,
    );
    const directory = root.directories
      .get('axon-spill')
      ?.directories.get('v1')
      ?.directories.get('failed-open');
    if (!directory) throw new Error('execution directory missing');
    await vi.waitFor(() => expect(directory.files.has('spill-1')).toBe(false), { timeout: 100 });
    expect(execution.accounting()).toMatchObject({
      files_created: 1,
      files_deleted: 1,
      active_files: 0,
      error_operation: 'create_writer',
      error_name: 'UnknownError',
    });
    await execution.finish();
  });

  it('keeps a timed-out retirement charged across writers and refunds its late deletion once', async () => {
    vi.useFakeTimers();
    const { execution, directory, version, scope } = await retirementExecution();
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.write(writer, new Uint8Array(4), 0);
    execution.close(writer);
    const removeEntry = directory.removeEntry.bind(directory);
    const removeFile = vi.spyOn(directory, 'removeEntry').mockImplementationOnce(async (name) => {
      await new Promise((resolve) => setTimeout(resolve, 1070));
      await removeEntry(name);
    });

    execution.retireFile(file);
    const next = execution.startCreateWriter(scope);
    await vi.advanceTimersByTimeAsync(999);
    expect(execution.operationStatus(next)).toBe(0);
    expect(execution.accounting()).toMatchObject({ active_bytes: 4, files_deleted: 0 });
    await vi.advanceTimersByTimeAsync(1);
    const [, nextWriter] = await completedOperation(execution, next);
    execution.retireFile(file);
    const [, laterWriter] = await completedOperation(execution, execution.startCreateWriter(scope));
    expect(execution.accounting()).toMatchObject({ active_bytes: 4, files_deleted: 0 });
    expect(directory.files.has('spill-1')).toBe(true);
    for (const handle of [nextWriter, laterWriter]) {
      expect(() => execution.write(handle, new Uint8Array(1), 0)).toThrow('quota exceeded');
    }

    await vi.advanceTimersByTimeAsync(70);
    expect(directory.files.has('spill-1')).toBe(false);
    expect(removeFile).toHaveBeenCalledExactlyOnceWith('spill-1');
    expect(execution.accounting()).toMatchObject({ active_bytes: 0, files_deleted: 1 });
    expect(execution.write(laterWriter, new Uint8Array(4), 0)).toBe(4);
    const finish = execution.finish();
    expect(execution.finish()).toBe(finish);
    await finish;
    expect(version.removed).toEqual(['retirement']);
    expect(execution.accounting()).toMatchObject({
      active_bytes: 0,
      files_deleted: 3,
      scopes_deleted: 1,
      error_operation: 'write',
    });
  });

  it.each([
    { other: 'none', expected: undefined },
    { other: 'pending', expected: 'TimeoutError' },
    { other: 'UnknownError', expected: 'UnknownError' },
    { other: 'TimeoutError', expected: 'TimeoutError' },
    { other: 'NotFoundError', expected: 'NotFoundError' },
    { other: 'live handle', expected: 'Error' },
    { other: 'scope failure', expected: 'InvalidStateError' },
  ])(
    'reconciles a late deletion during scope cleanup alongside $other',
    async ({ other, expected }) => {
      vi.useFakeTimers();
      const { execution, directory, version, scope } = await retirementExecution();
      const [file, writer] = await completedOperation(
        execution,
        execution.startCreateWriter(scope),
      );
      execution.write(writer, new Uint8Array(2), 0);
      execution.close(writer);
      if (other !== 'none') {
        const [otherFile, otherWriter] = await completedOperation(
          execution,
          execution.startCreateWriter(scope),
        );
        execution.write(otherWriter, new Uint8Array(2), 0);
        if (other !== 'live handle') execution.close(otherWriter);
        execution.retireFile(otherFile);
      }
      const removeEntry = directory.removeEntry.bind(directory);
      const removeScope = version.removeEntry.bind(version);
      let settleOther!: () => void;
      const otherDeletion = new Promise<void>((resolve) => {
        settleOther = resolve;
      });
      const removeFile = vi.spyOn(directory, 'removeEntry').mockImplementation(async (name) => {
        if (name === 'spill-2') {
          if (other === 'pending' || other === 'scope failure') await otherDeletion;
          else {
            // Check a native rejection on each side of the local deadline.
            if (other === 'UnknownError') await new Promise((resolve) => setTimeout(resolve, 1070));
            throw new DOMException('native delete failed', other);
          }
        } else {
          await new Promise((resolve) => setTimeout(resolve, 1070));
        }
        await removeEntry(name);
      });
      vi.spyOn(version, 'removeEntry').mockImplementation(async (name, options) => {
        await new Promise((resolve) => setTimeout(resolve, 100));
        if (other === 'scope failure') throw new DOMException('scope failed', expected);
        await removeScope(name, options);
      });

      execution.retireFile(file);
      const cancelledWriter = execution.startCreateWriter(scope);
      const finish = execution.finish();
      const result = finish.then(
        () => undefined,
        (error: unknown) => error,
      );
      expect(execution.operationErrorKind(cancelledWriter)).toBe(SPILL_ERROR_UNAVAILABLE);
      await vi.advanceTimersByTimeAsync(1070);
      expect(directory.files.has('spill-1')).toBe(false);
      const hasOther = other !== 'none';
      expect(execution.accounting()).toMatchObject({
        active_bytes: hasOther ? 2 : 0,
        files_deleted: 1,
      });
      await vi.advanceTimersByTimeAsync(30);
      const failedScope = other === 'scope failure';
      const operation = failedScope ? 'delete_scope' : 'delete_file';
      if (expected) {
        await expect(result).resolves.toMatchObject({
          message: `spill_storage/io_failure/${operation}/${expected}`,
        });
      } else {
        await expect(result).resolves.toBeUndefined();
      }
      const terminal = execution.accounting();
      expect(terminal).toMatchObject({
        active_bytes: failedScope ? 2 : 0,
        abandoned_scopes: failedScope ? 1 : 0,
        files_deleted: failedScope || !hasOther ? 1 : 2,
        scopes_deleted: failedScope ? 0 : 1,
        error_operation: expected ? operation : undefined,
        error_name: expected,
      });
      expect(version.directories.has('retirement')).toBe(failedScope);
      expect(version.removed).toEqual(failedScope ? [] : ['retirement']);
      expect(execution.finish()).toBe(finish);
      expect(removeFile.mock.calls.map(([name]) => name).sort()).toEqual(
        hasOther && other !== 'live handle' ? ['spill-1', 'spill-2'] : ['spill-1'],
      );
      settleOther();
      await vi.advanceTimersByTimeAsync(0);
      expect(execution.accounting()).toEqual(terminal);
    },
  );

  it('reports a stalled namespace deletion as abandoned work', async () => {
    vi.useFakeTimers();
    const root = new FakeDirectory();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'stalled-scope',
      wakeOperation: () => undefined,
    });
    const version = root.directories.get('axon-spill')?.directories.get('v1');
    if (!version) throw new Error('version directory missing');
    vi.spyOn(version, 'removeEntry').mockImplementationOnce(() => new Promise(() => {}));

    const result = execution.finish().then(
      () => undefined,
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(10_000);
    await expect(result).resolves.toMatchObject({
      message: 'spill_storage/io_failure/delete_scope/TimeoutError',
    });
    expect(execution.accounting()).toMatchObject({
      active_handles: 0,
      scopes_deleted: 0,
      abandoned_scopes: 1,
    });
  });

  it('cleans a writer abandoned after host success and before Rust claims its handle', async () => {
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => new FakeDirectory(),
      maxBytes: 64,
      randomId: () => 'unclaimed-writer',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const operation = execution.startCreateWriter(scope);
    await vi.waitFor(() => expect(execution.operationStatus(operation)).toBe(1));
    execution.releaseOperation(operation, false);
    await vi.waitFor(() => expect(execution.accounting().files_deleted).toBe(1));
    expect(execution.accounting()).toMatchObject({ active_files: 0, active_handles: 1 });
    await execution.finish();
  });

  it('reports a retired file deletion error after removing the execution namespace', async () => {
    const root = new FakeDirectory();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'retire-error',
      wakeOperation: () => undefined,
    });
    const [scope] = await completedOperation(execution, execution.startCreateScope());
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.close(writer);
    const version = root.directories.get('axon-spill')?.directories.get('v1');
    const directory = version?.directories.get('retire-error');
    if (!directory) throw new Error('execution directory missing');
    directory.removeError = new DOMException('secret delete detail', 'UnknownError');

    execution.retireFile(file);
    await expect(execution.finish()).rejects.toThrow(
      'spill_storage/io_failure/delete_file/UnknownError',
    );
    expect(version?.directories.has('retire-error')).toBe(false);
    expect(execution.accounting()).toMatchObject({
      error_operation: 'delete_file',
      error_name: 'UnknownError',
      active_handles: 0,
    });
  });

  it('preserves a writer creation error reported after an earlier retirement failure', async () => {
    const { execution, directory, version, scope } = await retirementExecution();
    const [file, writer] = await completedOperation(execution, execution.startCreateWriter(scope));
    execution.close(writer);
    directory.removeError = new DOMException('retirement failed', 'UnknownError');
    directory.getFileError = new DOMException('writer creation failed', 'NotReadableError');

    execution.retireFile(file);
    await expect(failedOperationKind(execution, execution.startCreateWriter(scope))).resolves.toBe(
      32,
    );
    await expect(execution.finish()).rejects.toThrow(
      'spill_storage/io_failure/delete_file/UnknownError',
    );
    expect(version.directories.has('retirement')).toBe(false);
    expect(execution.accounting()).toMatchObject({
      error_operation: 'create_writer',
      error_name: 'NotReadableError',
    });
  });

  it('classifies create, write, flush, read, and delete failures without identifiers', async () => {
    const root = new FakeDirectory();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'opaque-execution',
      wakeOperation: () => undefined,
    });
    const [scopeId] = await completedOperation(execution, execution.startCreateScope());
    const executionDirectory = root.directories
      .get('axon-spill')
      ?.directories.get('v1')
      ?.directories.get('opaque-execution');
    if (!executionDirectory) throw new Error('execution directory missing');

    executionDirectory.getFileError = new DOMException('secret create detail', 'UnknownError');
    await expect(
      failedOperationKind(execution, execution.startCreateWriter(scopeId)),
    ).resolves.toBe(32);
    executionDirectory.getFileError = undefined;

    const [fileId, writerId] = await completedOperation(
      execution,
      execution.startCreateWriter(scopeId),
    );
    const file = executionDirectory.files.get('spill-2');
    if (!file) throw new Error('spill file missing');

    file.writeError = new DOMException('secret write detail', 'UnknownError');
    expect(() => execution.write(writerId, new Uint8Array([1]), 0)).toThrow(
      'spill_storage/io_failure/write/UnknownError',
    );
    file.writeError = undefined;
    execution.write(writerId, new Uint8Array([1]), 0);

    file.flushError = new DOMException('secret flush detail', 'UnknownError');
    expect(() => execution.flush(writerId)).toThrow('spill_storage/io_failure/flush/UnknownError');
    file.flushError = undefined;
    execution.close(writerId);

    const [readerId] = await completedOperation(execution, execution.startOpenReader(fileId));
    file.readError = new DOMException('secret read detail', 'UnknownError');
    expect(() => execution.read(readerId, new Uint8Array(1), 0)).toThrow(
      'spill_storage/io_failure/read/UnknownError',
    );
    file.readError = undefined;
    execution.close(readerId);

    executionDirectory.removeError = new DOMException('secret delete detail', 'UnknownError');
    await expect(failedOperationKind(execution, execution.startDeleteFile(fileId))).resolves.toBe(
      34,
    );
    expect(execution.accounting()).toMatchObject({
      error_operation: 'delete_file',
      error_name: 'UnknownError',
    });
    expect(JSON.stringify(execution.accounting())).not.toContain('secret');
    executionDirectory.removeError = undefined;
    await execution.finish();
  });

  it('closes a writer handle that resolves after execution cleanup without recreating operation state', async () => {
    vi.useFakeTimers();
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'spill-1') file.deferNextAccessHandle();
      return file;
    });
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'late-writer',
      wakeOperation: () => undefined,
    });
    const [scopeId] = await completedOperation(execution, execution.startCreateScope());
    const operationId = execution.startCreateWriter(scopeId);
    await Promise.resolve();
    const executionDirectory = root.directories
      .get('axon-spill')
      ?.directories.get('v1')
      ?.directories.get('late-writer');
    const file = executionDirectory?.files.get('spill-1');
    if (!file?.deferredAccessHandle) throw new Error('writer handle was not deferred');
    await vi.waitFor(() => expect(file.accessHandleOpenCalls).toBe(1));

    let finished = false;
    const finishPromise = execution.finish().then(() => {
      finished = true;
    });
    await Promise.resolve();
    expect(execution.operationErrorKind(operationId)).toBe(SPILL_ERROR_UNAVAILABLE);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(finished).toBe(true);
    expect(
      root.directories.get('axon-spill')?.directories.get('v1')?.directories.has('late-writer'),
    ).toBe(false);

    const lateHandle = new FakeAccessHandle(file);
    file.deferredAccessHandle.resolve(lateHandle);
    await vi.advanceTimersByTimeAsync(0);
    await finishPromise;
    execution.releaseOperation(operationId);

    expect(lateHandle.closed).toBe(true);
    expect(execution.accounting()).toMatchObject({ active_files: 0, active_handles: 0 });
    expect(() => execution.operationStatus(operationId)).toThrow('unknown spill operation');
  });

  it('closes a reader handle that resolves after execution cleanup', async () => {
    const root = new FakeDirectory();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'late-reader',
      wakeOperation: () => undefined,
    });
    const [scopeId] = await completedOperation(execution, execution.startCreateScope());
    const [fileId, writerId] = await completedOperation(
      execution,
      execution.startCreateWriter(scopeId),
    );
    execution.write(writerId, new Uint8Array([1]), 0);
    execution.close(writerId);
    const executionDirectory = root.directories
      .get('axon-spill')
      ?.directories.get('v1')
      ?.directories.get('late-reader');
    const file = executionDirectory?.files.get('spill-1');
    if (!file) throw new Error('spill file missing');
    file.deferNextAccessHandle();
    const operationId = execution.startOpenReader(fileId);
    await Promise.resolve();

    const finishPromise = execution.finish();
    await Promise.resolve();
    expect(execution.operationErrorKind(operationId)).toBe(SPILL_ERROR_UNAVAILABLE);
    const deferred = file.deferredAccessHandle;
    if (!deferred) throw new Error('reader handle was not deferred');
    const lateHandle = new FakeAccessHandle(file);
    deferred.resolve(lateHandle);
    await finishPromise;
    execution.releaseOperation(operationId);

    expect(lateHandle.closed).toBe(true);
    expect(execution.accounting()).toMatchObject({ active_files: 0, active_handles: 0 });
  });

  it('leaves no handles or namespaces after repeated cancellation during writer acquisition', async () => {
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name.startsWith('spill-')) file.deferNextAccessHandle();
      return file;
    });

    for (let iteration = 0; iteration < 10; iteration += 1) {
      const namespace = `cancelled-${iteration}`;
      const execution = await beginOpfsSpillExecution({
        getRoot: async () => root,
        maxBytes: 64,
        randomId: () => namespace,
        wakeOperation: () => undefined,
      });
      const [scopeId] = await completedOperation(execution, execution.startCreateScope());
      const operationId = execution.startCreateWriter(scopeId);
      await Promise.resolve();
      const version = root.directories.get('axon-spill')?.directories.get('v1');
      const file = version?.directories.get(namespace)?.files.get('spill-1');
      const deferred = file?.deferredAccessHandle;
      if (!file || !deferred) throw new Error('writer handle was not deferred');
      await vi.waitFor(() => expect(file.accessHandleOpenCalls).toBe(1));

      const finishPromise = execution.finish();
      const lateHandle = new FakeAccessHandle(file);
      deferred.resolve(lateHandle);
      await finishPromise;
      execution.releaseOperation(operationId);

      expect(lateHandle.closed).toBe(true);
      expect(execution.accounting()).toMatchObject({ active_files: 0, active_handles: 0 });
      expect(version?.directories.has(namespace)).toBe(false);
      unregisterOpfsSpillExecution(execution.id);
    }
  });

  it('closes the lease and removes the namespace when setup fails', async () => {
    const root = new FakeDirectory((name) => {
      const file = new FakeFile();
      if (name === 'lease') file.flushError = new Error('injected lease flush failure');
      return file;
    });

    await expect(
      beginOpfsSpillExecution({
        getRoot: async () => root,
        maxBytes: 64,
        randomId: () => 'failed-setup',
        wakeOperation: () => undefined,
      }),
    ).rejects.toThrow('injected lease flush failure');

    const version = root.directories.get('axon-spill')?.directories.get('v1');
    expect(version?.directories.has('failed-setup')).toBe(false);
    expect(version?.removed).toContain('failed-setup');
  });

  it('keeps cleanup accounting truthful when namespace deletion fails and scavenges once', async () => {
    const root = new FakeDirectory();
    const execution = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'abandoned-cleanup',
      nowMs: () => 0,
      wakeOperation: () => undefined,
    });
    const [scopeId] = await completedOperation(execution, execution.startCreateScope());
    const [, writerId] = await completedOperation(execution, execution.startCreateWriter(scopeId));
    execution.write(writerId, new Uint8Array([1, 2, 3, 4]), 0);

    const version = root.directories.get('axon-spill')?.directories.get('v1');
    if (!version) throw new Error('version directory missing');
    version.removeError = new DOMException('injected cleanup failure', 'UnknownError');

    await expect(execution.finish()).rejects.toThrow('spill_storage/io_failure/delete_scope');
    expect(execution.accounting()).toMatchObject({
      active_bytes: 4,
      active_files: 1,
      active_handles: 0,
      files_deleted: 0,
      scopes_deleted: 0,
      abandoned_scopes: 1,
      error_operation: 'delete_scope',
      error_name: 'UnknownError',
    });
    expect(version.directories.has('abandoned-cleanup')).toBe(true);

    version.removeError = undefined;
    await expect(
      sweepStaleOpfsSpillNamespaces({
        getRoot: async () => root,
        nowMs: () => 60 * 60 * 1000 + 1,
      }),
    ).resolves.toBe(1);
    await expect(
      sweepStaleOpfsSpillNamespaces({
        getRoot: async () => root,
        nowMs: () => 60 * 60 * 1000 + 1,
      }),
    ).resolves.toBe(0);
  });

  it('derives the production and runtime caps without trusting quota estimates', () => {
    const mib = 1024 * 1024;
    expect(deriveProductionSpillCap(100 * mib)).toBe(128 * mib);
    expect(deriveProductionSpillCap(129 * mib)).toBe(192 * mib);
    expect(BROWSER_SPILL_CORPUS_MAX_OBSERVED_BYTES).toBe(459_408_216);
    expect(BROWSER_SPILL_PRODUCTION_CAP_BYTES).toBe(576 * mib);
    expect(
      deriveRuntimeSpillLimit(256 * mib, {
        quota: 800 * mib,
        usage: 400 * mib,
      }),
    ).toBe(200 * mib);
    expect(deriveRuntimeSpillLimit(256 * mib, {})).toBe(256 * mib);
  });

  it('reports capability and aggregate-only spill telemetry without identifiers', () => {
    const metadata = {
      response: {
        capabilities: { capabilities: {} },
        metrics: {},
      },
    };
    applyBrowserExternalMemoryTelemetry(
      metadata,
      { state: 'supported' },
      {
        storage_limit_bytes: 256,
        bytes_written: 64,
        bytes_read: 32,
        files_created: 2,
        active_bytes: 0,
        peak_active_bytes: 48,
        active_files: 0,
        active_handles: 1,
        files_deleted: 2,
        scopes_deleted: 1,
        abandoned_scopes: 0,
        merge_passes: 3,
      },
      128,
      96,
    );
    expect(metadata).toEqual({
      response: {
        capabilities: { capabilities: { browser_external_memory: 'supported' } },
        metrics: {
          spill_backend: 'opfs',
          spill_working_set_limit_bytes: 128,
          spill_peak_reservation_bytes: 96,
          spill_storage_limit_bytes: 256,
          spill_bytes_written: 64,
          spill_bytes_read: 32,
          spill_files_created: 2,
          spill_peak_active_bytes: 48,
          spill_active_files: 0,
          spill_merge_passes: 3,
          spill_cleanup_count: 1,
          spill_abandoned_cleanup_count: 0,
          spill_cleanup_files: 2,
          spill_cleanup_scopes: 1,
        },
      },
    });
    expect(JSON.stringify(metadata)).not.toContain('opaque');
  });

  it('serializes post-cleanup accounting on failed private terminals', () => {
    expect(
      privateOpfsSpillMetrics(
        {
          storage_limit_bytes: 576,
          bytes_written: 64,
          bytes_read: 0,
          files_created: 1,
          active_bytes: 64,
          peak_active_bytes: 64,
          active_files: 1,
          active_handles: 0,
          files_deleted: 0,
          scopes_deleted: 0,
          abandoned_scopes: 1,
          merge_passes: 0,
          error_operation: 'delete_scope',
          error_name: 'UnknownError',
        },
        128,
        96,
        'io_failure',
      ),
    ).toEqual({
      backend: 'opfs',
      storage_limit_bytes: '576',
      bytes_written: '64',
      bytes_read: '0',
      files_created: '1',
      peak_active_bytes: '64',
      active_files: '1',
      merge_passes: '0',
      cleanup_count: '0',
      abandoned_cleanup_count: '1',
      working_set_limit_bytes: '128',
      peak_reservation_bytes: '96',
      error_reason: 'io_failure',
    });
  });

  it('sweeps only stale namespaces whose exclusive lease is no longer held', async () => {
    const root = new FakeDirectory();
    const active = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'active-scope',
      nowMs: () => 0,
      wakeOperation: () => undefined,
    });
    const orphan = await beginOpfsSpillExecution({
      getRoot: async () => root,
      maxBytes: 64,
      randomId: () => 'orphan-scope',
      nowMs: () => 0,
      wakeOperation: () => undefined,
    });
    const version = root.directories.get('axon-spill')?.directories.get('v1');
    const orphanLease = version?.directories.get('orphan-scope')?.files.get('lease');
    orphanLease?.handles.at(-1)?.close();

    await expect(
      sweepStaleOpfsSpillNamespaces({
        getRoot: async () => root,
        nowMs: () => 60 * 60 * 1000 + 1,
      }),
    ).resolves.toBe(1);
    expect(version?.directories.has('active-scope')).toBe(true);
    expect(version?.directories.has('orphan-scope')).toBe(false);

    await active.finish();
    unregisterOpfsSpillExecution(orphan.id);
  });
});
