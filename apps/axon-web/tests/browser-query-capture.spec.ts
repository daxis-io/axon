import { afterEach, expect, it, vi } from 'vitest';
import { installQueryCapture } from './browser-query-capture.ts';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

class TestWorker extends EventTarget {
  postMessage() {}
  emit(value: unknown) {
    this.dispatchEvent(new MessageEvent('message', { data: value }));
  }
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

it('rejects reused and overlapping qualification output paths before Playwright can clear evidence', async () => {
  const root = mkdtempSync(join(tmpdir(), 'axon-capture-config-'));
  for (const name of ['dist', 'fixture', 'retained']) mkdirSync(join(root, name));
  symlinkSync(join(root, 'dist'), join(root, 'alias'));
  const sentinel = join(root, 'retained', 'sentinel');
  writeFileSync(sentinel, 'preserve');
  for (const [key, value] of Object.entries({
    AXON_QUALIFY_DIST: join(root, 'dist'),
    AXON_CHECKPOINT_TAIL_FIXTURE: join(root, 'fixture'),
    AXON_QUALIFY_HTTP_RECEIPTS: join(root, 'http.jsonl'),
    AXON_QUALIFY_CHECKPOINT_TAIL: '1',
    AXON_QUALIFY_CAPTURE_IPC: '1',
    PLAYWRIGHT_BASE_URL: 'http://127.0.0.1:4189',
  }))
    vi.stubEnv(key, value);
  try {
    vi.stubEnv('TEST_WORKER_INDEX', '0');
    const send = process.send;
    process.send = undefined;
    try {
      vi.stubEnv('AXON_QUALIFY_OUTPUT', join(root, 'retained'));
      vi.resetModules();
      await expect(import('../playwright.qualification.config.ts')).rejects.toThrow();
      expect(readFileSync(sentinel, 'utf8')).toBe('preserve');
    } finally {
      process.send = send;
      vi.stubEnv('TEST_WORKER_INDEX', undefined);
    }
    for (const output of ['retained', 'dist', 'dist/new', 'fixture/new', 'alias/new', '.']) {
      vi.stubEnv('AXON_QUALIFY_OUTPUT', join(root, output));
      vi.resetModules();
      await expect(import('../playwright.qualification.config.ts')).rejects.toThrow();
      expect(readFileSync(sentinel, 'utf8')).toBe('preserve');
    }
    vi.stubEnv('AXON_QUALIFY_OUTPUT', join(root, 'new-results'));
    vi.stubEnv('AXON_QUALIFY_HTTP_RECEIPTS', join(root, 'fixture', 'new-receipt'));
    vi.resetModules();
    await expect(import('../playwright.qualification.config.ts')).rejects.toThrow();
    vi.stubEnv('AXON_QUALIFY_HTTP_RECEIPTS', join(root, 'http.jsonl'));
    vi.resetModules();
    expect((await import('../playwright.qualification.config.ts')).default.outputDir).toBe(
      join(root, 'new-results'),
    );
  } finally {
    vi.unstubAllEnvs();
    rmSync(root, { recursive: true });
  }
});

function setup(maxBytes = 8, maxEvents = 20) {
  class Worker extends TestWorker {}
  vi.stubGlobal('Worker', Worker);
  vi.stubGlobal('window', {});
  const capture = installQueryCapture({ captureIpc: true, maxBytes, maxEvents });
  const worker = new Worker();
  worker.addEventListener('message', () => {});
  return { capture, worker };
}

it('captures complete IPC in both delivery modes without replacing Worker or mutating messages', () => {
  const { capture, worker } = setup();
  const bytes = new Uint8Array([0, 255, 2]);
  const value = {
    arrow_ipc_chunk: { request_id: 'q', sequence: 0, byte_offset: 0, byte_length: 3, bytes },
  };
  worker.emit(value);
  worker.emit({
    success: {
      request_id: 'q',
      result: { delivery: 'chunked_buffers', byte_length: 3, chunk_count: 1 },
    },
  });
  const first = capture.take();
  expect(first.errors).toEqual([]);
  expect(first.frames).toHaveLength(2);
  expect(first.frames[0].ipc_base64).toBe('AP8C');
  expect(first.frames[0].message).toEqual({
    arrow_ipc_chunk: { request_id: 'q', sequence: 0, byte_offset: 0, byte_length: 3 },
  });
  expect(value.arrow_ipc_chunk.bytes).toBe(bytes);
  expect(capture.retainedBytes()).toBe(0);
  expect(capture.take().frames).toEqual([]);
  worker.emit({
    success: {
      request_id: 'q2',
      result: { delivery: 'single_buffer', bytes, byte_length: 3, chunk_count: 1 },
    },
  });
  expect(capture.take().frames[0].ipc_base64).toBe('AP8C');
});

it('keeps worker identity and timestamps and observes each message once', () => {
  const { capture, worker } = setup();
  worker.addEventListener('message', () => {});
  const other = new Worker('unused');
  other.addEventListener('message', () => {});
  worker.emit({ progress: { context: { request_id: 'q' }, stage: 'finished' } });
  (other as unknown as TestWorker).emit({
    error: { request_id: 'q', error: { code: 'execution_failed' } },
  });
  const { frames } = capture.take();
  expect(frames).toHaveLength(2);
  expect(frames[0].worker).not.toBe(frames[1].worker);
  expect(frames.every((f) => Number.isFinite(f.at_ms))).toBe(true);
});

it('fails closed on capture overflow and releases every binary reference on take', () => {
  const { capture, worker } = setup(2, 1);
  worker.emit({ arrow_ipc_chunk: { request_id: 'q', bytes: new Uint8Array(3) } });
  worker.emit({ progress: { context: { request_id: 'q' }, stage: 'finished' } });
  worker.emit({ success: { request_id: 'q' } });
  const result = capture.take();
  expect(result.errors).toContain('capture byte limit exceeded');
  expect(result.errors).toContain('capture event limit exceeded');
  expect(capture.retainedBytes()).toBe(0);
  expect(capture.take()).toEqual({ frames: [], errors: [] });
});

it('leaves legacy terminal capture available without retaining IPC when instrumentation is off', () => {
  class Worker extends TestWorker {}
  vi.stubGlobal('Worker', Worker);
  vi.stubGlobal('window', {});
  const capture = installQueryCapture({ captureIpc: false, maxBytes: 8, maxEvents: 20 });
  const worker = new Worker();
  worker.addEventListener('message', () => {});
  worker.emit({ arrow_ipc_chunk: { bytes: new Uint8Array(3) } });
  worker.emit({ success: { request_id: 'q' } });
  expect(capture.retainedBytes()).toBe(0);
  expect((window as unknown as Record<string, unknown[]>).__axonQueryTerminalCapture).toHaveLength(
    1,
  );
  expect(capture.take().frames).toEqual([]);
  expect((window as unknown as Record<string, unknown[]>).__axonQueryTerminalCapture).toHaveLength(
    0,
  );
});

it('bounds drain requests and correlates replies without retaining captured IPC', async () => {
  const { capture, worker } = setup();
  let replyPort: MessagePort | undefined;
  vi.spyOn(worker, 'postMessage').mockImplementation((...args: unknown[]) => {
    replyPort = (args[1] as MessagePort[])[0];
  });
  worker.emit({ success: { request_id: 'q' } });
  const workerId = capture.take().frames[0].worker;
  await expect(capture.requestDrain(workerId, 'invalid nonce')).rejects.toThrow();
  await expect(capture.requestDrain(128, 'valid')).rejects.toThrow();
  const first = capture.requestDrain(workerId, 'first');
  const firstPort = replyPort!;
  try {
    await expect(capture.requestDrain(workerId, 'second')).rejects.toThrow('probe already pending');
  } finally {
    firstPort.postMessage({ nonce: 'first', drained: true });
    firstPort.close();
    await first;
  }
  const stale = capture.requestDrain(workerId, 'fresh');
  replyPort!.postMessage({ nonce: 'stale', drained: true });
  replyPort!.close();
  await expect(stale).rejects.toThrow('invalid drain reply');
  vi.useFakeTimers();
  const missing = capture.requestDrain(workerId, 'missing');
  replyPort!.close();
  const rejected = expect(missing).rejects.toThrow('qualification drain timeout');
  await vi.advanceTimersByTimeAsync(6000);
  await rejected;
  expect(capture.retainedBytes()).toBe(0);
});

it('admits only exact overhead arms and rejects conflicting instrumentation', async () => {
  const root = mkdtempSync(join(tmpdir(), 'axon-overhead-config-'));
  for (const name of ['dist', 'fixture']) mkdirSync(join(root, name));
  for (const [key, value] of Object.entries({
    AXON_QUALIFY_DIST: join(root, 'dist'),
    AXON_CHECKPOINT_TAIL_FIXTURE: join(root, 'fixture'),
    AXON_QUALIFY_HTTP_RECEIPTS: join(root, 'http.jsonl'),
    AXON_QUALIFY_OUTPUT: join(root, 'results'),
    AXON_QUALIFY_CHECKPOINT_TAIL: '1',
    PLAYWRIGHT_BASE_URL: 'http://127.0.0.1:4189',
  }))
    vi.stubEnv(key, value);
  try {
    for (const [mode, capture, probe, sampler, valid] of [
      ['total-off', '0', '0', false, true],
      ['total-on', '1', '1', true, true],
      ['total-off', '1', '0', false, false],
      ['total-off', '0', '1', false, false],
      ['total-off', '0', '0', true, false],
      ['total-on', '0', '1', true, false],
      ['total-on', '1', '0', true, false],
      ['total-on', '1', '1', false, false],
      ['misspelled', '1', '1', true, false],
      [undefined, '0', '0', false, false],
    ] as const) {
      vi.stubEnv('AXON_QUALIFY_OVERHEAD_MODE', mode);
      vi.stubEnv('AXON_QUALIFY_CAPTURE_IPC', capture);
      vi.stubEnv('AXON_QUALIFY_PROBE', probe);
      vi.stubEnv('AXON_QUALIFICATION_MARKERS', sampler ? join(root, 'markers') : undefined);
      vi.stubEnv('AXON_QUALIFICATION_ACKS', sampler ? join(root, 'acks') : undefined);
      vi.resetModules();
      const config = import('../playwright.qualification.config.ts');
      if (valid) expect((await config).default.retries).toBe(0);
      else await expect(config).rejects.toThrow();
    }
  } finally {
    vi.unstubAllEnvs();
    rmSync(root, { recursive: true });
  }
});
