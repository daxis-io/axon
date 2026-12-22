import { spawn } from 'node:child_process';
import { EventEmitter, once } from 'node:events';
import { readFileSync } from 'node:fs';

import { afterEach, expect, test, vi } from 'vitest';

import {
  classifyFailure,
  createRecorder,
  isKnownTitle,
  parseRunnerMemory,
  type EvidenceIo,
} from '../tests/support/webkit-failure-evidence.ts';
import { closeOwnedBrowser, crashPage } from '../tests/webkit-failure-evidence/force.ts';

afterEach(() => vi.restoreAllMocks());

const SECRET = 'SENTINEL_SECRET';
const DIGEST = 'a'.repeat(64);
const failed = {
  file: '/work/canonical-checkpoint-worker.spec.ts',
  line: 7,
  title: 'keeps the previous table through failed and cancelled checkpoint replacements',
  testId: '0123456789abcdef0123-0123456789abcdef0123',
  retry: 0,
  status: 'failed' as const,
  expectedStatus: 'passed' as const,
  errors: [{ message: 'page.evaluate: Target crashed' }],
  outputPath: (name: string) => `/out/${name}`,
};

function memoryIo(overrides: Partial<EvidenceIo> = {}) {
  const written: string[] = [];
  const logged: string[] = [];
  const io: EvidenceIo = {
    readText: async () => '',
    digest: async () => DIGEST,
    write: async (_path, body) => void written.push(body),
    log: (line) => void logged.push(line),
    ...overrides,
  };
  return { io, written, logged };
}

class FakeBrowser extends EventEmitter {
  version = () => '26.5';
}
class FakeContext extends EventEmitter {
  page = new EventEmitter();
  fakeBrowser = new FakeBrowser();
  pages = () => [this.page];
  browser = () => this.fakeBrowser;
  close = async () => {
    this.page.emit('close');
    this.emit('close');
    this.fakeBrowser.emit('disconnected');
  };
}

test('keeps only the known shape of a WASM null-reference trap', () => {
  expect(
    classifyFailure(
      `Error: page.evaluate: AxonWorkerError: child worker crashed (runtime): RuntimeError: access to a null reference (evaluating 'wasm.wasm_bindgen__convert__closures_____invoke__hc44a412ca834233f(arg0, arg1, arg2)') at https://user:${SECRET}@127.0.0.1:5173/src/wasm/axon_web_wasm.js:824:83?X-Amz-Signature=abc`,
    ),
  ).toEqual({
    kind: 'wasm-null-reference',
    worker_crashed: true,
    wasm_export: 'wasm_bindgen__convert__closures_____invoke__hc44a412ca834233f',
    glue_location: '824:83',
  });
});

test.each([
  [
    'page.goto: WebKit encountered an internal error\nnavigating to "https://x/?token=s"',
    'webkit-internal-error',
  ],
  ['page.evaluate: Target page, context or browser has been closed', 'target-closed'],
  ['page.evaluate: Target crashed', 'target-crashed'],
  ['page.goto: Page crashed', 'target-crashed'],
  [
    'browserType.launchPersistentContext: Target page, context or browser has been closed',
    'browser-launch-failed',
  ],
  ['RuntimeError: Out of bounds memory access', 'wasm-out-of-bounds'],
  ['RuntimeError: Unreachable code should not be executed', 'wasm-unreachable'],
  ['RangeError: Out of memory', 'out-of-memory'],
  ['Test timeout of 60000ms exceeded.', 'timeout'],
  ['Authorization: Bearer secret', 'other'],
  [`wasm.wasm_bindgen__${SECRET}(arg0)`, 'other'],
])('reduces %j to %s', (message, kind) => {
  expect(classifyFailure(message)).toEqual({ kind, worker_crashed: false });
});

test('reads only the runner memory counters that identify pressure or an OOM kill', () => {
  expect(
    parseRunnerMemory(
      'MemTotal:       16373452 kB\nMemAvailable:    812345 kB\nSwapFree:    1024 kB\n',
      'nr_free_pages 12\noom_kill 3\n',
    ),
  ).toEqual({ available_kib: 812345, swap_free_kib: 1024, oom_kills: 3 });
  expect(parseRunnerMemory('', '')).toEqual({});
});

test('knows every case title in the two suites, so a rename cannot silently lose identity', () => {
  const samples: Record<string, string> = {
    fixtureName: 'canonical-checkpoint-v2-inline',
    invalidAuthority: 'off-root-url',
    label: ' (writer-4)',
    provider: 'r2',
  };
  const titles = (file: string) =>
    [
      ...readFileSync(new URL(`../tests/${file}`, import.meta.url), 'utf8').matchAll(
        /^\s*test\((['`])(.+?)\1, async/gm,
      ),
    ].map((match) => match[2]!.replace(/\$\{(\w+)\}/g, (_, name: string) => samples[name]!));
  const checkpoint = [
    ...titles('canonical-checkpoint-worker.spec.ts'),
    ...titles('canonical-checkpoint-multipart.spec.ts'),
  ];
  const editor = titles('editor-smoke.spec.ts').filter((title) =>
    /opens a local Kernel sidecar|keeps a local Delta folder open after refusing|connects public (r2|gcs|s3) through Kernel/.test(
      title,
    ),
  );
  expect(checkpoint).toHaveLength(7);
  expect(editor).toHaveLength(3);
  expect([...checkpoint, ...editor].filter((title) => !isKnownTitle(title))).toEqual([]);
});

test('labels the build digest as expected and never claims to know the loaded WASM', async () => {
  const { io, written } = memoryIo();
  const recorder = createRecorder({ io });
  recorder.begin();
  await recorder.capture(failed);
  expect(JSON.parse(written[0]!).wasm).toEqual({
    expected_build_sha256: DIGEST,
    loaded_sha256: 'unknown',
  });
});

test('replaces unlisted identity and malformed fields instead of copying them', async () => {
  const { io, written, logged } = memoryIo({ digest: async () => SECRET });
  const recorder = createRecorder({ io });
  recorder.begin();
  const context = new FakeContext();
  context.fakeBrowser.version = () => SECRET;
  recorder.observe(context);
  await recorder.capture({
    ...failed,
    file: `/work/${SECRET}.ts`,
    title: `https://user:${SECRET}@example.test/`,
    testId: SECRET,
    errors: [{ message: `Authorization: Bearer ${SECRET}` }],
  });
  expect(written[0]! + logged[0]!).not.toContain(SECRET);
  const evidence = JSON.parse(written[0]!);
  expect(evidence.case).toEqual({
    file: 'unlisted',
    line: 7,
    title: 'unlisted',
    test_id: null,
    retry: 0,
  });
  expect(evidence.wasm.expected_build_sha256).toBeNull();
  expect(evidence.browser_version).toBeNull();
});

test('bounds events as they arrive and counts what it dropped', async () => {
  const { io, written } = memoryIo();
  const recorder = createRecorder({ io });
  recorder.begin();
  const context = new FakeContext();
  recorder.observe(context);
  for (let i = 0; i < 1_000; i++) context.page.emit('crash');
  expect(recorder.events()).toHaveLength(20);
  await recorder.capture(failed);
  const evidence = JSON.parse(written[0]!);
  expect(evidence.events).toHaveLength(20);
  expect(evidence.events_dropped).toBe(980);
});

test('separates losing a persistent context from closing it', async () => {
  const context = new FakeContext();
  const browserType = {
    executablePath: () => '/browser',
    launchPersistentContext: async () => context,
  };
  const recorder = createRecorder({ io: memoryIo().io });
  const restore = recorder.watchPersistentLaunches(browserType);
  recorder.begin();
  expect(await browserType.launchPersistentContext()).toBe(context);
  await context.close();
  expect(recorder.events().map((event) => event.type)).toEqual(['context-close-requested']);

  recorder.begin();
  const fixtureOwned = new FakeContext();
  recorder.observe(fixtureOwned);
  recorder.release(fixtureOwned);
  await fixtureOwned.close();
  expect(recorder.events()).toEqual([]);

  recorder.begin();
  const lost = new FakeContext();
  recorder.observe(lost);
  lost.page.emit('crash');
  lost.page.emit('close');
  lost.emit('close');
  lost.fakeBrowser.emit('disconnected');
  expect(recorder.events().map((event) => event.type)).toEqual([
    'page-crash',
    'page-close',
    'context-close',
    'browser-disconnected',
  ]);
  restore();
});

test('records how an owned browser child exited, and ignores other children', async () => {
  const recorder = createRecorder({ io: memoryIo().io, executablePath: process.execPath });
  recorder.begin();
  const other = spawn('/bin/sh', ['-c', 'exit 3']);
  recorder.onChildProcess({ process: other });
  await once(other, 'exit');
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)']);
  recorder.onChildProcess({ process: child });
  await once(child, 'spawn');
  child.kill('SIGKILL');
  await once(child, 'exit');
  expect(recorder.events()).toEqual([
    { type: 'browser-exit', at_ms: expect.any(Number), exit_code: null, signal: 'SIGKILL' },
  ]);
});

const boom = () => {
  throw new Error(SECRET);
};
test.each<[string, Partial<EvidenceIo>, number]>([
  ['runner memory is unavailable', { readText: async () => boom() }, 1],
  ['the digest input is unreadable', { digest: async () => boom() }, 1],
  ['a probe throws synchronously', { readText: boom, digest: boom }, 1],
  ['the log fails', { log: boom }, 1],
  ['the output file cannot be written', { write: async () => boom() }, 0],
])('still completes when %s', async (_name, overrides, files) => {
  const { io, written } = memoryIo(overrides);
  const recorder = createRecorder({ io });
  expect(() => recorder.begin()).not.toThrow();
  await expect(recorder.capture(failed)).resolves.toBeUndefined();
  expect(written).toHaveLength(files);
});

test('does not hang teardown when every probe and sink hangs', async () => {
  const never = () => new Promise<never>(() => {});
  const { io, logged } = memoryIo({ readText: never, digest: never, write: never });
  const recorder = createRecorder({ io, probeTimeoutMs: 20 });
  recorder.begin();
  const startedAt = Date.now();
  await recorder.capture(failed);
  expect(Date.now() - startedAt).toBeLessThan(1_000);
  expect(logged).toHaveLength(1);
});

test('observing a context that cannot be observed does not fail the case', async () => {
  const recorder = createRecorder({ io: memoryIo().io });
  recorder.begin();
  expect(() => recorder.observe({})).not.toThrow();
  const launchError = new Error('launch failed');
  const browserType = { launchPersistentContext: async () => Promise.reject(launchError) };
  const restore = recorder.watchPersistentLaunches(browserType);
  await expect(browserType.launchPersistentContext()).rejects.toBe(launchError);
  restore();
  expect(() => recorder.watchPersistentLaunches(undefined as never)()).not.toThrow();
});

test('writes nothing for a case that ended as expected', async () => {
  const { io, written, logged } = memoryIo();
  const recorder = createRecorder({ io });
  recorder.begin();
  await recorder.capture({ ...failed, status: 'passed' });
  expect([...written, ...logged]).toEqual([]);
});

test('forcing a loss without a target fails clearly and signals nothing', async () => {
  const kill = vi.spyOn(process, 'kill').mockImplementation(() => true);
  await expect(closeOwnedBrowser({ browser: () => null } as never)).rejects.toThrow(
    'no owned browser',
  );
  await expect(crashPage({} as never, 'webkit')).rejects.toThrow('no WebKit page session');
  expect(kill).not.toHaveBeenCalled();
});
