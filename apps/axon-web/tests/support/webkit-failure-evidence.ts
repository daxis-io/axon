import { createHash } from 'node:crypto';
import type { ChildProcess } from 'node:child_process';
import { subscribe, unsubscribe } from 'node:diagnostics_channel';
import { createReadStream } from 'node:fs';
import { readFile, writeFile } from 'node:fs/promises';
import { basename } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

import { test as base, type TestInfo } from '@playwright/test';

import {
  createFolderTiming,
  untimedFolders,
  type FolderSteps,
  type ObservablePage,
} from './webkit-folder-timing.ts';

export { expect } from '@playwright/test';

// When a WebKit case fails, Playwright reports a crashed page, a closed page and a dead browser with
// the same "has been closed" error. With AXON_WEBKIT_FAILURE_EVIDENCE=1 this records which one it was
// in webkit-failure.json, inside the case's output directory. Every field is a fixed label, a number
// or a strictly matched identifier; raw messages, URLs, browser output and environment never reach it.
//
// A case that uses the `folders` fixture also gets the timing of its folder selections. A failure keeps
// it in webkit-failure.json; a passing case writes webkit-folder-timing.json, for comparison.
//
// Recording is best effort: no failure or hang in here may change whether a case runs or how it ends.

const BUILD_WASM_PATH = fileURLToPath(
  new URL('../../src/wasm/axon_web_wasm_bg.wasm', import.meta.url),
);
const MAX_ENTRIES = 20;
const FOLDER_SETUP_TIMEOUT_MS = 1_500;
const MAX_MESSAGE_LENGTH = 20_000;

const KNOWN_FILES = [
  'canonical-checkpoint-worker.spec.ts',
  'canonical-checkpoint-multipart.spec.ts',
  'editor-smoke.spec.ts',
];
const KNOWN_TITLES = [
  /^cancels checkpoint CPU work through the SDK and preserves the previous table$/,
  /^keeps the previous table through failed and cancelled checkpoint replacements$/,
  /^opens checkpoint-required Latest and exact versions through the served browser worker$/,
  /^rejects checkpoint (?:negative-version|off-root-url|oversized-object) before reading objects$/,
  /^rejects a V2 sidecar checkpoint with a present inline action and null path$/,
  /^opens canonical-checkpoint-(?:multipart|partitioned|v2-(?:classic|inline|json-inline|sidecar|json-sidecar|parquet-sidecar-tail|json-sidecar-tail|json-multi-sidecar-tail)) without earlier JSON commits in the served worker$/,
  /^cancels a checkpoint open while a sidecar fetch is pending$/,
  /^opens a local Kernel sidecar snapshot through the editor$/,
  /^keeps a local Delta folder open after refusing another folder$/,
  /^connects public (?:r2|gcs|s3) through Kernel(?: \((?:v38|writer-[456]|nonadditive|changed_options|duplicate_options|duplicate_metadata)\))?$/,
];

export const isKnownTitle = (title: string) => KNOWN_TITLES.some((known) => known.test(title));

// First match wins, so specific causes come before the generic ones.
const FAILURE_KINDS = [
  ['wasm-null-reference', /access to a null reference/i],
  ['wasm-out-of-bounds', /out of bounds (?:memory|table|call)/i],
  ['wasm-unreachable', /unreachable code should not be executed/i],
  ['out-of-memory', /out of memory/i],
  ['browser-launch-failed', /browserType\.launch(?:PersistentContext)?:/],
  ['webkit-internal-error', /WebKit encountered an internal error/],
  ['target-crashed', /(?:target|page) crashed/i],
  ['target-closed', /target page, context or browser has been closed/i],
  ['timeout', /timeout of \d+ms exceeded/i],
] as const;

export function classifyFailure(raw: string) {
  const message = raw.slice(0, MAX_MESSAGE_LENGTH);
  const wasmExport = /\bwasm\.(wasm_bindgen__convert__closures_____invoke__h[0-9a-f]{16})\(/.exec(
    message,
  )?.[1];
  const glueLocation = /\/axon_web_wasm\.js:(\d{1,7}:\d{1,7})\b/.exec(message)?.[1];
  return {
    kind: FAILURE_KINDS.find(([, pattern]) => pattern.test(message))?.[0] ?? 'other',
    worker_crashed: /child worker crashed/.test(message),
    ...(wasmExport ? { wasm_export: wasmExport } : {}),
    ...(glueLocation ? { glue_location: glueLocation } : {}),
  };
}

export function parseRunnerMemory(meminfo: string, vmstat: string) {
  const read = (key: string, source: string, pattern: RegExp) => {
    const value = pattern.exec(source)?.[1];
    return value === undefined ? {} : { [key]: Number(value) };
  };
  return {
    ...read('available_kib', meminfo, /^MemAvailable:\s+(\d+) kB$/m),
    ...read('swap_free_kib', meminfo, /^SwapFree:\s+(\d+) kB$/m),
    ...read('oom_kills', vmstat, /^oom_kill (\d+)$/m),
  };
}

export type EvidenceIo = {
  readText(path: string): Promise<string>;
  digest(path: string): Promise<string>;
  write(path: string, body: string): Promise<void>;
  log(line: string): void;
};

const nodeIo: EvidenceIo = {
  readText: (path) => readFile(path, 'utf8'),
  digest: async (path) => {
    const hash = createHash('sha256');
    await pipeline(createReadStream(path), hash);
    return hash.digest('hex');
  },
  write: (path, body) => writeFile(path, body),
  log: (line) => console.log(line),
};

type Emitter = { on(event: string, listener: (value: never) => void): unknown };
type ObservedContext = Emitter & {
  pages(): Emitter[];
  browser(): (Emitter & { version(): string }) | null;
  close(...args: never[]): Promise<void>;
};
type FailedCase = Pick<
  TestInfo,
  'file' | 'line' | 'title' | 'testId' | 'retry' | 'status' | 'expectedStatus' | 'outputPath'
> & { errors: { message?: string }[] };

type EvidenceEvent = {
  type:
    | 'page-crash'
    | 'page-close'
    | 'context-close-requested'
    | 'context-close'
    | 'browser-disconnected'
    | 'browser-exit';
  at_ms: number;
  exit_code?: number | null;
  signal?: string | null;
};

function attempt<T>(action: () => T): T | undefined {
  try {
    return action();
  } catch {
    return undefined;
  }
}

const matched = (pattern: RegExp, value: string | null | undefined) =>
  pattern.exec(value ?? '')?.[0] ?? null;

export function createRecorder({
  io = nodeIo,
  executablePath,
  probeTimeoutMs = 1_500,
}: { io?: EvidenceIo; executablePath?: string; probeTimeoutMs?: number } = {}) {
  let startedAt = performance.now();
  const elapsed = () => Math.round(performance.now() - startedAt);
  let folders: ReturnType<typeof createFolderTiming> | undefined;
  let events: EvidenceEvent[] = [];
  let dropped = 0;
  let browserVersion: string | null = null;
  let memoryAtStart: Promise<object> = Promise.resolve({});
  // Contexts being closed on purpose. What follows from that is teardown, not evidence.
  const closing = new WeakSet<object>();

  async function probe<T>(action: () => Promise<T>, fallback: T): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        action(),
        new Promise<T>((resolve) => {
          timer = setTimeout(resolve, probeTimeoutMs, fallback);
        }),
      ]);
    } catch {
      return fallback;
    } finally {
      clearTimeout(timer);
    }
  }

  const runnerMemory = () =>
    probe<object>(
      async () =>
        parseRunnerMemory(await io.readText('/proc/meminfo'), await io.readText('/proc/vmstat')),
      {},
    );

  function record(event: Omit<EvidenceEvent, 'at_ms'>) {
    if (events.length >= MAX_ENTRIES) dropped++;
    else events.push({ ...event, at_ms: elapsed() });
  }

  function observe(observed: object) {
    attempt(() => {
      const context = observed as ObservedContext;
      const on = (target: Emitter, name: string, type: EvidenceEvent['type']) =>
        target.on(name, () => {
          if (!closing.has(context)) record({ type });
        });
      const observePage = (page: Emitter) => {
        on(page, 'crash', 'page-crash');
        on(page, 'close', 'page-close');
      };
      context.pages().forEach(observePage);
      context.on('page', observePage);
      on(context, 'close', 'context-close');
      const browser = context.browser();
      if (browser) {
        browserVersion = matched(/^\d[\d.]{0,20}$/, browser.version());
        on(browser, 'disconnected', 'browser-disconnected');
      }
      const close = context.close;
      context.close = (...args) => {
        if (!closing.has(context)) record({ type: 'context-close-requested' });
        closing.add(context);
        return close.apply(context, args);
      };
    });
  }

  async function collect(testCase: FailedCase) {
    // The pipe can close just before Node reports how the process ended.
    const has = (type: EvidenceEvent['type']) => events.some((event) => event.type === type);
    for (let i = 0; i < 20 && has('browser-disconnected') && !has('browser-exit'); i++) {
      await delay(50);
    }
    const [memoryStart, memoryFailure, digest] = await Promise.all([
      memoryAtStart,
      runnerMemory(),
      probe<string | null>(() => io.digest(BUILD_WASM_PATH), null),
    ]);
    const file = basename(testCase.file);
    const evidence = {
      schema_version: 3,
      case: {
        file: KNOWN_FILES.includes(file) ? file : 'unlisted',
        line: testCase.line,
        title: isKnownTitle(testCase.title) ? testCase.title : 'unlisted',
        test_id: matched(/^[0-9a-f]{20}-[0-9a-f]{20}$/, testCase.testId),
        retry: testCase.retry,
      },
      status: testCase.status,
      duration_ms: elapsed(),
      commit: matched(/^[0-9a-f]{40}$/, process.env.GITHUB_SHA),
      run: {
        id: matched(/^\d{1,20}$/, process.env.GITHUB_RUN_ID),
        attempt: matched(/^\d{1,5}$/, process.env.GITHUB_RUN_ATTEMPT),
      },
      wasm: {
        // The local build output the dev server is configured to serve. It is not proof of what the
        // browser loaded, or that it loaded anything; nothing here observes the loaded bytes.
        expected_build_sha256: matched(/^[0-9a-f]{64}$/, digest),
        loaded_sha256: 'unknown',
      },
      browser_version: browserVersion,
      // Playwright's build of the browser, taken from its install directory.
      browser_revision: matched(/(?<=[\\/])webkit-\d{1,8}(?=[\\/])/, executablePath),
      failures: testCase.errors
        .slice(0, MAX_ENTRIES)
        .map((error) => classifyFailure(error.message ?? '')),
      events,
      events_dropped: dropped,
      runner_memory: { start: memoryStart, failure: memoryFailure },
      ...(folders ? { folder_timing: folders.report() } : {}),
    };
    const [label, name] =
      testCase.status === testCase.expectedStatus
        ? ['webkit folder timing', 'webkit-folder-timing.json']
        : ['webkit failure evidence', 'webkit-failure.json'];
    attempt(() => io.log(`${label} ${JSON.stringify(evidence)}`));
    await probe(
      () => io.write(testCase.outputPath(name), `${JSON.stringify(evidence, null, 2)}\n`),
      undefined,
    );
  }

  return {
    events: () => events,
    begin() {
      startedAt = performance.now();
      folders?.retire();
      folders = undefined;
      events = [];
      dropped = 0;
      browserVersion = null;
      memoryAtStart = runnerMemory();
    },
    observe,
    release: (context: object) => void closing.add(context),
    onChildProcess(message: unknown) {
      attempt(() => {
        const child = (message as { process: ChildProcess }).process;
        child.once('exit', (exitCode, signal) => {
          if (!executablePath || child.spawnfile !== executablePath) return;
          record({
            type: 'browser-exit',
            exit_code: exitCode,
            signal: matched(/^SIG[A-Z0-9]{1,10}$/, signal),
          });
        });
      });
    },
    // The checkpoint specs launch a persistent context themselves, with or without a `page` fixture.
    watchPersistentLaunches(browserType: object): () => void {
      const target = browserType as {
        launchPersistentContext(...args: unknown[]): Promise<ObservedContext>;
      };
      return (
        attempt(() => {
          const launch = target.launchPersistentContext;
          target.launchPersistentContext = async (...args) => {
            const context = await launch.apply(target, args);
            observe(context);
            return context;
          };
          return () => {
            target.launchPersistentContext = launch;
          };
        }) ?? (() => {})
      );
    },
    // Waits for a bounded time. A setup that is still running then is retired: it adds no marks, and
    // removes whatever it manages to register later.
    async traceFolders(page: ObservablePage, setupTimeoutMs = FOLDER_SETUP_TIMEOUT_MS) {
      const timing = createFolderTiming(elapsed);
      folders = timing;
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([
        timing.observe(page),
        new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            timing.retire('timed-out');
            resolve();
          }, setupTimeoutMs);
        }),
      ]);
      clearTimeout(timer);
      return timing;
    },
    async capture(testCase: FailedCase) {
      if (testCase.status === testCase.expectedStatus && !folders) return;
      await collect(testCase).catch(() => {});
    },
  };
}

type Recorder = ReturnType<typeof createRecorder>;

// The engine is a parameter only so that the self-check can drive this on a machine without WebKit.
export function createEvidenceTest(
  engine: 'webkit' | 'chromium',
  folderSetupTimeoutMs = FOLDER_SETUP_TIMEOUT_MS,
) {
  return base.extend<
    { webkitFailureEvidence: void; folders: FolderSteps },
    { webkitRecorder: Recorder | undefined }
  >({
    // Worker scoped so that it is listening before Playwright starts any browser.
    webkitRecorder: [
      async ({ playwright, browserName }, use) => {
        if (process.env.AXON_WEBKIT_FAILURE_EVIDENCE !== '1' || browserName !== engine) {
          await use(undefined);
          return;
        }
        const browserType = playwright[browserName];
        const recorder = createRecorder({
          executablePath: attempt(() => browserType.executablePath()),
        });
        const restore = recorder.watchPersistentLaunches(browserType);
        attempt(() => subscribe('child_process', recorder.onChildProcess));
        await use(recorder);
        attempt(() => unsubscribe('child_process', recorder.onChildProcess));
        restore();
      },
      { scope: 'worker', auto: true },
    ],

    webkitFailureEvidence: [
      async ({ webkitRecorder }, use, testInfo) => {
        webkitRecorder?.begin();
        await use();
        await webkitRecorder?.capture(testInfo);
      },
      { auto: true },
    ],

    // A fixture with its own timeout spends none of the case's. Setup always gives up before that
    // timeout, so it cannot fail the case either. The case's own limit stays as configured.
    folders: [
      async ({ page, webkitRecorder }, use) => {
        const timing = await webkitRecorder?.traceFolders(page, folderSetupTimeoutMs);
        await use(timing ?? untimedFolders);
        timing?.retire();
      },
      { timeout: folderSetupTimeoutMs + 5_000 },
    ],

    context: async ({ context, webkitRecorder }, use) => {
      webkitRecorder?.observe(context);
      await use(context);
      webkitRecorder?.release(context);
    },
  });
}

export const test = createEvidenceTest('webkit');
