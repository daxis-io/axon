import { createHash } from 'node:crypto';
import type { ChildProcess } from 'node:child_process';
import { subscribe, unsubscribe } from 'node:diagnostics_channel';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { basename } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

import { test as base, type Page } from '@playwright/test';

export { expect } from '@playwright/test';

// When a WebKit case fails, Playwright reports a crashed page, a closed page and a dead browser with
// the same "has been closed" error. With AXON_WEBKIT_FAILURE_EVIDENCE=1 this records which one it was
// in webkit-failure.json, inside the case's output directory. Every field is a fixed label, a number
// or a strictly matched identifier; raw messages, URLs, browser output and environment never reach it.

const WASM_PATH = fileURLToPath(new URL('../../src/wasm/axon_web_wasm_bg.wasm', import.meta.url));
const MAX_ENTRIES = 20;

// First match wins, so specific causes come before the generic ones.
const FAILURE_KINDS = [
  ['wasm-null-reference', /access to a null reference/i],
  ['wasm-out-of-bounds', /out of bounds (?:memory|table|call)/i],
  ['wasm-unreachable', /unreachable code should not be executed/i],
  ['out-of-memory', /out of memory/i],
  ['webkit-internal-error', /WebKit encountered an internal error/],
  ['target-crashed', /(?:target|page) crashed/i],
  ['target-closed', /target page, context or browser has been closed/i],
  ['timeout', /timeout of \d+ms exceeded/i],
] as const;

export function classifyFailure(message: string) {
  const wasmExport = /\bwasm\.(wasm_bindgen__\w{1,150})\(/.exec(message)?.[1];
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

function runnerMemory() {
  const read = (path: string) => (existsSync(path) ? readFileSync(path, 'utf8') : '');
  return parseRunnerMemory(read('/proc/meminfo'), read('/proc/vmstat'));
}

type Event = {
  type: 'page-crash' | 'page-close' | 'browser-disconnected' | 'browser-exit';
  at_ms: number;
  exit_code?: number | null;
  signal?: string | null;
};

type Recorder = {
  startedAt: number;
  events: Event[];
  browserVersion?: string;
};

export const test = base.extend<
  { webkitFailureEvidence: void },
  { webkitRecorder: Recorder | undefined }
>({
  // Worker scoped so that it is listening before Playwright starts the browser.
  webkitRecorder: [
    // eslint-disable-next-line no-empty-pattern
    async ({}, use, workerInfo) => {
      if (
        process.env.AXON_WEBKIT_FAILURE_EVIDENCE !== '1' ||
        workerInfo.project.name !== 'webkit'
      ) {
        await use(undefined);
        return;
      }
      const recorder: Recorder = { startedAt: Date.now(), events: [] };
      const onChildProcess = (message: unknown) => {
        const child = (message as { process: ChildProcess }).process;
        child.once('exit', (exitCode, signal) => {
          if (!child.spawnfile?.includes('ms-playwright')) return;
          recorder.events.push({
            type: 'browser-exit',
            at_ms: Date.now() - recorder.startedAt,
            exit_code: exitCode,
            signal,
          });
        });
      };
      subscribe('child_process', onChildProcess);
      await use(recorder);
      unsubscribe('child_process', onChildProcess);
    },
    { scope: 'worker', auto: true },
  ],

  webkitFailureEvidence: [
    async ({ webkitRecorder: recorder }, use, testInfo) => {
      if (!recorder) {
        await use();
        return;
      }
      recorder.startedAt = Date.now();
      recorder.events = [];
      const memoryAtStart = runnerMemory();
      await use();
      if (testInfo.status === testInfo.expectedStatus) return;

      // The pipe can close just before Node reports how the process ended.
      const has = (type: Event['type']) => recorder.events.some((event) => event.type === type);
      for (let i = 0; i < 20 && has('browser-disconnected') && !has('browser-exit'); i++) {
        await delay(50);
      }
      const evidence = {
        schema_version: 1,
        case: {
          file: basename(testInfo.file),
          line: testInfo.line,
          title: testInfo.title,
          retry: testInfo.retry,
        },
        status: testInfo.status,
        duration_ms: Date.now() - recorder.startedAt,
        commit: /^[0-9a-f]{40}$/.exec(process.env.GITHUB_SHA ?? '')?.[0] ?? null,
        wasm_sha256: existsSync(WASM_PATH)
          ? createHash('sha256').update(readFileSync(WASM_PATH)).digest('hex')
          : null,
        browser_version: recorder.browserVersion ?? null,
        failures: testInfo.errors
          .slice(0, MAX_ENTRIES)
          .map((error) => classifyFailure(error.message ?? '')),
        events: recorder.events.slice(0, MAX_ENTRIES),
        runner_memory: { start: memoryAtStart, failure: runnerMemory() },
      };
      writeFileSync(
        testInfo.outputPath('webkit-failure.json'),
        `${JSON.stringify(evidence, null, 2)}\n`,
      );
      console.log('webkit failure evidence', JSON.stringify(evidence));
    },
    { auto: true },
  ],

  page: async ({ page, playwright, browserName, webkitRecorder: recorder }, use) => {
    if (!recorder) {
      await use(page);
      return;
    }
    // Closing the page after the case is ordinary teardown, not evidence.
    let running = true;
    const record = (type: Event['type']) => () => {
      if (running) recorder.events.push({ type, at_ms: Date.now() - recorder.startedAt });
    };
    const browser = page.context().browser();
    const onDisconnected = record('browser-disconnected');
    recorder.browserVersion = browser?.version();
    page.on('crash', record('page-crash'));
    page.on('close', record('page-close'));
    browser?.on('disconnected', onDisconnected);
    // The checkpoint specs launch their own persistent context and close it themselves, so only a
    // crash is recorded for its pages.
    const browserType = playwright[browserName];
    const launchPersistentContext = browserType.launchPersistentContext;
    browserType.launchPersistentContext = async (...args) => {
      const context = await launchPersistentContext.apply(browserType, args);
      const observe = (opened: Page) => opened.on('crash', record('page-crash'));
      context.pages().forEach(observe);
      context.on('page', observe);
      return context;
    };
    await use(page);
    running = false;
    browserType.launchPersistentContext = launchPersistentContext;
    browser?.off('disconnected', onDisconnected);
  },
});
