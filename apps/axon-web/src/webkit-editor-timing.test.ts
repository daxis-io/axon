import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, expect, test, vi } from 'vitest';

import {
  CASE_TITLES,
  PAGE_ATTACHMENT,
  capturePage,
  registerEditorTiming,
} from '../tests/support/webkit-editor-timing.ts';
import EditorTimingReporter from '../tests/support/webkit-editor-timing-reporter.ts';
// @ts-expect-error Plain JavaScript, so that check.mjs runs on Node without type stripping.
import { runForced } from '../tests/webkit-editor-timing/forced-run.mjs';

afterEach(() => vi.unstubAllEnvs());

const SECRET = 'SENTINEL_SECRET';
const DIGEST = 'a'.repeat(64);

const pageState = {
  time_origin_ms: 1_000_000,
  now_ms: 9_000,
  first_tick_ms: 500,
  last_tick_ms: 8_800,
  ticks: 12,
  longest_gap: { start_ms: 2_000, end_ms: 6_000 },
  visibility: 'visible',
  marks: [
    { mark: 'folder-selected', selection: 1, at_ms: 1_900 },
    { mark: 'malformed-present', selection: 1, at_ms: 6_010 },
  ],
  marks_dropped: 0,
};

test('covers the two real cases by exact title', () => {
  const spec = readFileSync(new URL('../tests/editor-smoke.spec.ts', import.meta.url), 'utf8');
  expect(CASE_TITLES).toHaveLength(2);
  for (const title of CASE_TITLES) expect(spec.split(`test('${title}'`)).toHaveLength(2);
});

test('registers no hook unless it is asked to', () => {
  const hooks = { beforeEach: vi.fn(), afterEach: vi.fn() };
  vi.stubEnv('AXON_EDITOR_TIMING', '');
  registerEditorTiming(hooks as never);
  expect(hooks.beforeEach).not.toHaveBeenCalled();
  expect(hooks.afterEach).not.toHaveBeenCalled();
});

test('converts page times to the wall clock and keeps only known fields', async () => {
  const observation = await capturePage({
    evaluate: async () => ({
      ...pageState,
      url: SECRET,
      visibility: SECRET,
      marks: [
        { ...pageState.marks[0], text: SECRET },
        { mark: SECRET, selection: 1, at_ms: 1 },
        { mark: 'malformed-present', selection: SECRET, at_ms: 2 },
      ],
    }),
  } as never);
  expect(JSON.stringify(observation)).not.toContain(SECRET);
  expect(observation).toMatchObject({
    status: 'captured',
    page_read_at_ms: 1_009_000,
    visibility: null,
    longest_gap: { start_ms: 1_002_000, duration_ms: 4_000 },
    marks: [{ mark: 'folder-selected', selection: 1, at_ms: 1_001_900 }],
  });
});

test.each([
  ['the page never answers', () => new Promise(() => {}), 'timed-out'],
  ['the page is gone', () => Promise.reject(new Error(SECRET)), 'failed'],
  [
    'evaluate throws at once',
    () => {
      throw new Error(SECRET);
    },
    'failed',
  ],
  ['the observer never ran', async () => undefined, 'not-installed'],
])('says so within its limit when %s', async (_name, evaluate, status) => {
  const startedAt = Date.now();
  const observation = await capturePage({ evaluate } as never, 20);
  expect(Date.now() - startedAt).toBeLessThan(1_000);
  expect(observation).toMatchObject({ status });
  expect(JSON.stringify(observation)).not.toContain(SECRET);
});

test('says there was no page to read', async () => {
  expect(await capturePage(undefined)).toMatchObject({ status: 'no-page' });
});

/** Runs the hooks around a failed case, with the given reply to addInitScript. */
async function runHooks(addInitScript: () => unknown) {
  vi.stubEnv('AXON_EDITOR_TIMING', 'webkit');
  const hooks = { beforeEach: vi.fn(), afterEach: vi.fn() };
  registerEditorTiming(hooks as never, 20);
  const attach = vi.fn<(name: string, options: { body: string }) => Promise<void>>(async () => {});
  const setTimeout = vi.fn();
  const testInfo = {
    title: CASE_TITLES[0],
    project: { name: 'webkit' },
    status: 'failed',
    expectedStatus: 'passed',
    attach,
    setTimeout,
  };
  const startedAt = Date.now();
  await hooks.beforeEach.mock.calls[0]![0](
    { context: { once: () => {}, addInitScript } },
    testInfo,
  );
  await hooks.afterEach.mock.calls[0]![0]({}, testInfo);
  expect(Date.now() - startedAt).toBeLessThan(1_000);
  expect(testInfo.status).toBe('failed');
  expect(setTimeout).not.toHaveBeenCalled();
  const { body } = attach.mock.calls[0]![1];
  expect(body).not.toContain(SECRET);
  return JSON.parse(body).setup;
}

test.each([
  ['answers', async () => {}, 'ready'],
  ['never answers', () => new Promise(() => {}), 'timed-out'],
  ['rejects', () => Promise.reject(new Error(SECRET)), 'failed'],
  [
    'throws at once',
    () => {
      throw new Error(SECRET);
    },
    'failed',
  ],
])('lets the case go on when its setup %s', async (_name, addInitScript, setup) => {
  expect(await runHooks(addInitScript)).toBe(setup);
});

test('ignores a setup and a page read that fail after their limit', async () => {
  const unhandled = vi.fn();
  process.on('unhandledRejection', unhandled);
  try {
    const late = () => new Promise((_resolve, reject) => setTimeout(reject, 60, new Error(SECRET)));
    expect(await runHooks(late)).toBe('timed-out');
    expect(await capturePage({ evaluate: late } as never, 20)).toMatchObject({
      status: 'timed-out',
    });
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(unhandled).not.toHaveBeenCalled();
  } finally {
    process.off('unhandledRejection', unhandled);
  }
});

test.each([
  ['exits as expected', 'process.exit(1)', undefined],
  ['passes although it must fail', 'process.exit(0)', /exited with 0, not 1/],
  ['exits with another code', 'process.exit(2)', /exited with 2, not 1/],
  ['is killed', "process.kill(process.pid, 'SIGKILL')", /ended by SIGKILL/],
  ['never ends', 'setInterval(() => {}, 1000)', /could not run to its end: ETIMEDOUT/],
])('checks how a forced run ended, even if it left its report, when it %s', (_name, end, error) => {
  const directory = mkdtempSync(join(tmpdir(), 'forced-run-'));
  try {
    const report = join(directory, 'report.json');
    const script = `require('fs').writeFileSync(${JSON.stringify(report)}, '{}'); ${end}`;
    const run = () => runForced(process.execPath, ['-e', script], { timeout: 2_000 }, 1);
    if (error) expect(run).toThrow(error);
    else expect(run()).toMatchObject({ status: 1 });
    expect(existsSync(report)).toBe(true);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test('says when a forced run could not start', () => {
  expect(() => runForced('/nonexistent/node', [], {}, 1)).toThrow(/ENOENT/);
});

function reporterCase({ status = 'timedOut', attachments = [] as object[], project = 'webkit' }) {
  const start = new Date(1_000_000);
  const step = (title: string, category: string, duration: number, line?: number) => ({
    title,
    category,
    duration,
    startTime: new Date(1_002_000),
    steps: [] as object[],
    location: line ? { file: `/${SECRET}/editor-smoke.spec.ts`, line, column: 1 } : undefined,
  });
  const before = step('Before Hooks', 'hook', 700);
  before.steps.push(step('Fixture "context"', 'fixture', 20));
  return {
    testCase: {
      title: CASE_TITLES[1],
      expectedStatus: 'passed',
      parent: { project: () => ({ name: project }) },
    },
    result: {
      status,
      retry: 0,
      startTime: start,
      duration: 60_000,
      errors: [{ message: SECRET }],
      attachments,
      steps: [
        before,
        step(`Navigate to "${SECRET}"`, 'pw:api', 50, 10),
        step(SECRET, 'expect', 1_500, 11),
        step(SECRET, SECRET, -1, 12),
        step(`Set input files ${SECRET}`, 'pw:api', 50_000, 13),
        { ...step(`Expect "toHaveText" ${SECRET}`, 'expect', 1, 14), error: { message: SECRET } },
      ],
    },
  };
}

function report(options: Parameters<typeof reporterCase>[0], io = {}) {
  vi.stubEnv('AXON_EDITOR_TIMING', 'webkit');
  const written: string[] = [];
  const logged: string[] = [];
  const reporter = new EditorTimingReporter({
    io: {
      digest: () => DIGEST,
      write: (_path: string, body: string) => void written.push(body),
      log: (line: string) => void logged.push(line),
      ...io,
    },
  });
  const { testCase, result } = reporterCase(options);
  reporter.onBegin({ projects: [{ outputDir: '/out' }] } as never);
  reporter.onTestBegin();
  reporter.onTestEnd(testCase as never, result as never);
  reporter.onEnd();
  return { written, logged };
}

test('reports the case, its slow and unfinished steps, and the page on one clock', async () => {
  const body = Buffer.from(
    JSON.stringify(await capturePage({ evaluate: async () => pageState } as never)),
  );
  const { written, logged } = report({ attachments: [{ name: PAGE_ATTACHMENT, body }] });
  expect(written.join() + logged.join()).not.toContain(SECRET);
  const evidence = JSON.parse(written.at(-1)!);
  expect(evidence.wasm).toEqual({ expected_build_sha256: DIGEST, loaded_sha256: 'unknown' });
  expect(evidence.cases).toHaveLength(1);
  expect(evidence.cases[0]).toMatchObject({
    title: CASE_TITLES[1],
    engine: 'webkit',
    status: 'timedOut',
    duration_ms: 60_000,
    after: { until: 'run-end', duration_ms: expect.any(Number) },
    steps: [
      { step: 'Before Hooks', start_ms: 2_000, duration_ms: 700 },
      { step: 'Fixture "context"', duration_ms: 20 },
      { step: 'expect', line: 11, duration_ms: 1_500 },
      { step: 'other', line: 12, duration_ms: null },
      { step: 'Set input files', line: 13, duration_ms: 50_000 },
      // Short, but it is where Playwright puts the blame.
      { step: 'expect', line: 14, duration_ms: 1, failed: true },
    ],
    page: {
      status: 'captured',
      page_read_at_ms: 9_000,
      longest_gap: { start_ms: 2_000, duration_ms: 4_000 },
      marks: [{ at_ms: 1_900 }, { mark: 'malformed-present', at_ms: 6_010 }],
    },
  });
  expect(logged).toHaveLength(1);
});

test('does not ask a passing case for its page, and says when a failed one sent nothing', () => {
  const page = (status: string) =>
    JSON.parse(report({ status }).written.at(-1)!).cases[0].page.status;
  expect(page('passed')).toBe('not-requested');
  expect(page('timedOut')).toBe('missing');
});

test('ignores other engines and survives a digest, log or file that fails', () => {
  expect(JSON.parse(report({ project: 'chromium' }).written.at(-1)!).cases).toEqual([]);
  const boom = () => {
    throw new Error(SECRET);
  };
  const { written } = report({}, { digest: boom, log: boom });
  expect(JSON.parse(written.at(-1)!).wasm.expected_build_sha256).toBeNull();
  expect(() => report({}, { write: boom })).not.toThrow();
});
