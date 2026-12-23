import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, expect, test, vi } from 'vitest';

import EditorTimingReporter, {
  CASE_TITLES,
} from '../tests/support/webkit-editor-timing-reporter.ts';
// @ts-expect-error Plain JavaScript, so that check.mjs runs on Node without type stripping.
import { runForced } from '../tests/webkit-editor-timing/forced-run.mjs';

afterEach(() => vi.unstubAllEnvs());

const SECRET = 'SENTINEL_SECRET';
const DIGEST = 'a'.repeat(64);

test('covers the two real cases by exact title', () => {
  const spec = readFileSync(new URL('../tests/editor-smoke.spec.ts', import.meta.url), 'utf8');
  expect(CASE_TITLES).toHaveLength(2);
  for (const title of CASE_TITLES) expect(spec.split(`test('${title}'`)).toHaveLength(2);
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

function reporterCase({ status = 'timedOut', project = 'webkit' }) {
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

test('reports the case with its slow, failed and unfinished steps', () => {
  const { written, logged } = report({});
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
  });
  expect(logged).toHaveLength(1);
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
