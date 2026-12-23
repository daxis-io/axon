// Forces the failures in cases.ts and checks that the timing evidence describes them and that every
// case still ends with its own error. Usage: node tests/webkit-editor-timing/check.mjs [webkit|chromium]
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { stripVTControlCharacters } from 'node:util';

import { runForced } from './forced-run.mjs';

const engine = process.argv[2] ?? 'webkit';
const output = mkdtempSync(join(tmpdir(), 'editor-timing-check-'));

function run(timing) {
  // Playwright exits with 1 when a case failed, which several must.
  const { stdout, stderr } = runForced(
    process.execPath,
    [
      'node_modules/@playwright/test/cli.js',
      'test',
      '--config=tests/webkit-editor-timing/playwright.config.ts',
      '--reporter=json,./tests/support/webkit-editor-timing-reporter.ts',
      `--output=${join(output, 'results')}`,
    ],
    {
      cwd: fileURLToPath(new URL('../../', import.meta.url)),
      timeout: 180_000,
      env: {
        ...process.env,
        AXON_EDITOR_TIMING: timing,
        PLAYWRIGHT_JSON_OUTPUT_NAME: join(output, 'report.json'),
      },
    },
    1,
  );
  try {
    return {
      report: JSON.parse(readFileSync(join(output, 'report.json'), 'utf8')),
      raw: readFileSync(join(output, 'results/webkit-editor-timing.json'), 'utf8'),
      stdout,
    };
  } catch (error) {
    throw new Error(`The forced run left no report:\n${stdout}\n${stderr}`, { cause: error });
  }
}

try {
  const { report, raw, stdout } = run(engine);
  // Exact, because the exit status alone would also cover a failure that nobody planned.
  const outcomes = report.suites[0].suites.flatMap(({ title, specs }) =>
    specs.map(({ tests }) => {
      assert.equal(tests.length, 1);
      assert.equal(tests[0].results.length, 1);
      const { status, errors } = tests[0].results[0];
      const messages = errors.map(({ message }) => stripVTControlCharacters(message));
      return [title, status, ...messages.map((message) => message.split('\n')[0])];
    }),
  );
  const forced = (title) => [
    [title, 'passed'],
    [title, 'failed', `Error: original failure: ${title}`],
  ];
  assert.deepEqual(report.errors, []);
  assert.deepEqual(outcomes, [
    [
      'delayed timer and text',
      'timedOut',
      'Test timeout of 15000ms exceeded.',
      'Error: expect(locator).toHaveText(expected) failed',
    ],
    ['page that never answers', 'failed', 'Error: original failure: blocked page'],
    ['page that is gone', 'failed', 'Error: original failure: closed page'],
    ...forced('setup that never answers'),
    ...forced('setup that fails late'),
    ...forced('setup that throws'),
    ['passing case', 'passed'],
  ]);

  const lines = stdout.match(/^editor timing \{.*$/gm) ?? [];
  assert.equal(lines.length, outcomes.length);
  assert.doesNotMatch(raw + lines.join(), /SENTINEL_SECRET|editor-timing\.test|https?:/);
  const { cases, wasm } = JSON.parse(raw);
  // Null when the check runs without a WASM build.
  assert.match(String(wasm.expected_build_sha256), /^(?:[0-9a-f]{64}|null)$/);
  assert.equal(cases.length, outcomes.length);
  const [delayed, blocked, gone] = cases;
  const setups = cases.slice(3, -1);
  const passed = cases.at(-1);

  // The page was blocked for 2 s right before the text appeared, and answered long before the timeout.
  assert.equal(delayed.page.setup, 'ready');
  assert.equal(delayed.page.status, 'captured');
  const { longest_gap: gap, marks, ticks } = delayed.page;
  assert.deepEqual(
    marks.map(({ mark, selection }) => [mark, selection]),
    [
      ['folder-selected', 1],
      ['malformed-present', 1],
    ],
  );
  const [selected, present] = marks.map((mark) => mark.at_ms);
  assert.ok(gap.duration_ms >= 1_500 && gap.duration_ms < 4_000, `gap ${JSON.stringify(gap)}`);
  assert.ok(present - selected >= 2_600, `marks ${JSON.stringify(marks)}`);
  assert.ok(present < delayed.page.page_read_at_ms - 1_000, 'the text appeared only at the end');
  assert.ok(Math.abs(gap.start_ms + gap.duration_ms - present) < 700, 'gap and text disagree');
  assert.ok(ticks >= 2);
  assert.ok(delayed.page.page_read_at_ms >= 14_900, 'the page was read before the case ended');
  assert.ok(delayed.duration_ms >= 15_000);
  assert.ok(delayed.steps.some(({ step }) => step === 'expect'));
  assert.ok(delayed.steps.some(({ step }) => step === 'After Hooks'));

  assert.equal(blocked.page.status, 'timed-out');
  assert.ok(blocked.page.read_ms < 3_000);
  assert.equal(gone.page.status, 'failed');
  assert.deepEqual(
    setups.map(({ page }) => [page.setup, page.status]),
    ['timed-out', 'timed-out', 'failed'].flatMap((setup) => [
      [undefined, 'not-requested'],
      [setup, 'not-installed'],
    ]),
  );
  assert.equal(passed.page.status, 'not-requested');
  assert.equal(passed.after.until, 'run-end');
  assert.deepEqual(new Set(cases.map((entry) => entry.engine)), new Set([engine]));
  console.log(`editor timing self-check passed on ${engine}`);
  if (process.env.AXON_EDITOR_TIMING_CHECK_VERBOSE) console.log(raw);
} finally {
  rmSync(output, { recursive: true, force: true });
}
