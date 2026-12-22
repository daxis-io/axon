// Forces the failures in cases.ts and checks that the timing evidence describes them and that every
// case still ends with its own error. Usage: node tests/webkit-editor-timing/check.mjs [webkit|chromium]
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const engine = process.argv[2] ?? 'webkit';
const output = mkdtempSync(join(tmpdir(), 'editor-timing-check-'));

function run(timing) {
  const { stdout, stderr } = spawnSync(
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
      encoding: 'utf8',
      timeout: 120_000,
      env: {
        ...process.env,
        AXON_EDITOR_TIMING: timing,
        PLAYWRIGHT_JSON_OUTPUT_NAME: join(output, 'report.json'),
      },
    },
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
  const outcomes = report.suites[0].suites.map(({ title, specs }) => {
    const { status, errors } = specs[0].tests[0].results[0];
    return [title, status, errors.map(({ message }) => message.split('\n')[0])];
  });
  const plain = JSON.stringify(outcomes);
  assert.deepEqual(
    outcomes.map(([title, status]) => [title, status]),
    [
      ['delayed timer and text', 'timedOut'],
      ['page that never answers', 'failed'],
      ['page that is gone', 'failed'],
      ['passing case', 'passed'],
    ],
  );
  for (const error of [
    'Test timeout of 15000ms',
    'failure: blocked page',
    'failure: closed page',
  ]) {
    assert.ok(plain.includes(error), `${error} was replaced: ${plain}`);
  }

  const lines = stdout.match(/^editor timing \{.*$/gm) ?? [];
  assert.equal(lines.length, 4);
  assert.doesNotMatch(raw + lines.join(), /SENTINEL_SECRET|editor-timing\.test|https?:/);
  const { cases, wasm } = JSON.parse(raw);
  // Null when the check runs without a WASM build.
  assert.match(String(wasm.expected_build_sha256), /^(?:[0-9a-f]{64}|null)$/);
  const [delayed, blocked, gone, passed] = cases;

  // The page was blocked for 2 s right before the text appeared, and answered long before the timeout.
  assert.equal(delayed.page.status, 'captured');
  const { longest_gap: gap, marks, ticks } = delayed.page;
  assert.deepEqual(
    marks.map(({ mark, selection }) => [mark, selection]),
    [
      ['folder-selected', 1],
      ['malformed-shown', 1],
    ],
  );
  const [selected, shown] = marks.map((mark) => mark.at_ms);
  assert.ok(gap.duration_ms >= 1_500 && gap.duration_ms < 4_000, `gap ${JSON.stringify(gap)}`);
  assert.ok(shown - selected >= 2_600, `marks ${JSON.stringify(marks)}`);
  assert.ok(shown < delayed.page.page_read_at_ms - 1_000, 'the text appeared only at the end');
  assert.ok(Math.abs(gap.start_ms + gap.duration_ms - shown) < 700, 'gap and text disagree');
  assert.ok(ticks >= 2);
  assert.ok(delayed.page.page_read_at_ms >= 14_900, 'the page was read before the case ended');
  assert.ok(delayed.duration_ms >= 15_000);
  assert.ok(delayed.steps.some(({ step }) => step === 'expect'));
  assert.ok(delayed.steps.some(({ step }) => step === 'After Hooks'));

  assert.equal(blocked.page.status, 'timed-out');
  assert.ok(blocked.page.read_ms < 3_000);
  assert.equal(gone.page.status, 'failed');
  assert.equal(passed.page.status, 'not-requested');
  assert.equal(passed.after.until, 'run-end');
  assert.deepEqual(new Set(cases.map((entry) => entry.engine)), new Set([engine]));
  console.log(`editor timing self-check passed on ${engine}`);
  if (process.env.AXON_EDITOR_TIMING_CHECK_VERBOSE) console.log(raw);
} finally {
  rmSync(output, { recursive: true, force: true });
}
