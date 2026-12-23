// Runs the cases in cases.ts with and without the timing reporter. Checks that both runs end in exactly
// the planned way and that the evidence describes the forced failures.
// Usage: node tests/webkit-editor-timing/check.mjs [webkit|chromium]
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { stripVTControlCharacters } from 'node:util';

import { runForced } from './forced-run.mjs';

const engine = process.argv[2] ?? 'webkit';
const output = mkdtempSync(join(tmpdir(), 'editor-timing-check-'));

/** Returns each case's title, status and the first line of each of its errors. */
function run(name, reporters) {
  const reportPath = join(output, `${name}.json`);
  // Playwright exits with 1 when a case failed, which two must.
  const { stdout } = runForced(
    process.execPath,
    [
      'node_modules/@playwright/test/cli.js',
      'test',
      '--config=tests/webkit-editor-timing/playwright.config.ts',
      `--reporter=${['json', ...reporters].join()}`,
      `--output=${join(output, name)}`,
    ],
    {
      cwd: fileURLToPath(new URL('../../', import.meta.url)),
      timeout: 120_000,
      env: {
        ...process.env,
        AXON_EDITOR_TIMING: engine,
        PLAYWRIGHT_JSON_OUTPUT_NAME: reportPath,
      },
    },
    1,
  );
  const report = JSON.parse(readFileSync(reportPath, 'utf8'));
  assert.deepEqual(report.errors, []);
  const outcomes = report.suites[0].suites.flatMap(({ title, specs }) =>
    specs.map(({ tests }) => {
      assert.equal(tests.length, 1);
      assert.equal(tests[0].results.length, 1);
      const { status, errors } = tests[0].results[0];
      const messages = errors.map(({ message }) => stripVTControlCharacters(message));
      return [title, status, ...messages.map((message) => message.split('\n')[0])];
    }),
  );
  return { outcomes, stdout };
}

try {
  // Exact, because the exit status alone would also cover a failure that nobody planned.
  const planned = [
    [
      'call that hangs',
      'timedOut',
      'Test timeout of 15000ms exceeded.',
      'Error: locator.setInputFiles: Test timeout of 15000ms exceeded.',
    ],
    ['case that fails', 'failed', 'Error: original failure: SENTINEL_SECRET'],
    ['case that passes', 'passed'],
  ];
  assert.deepEqual(run('without', []).outcomes, planned);
  const { outcomes, stdout } = run('with', ['./tests/support/webkit-editor-timing-reporter.ts']);
  assert.deepEqual(outcomes, planned);

  const raw = readFileSync(join(output, 'with/webkit-editor-timing.json'), 'utf8');
  const lines = stdout.match(/^editor timing \{.*$/gm) ?? [];
  assert.equal(lines.length, planned.length);
  assert.doesNotMatch(raw + lines.join(), /SENTINEL_SECRET/);
  const { cases, wasm } = JSON.parse(raw);
  // Null when the check runs without a WASM build.
  assert.match(String(wasm.expected_build_sha256), /^(?:[0-9a-f]{64}|null)$/);
  assert.deepEqual(
    cases.map((entry) => [entry.engine, entry.status]),
    planned.map(([, status]) => [engine, status]),
  );

  const [hung, , passed] = cases;
  const call = hung.steps.find(({ step }) => step === 'Set input files');
  assert.ok(call?.failed, `steps ${JSON.stringify(hung.steps)}`);
  // It was open until the case timed out.
  assert.ok(call.start_ms + call.duration_ms >= 14_900, JSON.stringify(call));
  assert.ok(hung.steps.some(({ step }) => step === 'After Hooks'));
  assert.equal(hung.after.until, 'next-case');
  assert.equal(passed.after.until, 'run-end');
  console.log(`editor timing self-check passed on ${engine}`);
  if (process.env.AXON_EDITOR_TIMING_CHECK_VERBOSE) console.log(raw);
} finally {
  rmSync(output, { recursive: true, force: true });
}
