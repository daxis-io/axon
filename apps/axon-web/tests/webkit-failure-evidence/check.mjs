// Drives the real fixture through forced failures in nested Playwright runs and checks what it
// leaves behind. Nothing here is uploaded: the nested output lives in a temporary directory.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

import * as playwright from '@playwright/test';

const config = fileURLToPath(new URL('./playwright.config.ts', import.meta.url));
const buildWasm = fileURLToPath(new URL('../../src/wasm/axon_web_wasm_bg.wasm', import.meta.url));
const engine = process.env.AXON_EVIDENCE_CHECK_BROWSER ?? 'webkit';
const root = mkdtempSync(join(tmpdir(), 'webkit-failure-evidence-'));

async function run(name, grep, env = {}) {
  const output = join(root, name);
  const report = join(root, `${name}.json`);
  const child = spawn(
    'npx',
    ['--no-install', 'playwright', 'test', '--config', config, '--grep', grep, '--output', output],
    {
      stdio: ['ignore', 'pipe', 'pipe'],
      env: {
        ...process.env,
        AXON_WEBKIT_FAILURE_EVIDENCE: '1',
        AXON_EVIDENCE_CHECK_BROWSER: engine,
        AXON_EVIDENCE_CHECK_ENGINE: engine,
        PLAYWRIGHT_JSON_OUTPUT_NAME: report,
        ...env,
      },
    },
  );
  let log = '';
  child.stdout.on('data', (chunk) => (log += chunk));
  child.stderr.on('data', (chunk) => (log += chunk));
  const [status] = await once(child, 'close');
  assert.ok(existsSync(report), log);
  const cases = new Map(
    JSON.parse(readFileSync(report, 'utf8'))
      .suites.flatMap((suite) => [suite, ...(suite.suites ?? [])])
      .flatMap((suite) => suite.specs)
      .map((spec) => {
        const [result] = spec.tests[0].results;
        const lines = result.stdout
          .map((entry) => entry.text ?? '')
          .filter((text) => /^webkit (?:failure evidence|folder timing) /.test(text));
        return [
          spec.title,
          {
            id: spec.id,
            status: result.status,
            duration: result.duration,
            errors: result.errors,
            lines,
            files: [],
          },
        ];
      }),
  );
  const files = existsSync(output)
    ? readdirSync(output, { recursive: true, withFileTypes: true })
        .filter((entry) => entry.isFile() && /^webkit-.*\.json$/.test(entry.name))
        .map((entry) => readFileSync(join(entry.parentPath, entry.name), 'utf8'))
    : [];
  for (const text of files) {
    const id = JSON.parse(text).case.test_id;
    [...cases.values()].find((entry) => entry.id === id)?.files.push(text);
  }
  return { status, cases, files };
}

// Recording must leave the case failing exactly as it did: same status, only its own error.
function failure({ cases }, title, original) {
  const found = cases.get(title);
  assert.ok(found, `missing case ${title}`);
  const outcome = JSON.stringify({ title, status: found.status, errors: found.errors });
  assert.equal(found.status, 'failed', outcome);
  assert.equal(found.errors.length, 1, outcome);
  assert.match(found.errors[0].message, original);
  assert.equal(found.lines.length, 1, title);
  assert.ok(!/SENTINEL_SECRET|http|Bearer/.test(found.lines[0] + found.files.join('')), title);
  return {
    ...found,
    evidence: JSON.parse(found.lines[0].slice('webkit failure evidence '.length)),
  };
}

function recorded(result, title, original) {
  const { files, evidence } = failure(result, title, original);
  assert.equal(files.length, 1, title);
  assert.deepEqual(JSON.parse(files[0]), evidence);
  console.log(`${title}: ${JSON.stringify(evidence)}`);
  assert.deepEqual(evidence.wasm, {
    expected_build_sha256: existsSync(buildWasm)
      ? createHash('sha256').update(readFileSync(buildWasm)).digest('hex')
      : null,
    loaded_sha256: 'unknown',
  });
  return { ...evidence, types: evidence.events.map((event) => event.type) };
}

// The same browser build, reached through an install directory outside the default location.
function linkedInstall() {
  const parts = playwright[engine].executablePath().split(sep);
  const index = parts.findIndex((part) => new RegExp(`^${engine}-\\d+$`).test(part));
  assert.ok(index > 0, 'the browser install directory was not recognised');
  const directory = join(root, 'custom-install');
  mkdirSync(directory);
  symlinkSync(parts.slice(0, index + 1).join(sep), join(directory, parts[index]));
  return directory;
}

// Every check runs even after one fails, so a single hosted run shows all that differs on WebKit.
const problems = [];
function check(name, body) {
  try {
    body();
  } catch (error) {
    problems.push(name);
    console.error(`FAILED ${name}: ${error.stack}`);
  }
}

try {
  const forced = await run('forced', '.');

  check('a passing case leaves nothing', () => {
    assert.equal(forced.status, 1);
    const passing = forced.cases.get('passes');
    assert.equal(passing.status, 'passed', JSON.stringify(passing.errors));
    assert.deepEqual([passing.files, passing.lines], [[], []]);
  });

  for (const title of ['trap without loading WASM', 'trap after different WASM was served']) {
    check(title, () => {
      const trap = recorded(forced, title, /access to a null reference/);
      assert.equal(trap.failures[0].kind, 'wasm-null-reference');
      assert.ok(trap.failures[0].wasm_export);
      assert.deepEqual(trap.types, ['context-close-requested', 'browser-exit']);
    });
  }
  check('default page trap', () => {
    assert.deepEqual(recorded(forced, 'default page trap', /null reference/).types, []);
  });

  check('persistent page close', () => {
    const { types, failures } = recorded(forced, 'persistent page close', /closed/);
    assert.equal(failures[0].kind, 'target-closed');
    assert.equal(types[0], 'page-close');
    assert.ok(!types.includes('page-crash') && !types.includes('browser-disconnected'));
  });

  // The error is not a crash error, so the event alone must carry the simulated crash.
  for (const [title, types] of [
    [
      'persistent page simulated crash event',
      ['page-crash', 'context-close-requested', 'browser-exit'],
    ],
    ['default page simulated crash event', ['page-crash']],
  ]) {
    check(title, () => {
      const crash = recorded(forced, title, /failed after a simulated crash event/);
      assert.equal(crash.failures[0].kind, 'other');
      assert.deepEqual(crash.types, types);
    });
  }

  check('persistent browser exit', () => {
    const exit = recorded(forced, 'persistent browser exit', /closed/);
    for (const type of ['page-close', 'context-close', 'browser-disconnected', 'browser-exit']) {
      assert.equal(exit.types.filter((seen) => seen === type).length, 1, type);
    }
  });

  check('unwritable evidence file', () => {
    assert.deepEqual(failure(forced, 'unwritable evidence file', /original failure/).files, []);
  });
  check('unlisted identity', () => {
    const title = 'https://user:SENTINEL_SECRET@example.test/';
    assert.equal(recorded(forced, title, /Authorization/).case.title, 'unlisted');
  });

  const orderOf = ({ marks }, selection) =>
    marks
      .filter((mark) => mark.selection === selection && mark.page_ms !== undefined)
      .sort((a, b) => a.page_ms - b.page_ms)
      .map(({ mark }) => mark);
  const ACCEPTED = [
    'input-change',
    'dialog-pending',
    'kernel-started',
    'kernel-completed',
    'dialog-accepted',
  ];
  const REFUSED = [
    'input-change',
    'dialog-pending',
    'kernel-started',
    'kernel-refused',
    'dialog-refused-malformed',
  ];
  check('folder outcomes', () => {
    const { status, files, lines, errors } = forced.cases.get('folder outcomes');
    assert.equal(status, 'passed', JSON.stringify(errors));
    assert.deepEqual([files.length, lines.length], [1, 1]);
    assert.ok(lines[0].startsWith('webkit folder timing '));
    assert.ok(!/SENTINEL_SECRET|http/.test(lines[0] + files[0]));
    const { folder_timing: timing, failures, browser_revision: revision } = JSON.parse(files[0]);
    console.log(`folder outcomes: ${JSON.stringify(timing)}`);
    assert.deepEqual(failures, []);
    if (engine === 'webkit') assert.match(revision, /^webkit-\d+$/);
    assert.equal(timing.page_observer, 'ready');
    assert.equal(timing.observer_setup, 'installed');
    assert.deepEqual(orderOf(timing, 1), ACCEPTED);
    assert.deepEqual(orderOf(timing, 2), REFUSED);
    assert.deepEqual(
      timing.selections.map(({ kernel, dialog, assertion }) => [kernel, dialog, assertion]),
      [
        ['completed', 'accepted', 'passed'],
        ['refused', 'refused-malformed', 'passed'],
        ['not-observed', 'not-observed', 'not-observed'],
      ],
    );
  });
  check('folder without an outcome', () => {
    const { folder_timing: timing } = recorded(forced, 'folder without an outcome', /never shown/);
    assert.deepEqual(timing.selections[2], {
      selection: 3,
      input: 'returned',
      change: 'observed',
      kernel: 'started',
      dialog: 'pending',
      assertion: 'failed',
    });
  });

  // A passing case that keeps its trace. Returns it with one short row for each selection.
  const traced = (title) => {
    const { status, files, errors } = forced.cases.get(title);
    assert.equal(status, 'passed', JSON.stringify(errors));
    assert.equal(files.length, 1);
    assert.ok(!files[0].includes('SENTINEL_SECRET'));
    const { folder_timing: timing } = JSON.parse(files[0]);
    console.log(`${title}: ${JSON.stringify(timing)}`);
    return { timing, kernel: timing.selections.map(({ kernel }) => kernel) };
  };
  const NONE = 'not-observed';
  check('folders that end out of order', () => {
    const { timing, kernel } = traced('folders that end out of order');
    assert.deepEqual(kernel, ['completed', 'refused', NONE]);
    assert.deepEqual(
      timing.marks
        .filter(({ mark }) => /^kernel-(?!started)/.test(mark))
        .map(({ mark, selection }) => [mark, selection]),
      [
        ['kernel-refused', 2],
        ['kernel-completed', 1],
      ],
    );
  });
  check('folder without a number', () => {
    assert.deepEqual(traced('folder without a number').kernel, ['unknown', NONE, NONE]);
  });
  check('slow setup leaves the case its whole limit', () => {
    const { timing } = traced('leaves the case its whole limit');
    assert.equal(timing.observer_setup, 'timed-out');
    assert.ok(timing.observer_setup_ms >= 6_000);
    assert.equal(timing.page_observer, NONE);
    assert.deepEqual(
      timing.marks.map(({ mark }) => mark),
      ['input-requested', 'input-returned', 'assertion-started', 'assertion-passed'],
    );
  });
  check('slow setup does not extend the limit', () => {
    const { status, errors, files } = forced.cases.get('does not extend the limit');
    assert.equal(status, 'timedOut');
    assert.match(errors[0].message, /Test timeout of 5000ms exceeded/);
    const { duration_ms: total, folder_timing: timing } = JSON.parse(files[0]);
    const body = total - timing.marks[0].at_ms;
    console.log(
      `slow setup does not extend the limit: setup ${timing.observer_setup_ms} ms, body ${body} ms`,
    );
    assert.ok(body > 3_000 && body < 6_500, `the case ran for ${body} ms`);
  });

  const missing = join(root, 'missing-install');
  mkdirSync(missing);
  const [otherEngine, notRequested, untimed, custom, absent] = await Promise.all([
    // A project named "webkit" that really runs Chromium.
    run('other-engine', 'trap without loading WASM', {
      AXON_EVIDENCE_CHECK_BROWSER: 'chromium',
      AXON_EVIDENCE_CHECK_ENGINE: 'webkit',
    }),
    run('not-requested', 'trap without loading WASM', { AXON_WEBKIT_FAILURE_EVIDENCE: '' }),
    run('untimed', 'folder outcomes', { AXON_WEBKIT_FAILURE_EVIDENCE: '' }),
    run('custom', 'persistent browser exit', { PLAYWRIGHT_BROWSERS_PATH: linkedInstall() }),
    run('absent', 'persistent browser exit', { PLAYWRIGHT_BROWSERS_PATH: missing }),
  ]);
  for (const [name, silent] of [
    ['another engine', otherEngine],
    ['recording not requested', notRequested],
  ]) {
    check(name, () => {
      const trap = silent.cases.get('trap without loading WASM');
      assert.equal(trap.status, 'failed');
      assert.match(trap.errors[0].message, /access to a null reference/);
      assert.deepEqual([silent.files, trap.lines], [[], []]);
    });
  }
  check('folder timing not requested', () => {
    const { status, files, lines } = untimed.cases.get('folder outcomes');
    assert.deepEqual([status, files, lines], ['passed', [], []]);
  });
  check('custom browser install', () => {
    const { types } = recorded(custom, 'persistent browser exit', /closed/);
    assert.ok(types.includes('browser-exit'));
  });
  check('missing browser install', () => {
    const absentExit = recorded(absent, 'persistent browser exit', /Executable doesn't exist/);
    assert.equal(absentExit.failures[0].kind, 'browser-launch-failed');
    assert.deepEqual(absentExit.types, []);
  });

  assert.deepEqual(problems, []);
  console.log('webkit failure evidence check passed');
} finally {
  rmSync(root, { recursive: true, force: true });
}
