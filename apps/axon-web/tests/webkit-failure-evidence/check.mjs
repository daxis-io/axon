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
import { basename, join, sep } from 'node:path';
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
      .suites.flatMap((suite) => suite.specs)
      .map((spec) => {
        const [result] = spec.tests[0].results;
        const lines = result.stdout
          .map((entry) => entry.text ?? '')
          .filter((text) => text.startsWith('webkit failure evidence '));
        return [
          spec.title,
          { id: spec.id, status: result.status, errors: result.errors, lines, files: [] },
        ];
      }),
  );
  const files = existsSync(output)
    ? readdirSync(output, { recursive: true, withFileTypes: true })
        .filter((entry) => entry.isFile() && basename(entry.name) === 'webkit-failure.json')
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
  assert.equal(found.status, 'failed', title);
  assert.equal(found.errors.length, 1, JSON.stringify(found.errors));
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

try {
  const forced = await run('forced', '.');
  assert.equal(forced.status, 1);

  const passing = forced.cases.get('passes');
  assert.equal(passing.status, 'passed', JSON.stringify(passing.errors));
  assert.deepEqual([passing.files, passing.lines], [[], []]);

  for (const title of ['trap without loading WASM', 'trap after different WASM was served']) {
    const trap = recorded(forced, title, /access to a null reference/);
    assert.equal(trap.failures[0].kind, 'wasm-null-reference');
    assert.ok(trap.failures[0].wasm_export);
    assert.deepEqual(trap.types, ['context-close-requested', 'browser-exit'], title);
  }
  assert.deepEqual(recorded(forced, 'default page trap', /null reference/).types, []);

  const crash = recorded(forced, 'persistent page crash', /crashed|closed/);
  assert.ok(crash.types.includes('page-crash'));
  assert.ok(!crash.types.includes('browser-disconnected'));
  assert.ok(recorded(forced, 'default page crash', /crashed|closed/).types.includes('page-crash'));

  const exit = recorded(forced, 'persistent browser exit', /closed/);
  for (const type of ['page-close', 'context-close', 'browser-disconnected', 'browser-exit']) {
    assert.equal(exit.types.filter((seen) => seen === type).length, 1, type);
  }

  assert.deepEqual(failure(forced, 'unwritable evidence file', /original failure/).files, []);
  const unlisted = recorded(forced, 'https://user:SENTINEL_SECRET@example.test/', /Authorization/);
  assert.equal(unlisted.case.title, 'unlisted');

  const missing = join(root, 'missing-install');
  mkdirSync(missing);
  const [otherEngine, notRequested, custom, absent] = await Promise.all([
    // A project named "webkit" that really runs Chromium.
    run('other-engine', 'trap without loading WASM', {
      AXON_EVIDENCE_CHECK_BROWSER: 'chromium',
      AXON_EVIDENCE_CHECK_ENGINE: 'webkit',
    }),
    run('not-requested', 'trap without loading WASM', { AXON_WEBKIT_FAILURE_EVIDENCE: '' }),
    run('custom', 'persistent browser exit', { PLAYWRIGHT_BROWSERS_PATH: linkedInstall() }),
    run('absent', 'persistent browser exit', { PLAYWRIGHT_BROWSERS_PATH: missing }),
  ]);
  for (const silent of [otherEngine, notRequested]) {
    const trap = silent.cases.get('trap without loading WASM');
    assert.equal(trap.status, 'failed');
    assert.match(trap.errors[0].message, /access to a null reference/);
    assert.deepEqual([silent.files, trap.lines], [[], []]);
  }
  assert.ok(recorded(custom, 'persistent browser exit', /closed/).types.includes('browser-exit'));
  const unlaunched = recorded(absent, 'persistent browser exit', /Executable doesn't exist/);
  assert.equal(unlaunched.failures[0].kind, 'browser-launch-failed');
  assert.deepEqual(unlaunched.types, []);

  console.log('webkit failure evidence check passed');
} finally {
  rmSync(root, { recursive: true, force: true });
}
