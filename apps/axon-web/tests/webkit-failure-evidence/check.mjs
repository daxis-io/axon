// Drives the real fixture through forced failures in a nested Playwright run and checks what it
// leaves behind. Nothing here is uploaded: the nested output lives in a temporary directory.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const config = fileURLToPath(new URL('./playwright.config.ts', import.meta.url));
const root = mkdtempSync(join(tmpdir(), 'webkit-failure-evidence-'));
const wasm = fileURLToPath(new URL('../../src/wasm/axon_web_wasm_bg.wasm', import.meta.url));
const wasmSha256 = existsSync(wasm)
  ? createHash('sha256').update(readFileSync(wasm)).digest('hex')
  : null;

function run(name, grep, env = {}) {
  const output = join(root, name);
  const result = spawnSync(
    'npx',
    ['--no-install', 'playwright', 'test', '--config', config, '--grep', grep, '--output', output],
    {
      encoding: 'utf8',
      env: {
        ...process.env,
        AXON_WEBKIT_FAILURE_EVIDENCE: '1',
        ...env,
      },
    },
  );
  const files = readdirSync(output, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile() && basename(entry.name) === 'webkit-failure.json')
    .map((entry) => readFileSync(join(entry.parentPath, entry.name), 'utf8'));
  const log = result.stdout + result.stderr;
  return { status: result.status, files, log };
}

function failure(name, title) {
  const { status, files, log } = run(name, `cases\\.ts ${title}$`);
  assert.equal(status, 1, `the failing case must still fail:\n${log}`);
  assert.equal(files.length, 1, `expected one evidence file:\n${log}`);
  assert.ok(!files[0].includes('SENTINEL_SECRET') && !files[0].includes('http'), files[0]);
  const evidence = JSON.parse(files[0]);
  console.log(name, JSON.stringify(evidence));
  assert.equal(evidence.case.title, title);
  assert.equal(evidence.wasm_sha256, wasmSha256);
  return evidence;
}

try {
  const passing = run('passing', 'passes');
  assert.equal(passing.status, 0, passing.log);
  assert.deepEqual(passing.files, []);
  assert.ok(!passing.log.includes('webkit failure evidence'), passing.log);

  for (const [name, env] of [
    ['other-engine', { AXON_EVIDENCE_CHECK_PROJECT: 'chromium' }],
    ['not-requested', { AXON_WEBKIT_FAILURE_EVIDENCE: '' }],
  ]) {
    const silent = run(name, 'worker trap', env);
    assert.equal(silent.status, 1, silent.log);
    assert.deepEqual(silent.files, []);
  }

  const trap = failure('trap', 'worker trap');
  assert.equal(trap.failures[0].kind, 'wasm-null-reference');
  assert.equal(trap.failures[0].wasm_export, 'wasm_bindgen__invoke__h0123');
  assert.deepEqual(trap.events, []);

  const page = failure('page', 'page process lost');
  assert.ok(page.events.some((event) => event.type === 'page-crash'));
  assert.ok(!page.events.some((event) => event.type === 'browser-exit'));

  const persistent = failure('persistent', 'persistent page process lost');
  assert.ok(persistent.events.some((event) => event.type === 'page-crash'));

  const browser = failure('browser', 'browser process lost');
  const exit = browser.events.find((event) => event.type === 'browser-exit');
  assert.equal(exit?.signal, 'SIGKILL');
  console.log('webkit failure evidence check passed');
} finally {
  rmSync(root, { recursive: true, force: true });
}
