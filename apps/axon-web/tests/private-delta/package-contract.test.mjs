import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { brotliDecompressSync } from 'node:zlib';
import { execFileSync, spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { BROKER_COMMIT, expectedManifest, staticRoutes } from './build-pin.mjs';
import { facadeAssets } from '../../scripts/facade-assets.ts';
import { verifyBuildOutput } from '../../scripts/browser-runtime-build.ts';
import {
  FACADE_GLUE,
  FACADE_MODULE,
  FACADE_MODULE_SHA256,
} from '../../src/services/facade-assets.ts';
import { verifyDist } from '../../../../infra/staging/private-editor/deploy.mjs';

const buildScript = fileURLToPath(
  new URL('../../scripts/browser-runtime-build.ts', import.meta.url),
);
const git = (cwd, ...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();
const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex');
const previewOrigin = 'https://turntable.example.test';
const facadeGlueDigest = '7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f';
const facadeWireDigest = '0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e';

test('only the opt-in build emits the exact hosted checksum package', () => {
  const plugin = facadeAssets();
  const emitted = new Map();
  const ctx = { emitFile: ({ fileName, source }) => emitted.set(fileName, source) };

  plugin.configResolved({ env: {} });
  plugin.generateBundle.call(ctx);
  assert.equal(emitted.size, 0);

  plugin.configResolved({ env: { VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS: 'enabled' } });
  plugin.generateBundle.call(ctx);
  assert.deepEqual(
    [...emitted.keys()],
    ['assets/delta-facade-7e31a4608d7b8f93.js', 'assets/delta-facade-3f2b59c1959ec53c.wasm.br'],
  );
  const legacy = new Map(emitted);
  emitted.clear();
  plugin.configResolved({ env: { VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: previewOrigin } });
  plugin.generateBundle.call(ctx);
  assert.deepEqual(emitted, legacy);

  const [glue, wire] = emitted.values();
  assert.equal(sha256(glue), facadeGlueDigest);
  assert.equal(sha256(wire), facadeWireDigest);
  assert.equal(
    sha256(brotliDecompressSync(wire)),
    '3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019',
  );
});

function candidateCheckout(t) {
  const cwd = mkdtempSync(join(tmpdir(), 'axon-package-test-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  git(cwd, 'init', '-q');
  writeFileSync(join(cwd, '.gitignore'), 'dist/\nstaged/\nbin/\nscripts/\nopt-in/\n');
  git(cwd, 'add', '.gitignore');
  git(
    cwd,
    '-c',
    'user.name=Test',
    '-c',
    'user.email=test@example.test',
    '-c',
    'commit.gpgsign=false',
    'commit',
    '-qm',
    'fixture',
  );
  return { cwd, head: git(cwd, 'rev-parse', 'HEAD') };
}

const runtimeManifest = (head) =>
  JSON.stringify({
    schema_version: 1,
    tier: 'external-memory',
    browser_external_memory: true,
    source_commit: head,
    source_dirty: false,
  });

test('candidate packaging rejects unpinned, dirty, wrong-source and missing default builds', (t) => {
  const { cwd, head } = candidateCheckout(t);
  function refuses(commit, why, origin = '', benchmark = '') {
    const result = spawnSync(
      process.execPath,
      ['--experimental-strip-types', buildScript, 'build-candidate', join(cwd, 'opt-in')],
      {
        cwd,
        encoding: 'utf8',
        env: {
          ...process.env,
          AXON_RUNTIME_BUILD_SOURCE_COMMIT: commit,
          AXON_RUNTIME_BUILD_RESOLVED_COMMIT: head,
          AXON_RUNTIME_BUILD_RESOLVED_DIRTY: 'false',
          VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: origin,
          AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS: benchmark,
        },
      },
    );
    assert.equal(result.status, 1);
    assert.match(result.stderr, why);
  }
  refuses('', /requires AXON_RUNTIME_BUILD_SOURCE_COMMIT/);
  refuses('0'.repeat(40), /resolved Axon source commit did not match/);
  refuses(head, /manifest could not be read from 'dist'/);
  refuses(head, /manifest could not be read from 'dist'/, previewOrigin);
  refuses(head, /requires a Turntable Preview origin/, '', '1');
  for (const origin of [
    'http://turntable.example.test',
    'https://*.example.test',
    'https://turntable.example.test:443',
    'https://user@turntable.example.test',
    previewOrigin + '/',
    previewOrigin + '?preview=1',
    '   ',
  ]) {
    refuses(head, /must be an exact HTTPS origin/, origin);
  }
  mkdirSync(join(cwd, 'dist'));
  writeFileSync(join(cwd, 'dist/axon-runtime-build.json'), runtimeManifest(head));
  refuses(head, /dist\/assets/);
  mkdirSync(join(cwd, 'dist/assets'));
  writeFileSync(join(cwd, 'dist/assets/delta-facade-unexpected.js'), '');
  refuses(head, /default dist must not contain a private Delta facade/);
  writeFileSync(join(cwd, 'untracked'), '');
  refuses(head, /requires a clean source checkout/);
});

test('staged facade changes and broken app wiring prevent a candidate receipt', (t) => {
  const { cwd, head } = candidateCheckout(t);
  for (const dir of ['bin', 'scripts', 'dist/assets', 'staged/assets']) {
    mkdirSync(join(cwd, dir), { recursive: true });
  }
  // Supply staged Vite files and isolate the package gates from the common browser output check.
  writeFileSync(join(cwd, 'bin/npm'), '#!/bin/sh\ncp -R staged "$6"\n', { mode: 0o755 });
  writeFileSync(join(cwd, 'scripts/verify-build-output.sh'), 'exit 0\n');
  for (const dir of ['dist', 'staged']) {
    writeFileSync(join(cwd, dir, 'axon-runtime-build.json'), runtimeManifest(head));
  }
  const plugin = facadeAssets();
  plugin.configResolved({ env: { VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: previewOrigin } });
  const facade = new Map();
  plugin.generateBundle.call({ emitFile: ({ fileName, source }) => facade.set(fileName, source) });
  const binding = `const env = { VITE_AXON_TURNTABLE_PREVIEW_ORIGIN:${JSON.stringify(previewOrigin)} };`;
  const worker = 'assets/brokered-delta-worker-valid.js';
  const entry = 'assets/editor-valid.js';
  const entryCode = `${binding} new Worker(new URL("/${worker}",import.meta.url));`;
  const staged = (file, bytes) => writeFileSync(join(cwd, 'staged', file), bytes);
  const index = `<script type="module" crossorigin src="/${entry}"></script>`;
  staged('index.html', index);
  staged(entry, entryCode);
  staged(worker, binding);
  staged('assets/unreferenced.js', binding);
  for (const [file, bytes] of facade) staged(file, bytes);

  const directory = join(cwd, 'opt-in');
  const cases = [
    [FACADE_GLUE.slice(1), 'changed', facade.get(FACADE_GLUE.slice(1)), /facade glue digest/],
    [
      FACADE_MODULE.slice(1),
      'changed',
      facade.get(FACADE_MODULE.slice(1)),
      /facade Brotli WASM digest/,
    ],
    [entry, '/* origin exists in an unreferenced chunk */', entryCode, /app entry did not embed/],
    [
      'index.html',
      `${index}<link rel="stylesheet" href='https://fonts.googleapis.com/css2'>`,
      index,
      /external Google Fonts reference in index\.html/,
    ],
    [
      'index.html',
      `<!-- ${index} -->${index.replace(entry, 'assets/editor-missing.js')}`,
      index,
      /index.html must reference one built Vite module entry/,
    ],
    [
      entry,
      entryCode.replace(worker, 'assets/brokered-delta-worker-missing.js'),
      entryCode,
      /app must reference a built private worker/,
    ],
  ];
  for (const [file, changed, original, expectedError] of cases) {
    staged(file, changed);
    const result = spawnSync(
      process.execPath,
      ['--experimental-strip-types', buildScript, 'build-candidate', directory],
      {
        cwd,
        encoding: 'utf8',
        env: {
          ...process.env,
          PATH: `${join(cwd, 'bin')}:${process.env.PATH}`,
          AXON_RUNTIME_BUILD_SOURCE_COMMIT: head,
          VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: previewOrigin,
          AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS: '1',
        },
      },
    );
    assert.equal(result.status, 1);
    assert.match(result.stderr, expectedError);
    assert(!existsSync(join(directory, 'candidate.json')));
    rmSync(directory, { recursive: true });
    staged(file, original);
  }
});

test(
  'packaged candidate matches its clean source and exact static bytes',
  {
    skip: !process.env.AXON_PRIVATE_READER_CANDIDATE_DIR,
  },
  () => {
    const directory = process.env.AXON_PRIVATE_READER_CANDIDATE_DIR;
    const origin = process.env.AXON_EXPECTED_TURNTABLE_PREVIEW_ORIGIN;
    const commit = process.env.AXON_RUNTIME_BUILD_SOURCE_COMMIT;
    assert.match(commit, /^[0-9a-f]{40}$/);
    const dist = origin ? join(directory, 'static') : directory;
    verifyBuildOutput(dist, commit);
    const glue = readFileSync(join(dist, FACADE_GLUE));
    const wire = readFileSync(join(dist, FACADE_MODULE));
    assert.equal(sha256(glue), facadeGlueDigest);
    assert.equal(sha256(wire), facadeWireDigest);
    const receiptPath = join(directory, 'candidate.json');
    if (!origin) {
      assert(!existsSync(receiptPath));
      assert(!existsSync(join(directory, 'static')));
      return;
    }

    const receipt = JSON.parse(readFileSync(receiptPath, 'utf8'));
    const benchmark = process.env.AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS === '1';
    const inventory = readFileSync(join(directory, 'bundle-manifest.json'));
    const attestation = join(directory, 'engine-wasm-stack-attestation.json');
    assert.deepEqual(receipt, {
      schema: 'axon.turntable-staging-candidate.v2',
      axon_commit: commit,
      app_version: JSON.parse(readFileSync('package.json', 'utf8')).version,
      turntable_origin: origin,
      ...(benchmark ? { editor_font_policy: 'system-fallback' } : {}),
      app_entry_path: receipt.app_entry_path,
      worker_path: receipt.worker_path,
      engine_wasm_path: receipt.engine_wasm_path,
      engine_wasm_attestation_sha256: sha256(readFileSync(attestation)),
      private_facade: {
        glue_path: FACADE_GLUE.slice(1),
        glue_sha256: sha256(glue),
        wasm_brotli_path: FACADE_MODULE.slice(1),
        wasm_brotli_sha256: sha256(wire),
        wasm_decoded_sha256: sha256(brotliDecompressSync(wire)),
      },
      bundle_manifest_sha256: sha256(inventory),
    });
    const files = Object.fromEntries(
      readdirSync(dist, { recursive: true })
        .filter((file) => statSync(join(dist, file)).isFile())
        .map((file) => [file, sha256(readFileSync(join(dist, file)))]),
    );
    assert.deepEqual(JSON.parse(inventory), files);
    for (const file of Object.keys(files).filter((file) => file.endsWith('.html'))) {
      const fonts = /fonts\.(?:googleapis|gstatic)\.com/gi;
      const ordinary = readFileSync(join('dist', file), 'utf8');
      const packaged = readFileSync(join(dist, file), 'utf8');
      const ordinaryFonts = ordinary.match(fonts);
      if (file === 'index.html') assert.equal(ordinaryFonts?.length, 3);
      assert.deepEqual(packaged.match(fonts), benchmark ? null : ordinaryFonts, file);
    }
    const index = readFileSync(join(dist, 'index.html'), 'utf8');
    assert(
      index.includes(
        `<script type="module" crossorigin src="/${receipt.app_entry_path}"></script>`,
      ),
    );
    const app = readFileSync(join(dist, receipt.app_entry_path), 'utf8');
    const binding = `VITE_AXON_TURNTABLE_PREVIEW_ORIGIN:${JSON.stringify(origin)}`;
    assert(app.includes(binding));
    assert.match(receipt.worker_path, /^assets\/brokered-delta-worker-.*\.js$/);
    assert(app.includes(`new Worker(new URL("/${receipt.worker_path}",import.meta.url)`));
    assert(readFileSync(join(dist, receipt.worker_path), 'utf8').includes(binding));
    const wasm = receipt.engine_wasm_path;
    assert.match(wasm, /^assets\/.*\.wasm$/);
    assert.equal(files[wasm], sha256(readFileSync(join('dist', wasm))));
    assert.equal(receipt.private_facade.wasm_decoded_sha256, FACADE_MODULE_SHA256);
    const compressed = join(directory, 'engine.wasm.br');
    assert.equal(sha256(brotliDecompressSync(readFileSync(compressed))), files[wasm]);
    execFileSync('bash', [
      '../../tests/conformance/verify_wasm_stack_attestation.sh',
      '--attestation',
      attestation,
      '--axon-commit',
      commit,
      '--stack-lock',
      '../../wasm-stack.lock.toml',
      '--cargo-lock',
      '../../Cargo.lock',
      '--wasm',
      join(dist, wasm),
      '--compressed-asset',
      compressed,
    ]);
  },
);

test('static route plan adds precisely two index rewrites and rejects route collisions', () => {
  assert.deepEqual(
    [...staticRoutes({ 'index.html': 'hash', 'assets/a.js': 'hash' })],
    [
      ['/', 'index.html'],
      ['/connect', 'index.html'],
      ['/index.html', 'index.html'],
      ['/assets/a.js', 'assets/a.js'],
    ],
  );
  assert.throws(() => staticRoutes({}), /missing index.html/);
  assert.throws(() => staticRoutes({ 'index.html': '', connect: '' }), /supplemental route/);
});

test(
  'candidate static inventory rejects independently added and missing paths',
  {
    skip: !BROKER_COMMIT,
  },
  (t) => {
    const cwd = mkdtempSync(join(tmpdir(), 'axon-path-test-'));
    t.after(() => rmSync(cwd, { recursive: true, force: true }));
    for (const file of Object.keys(expectedManifest())) {
      const fullPath = join(cwd, file);
      mkdirSync(join(fullPath, '..'), { recursive: true });
      writeFileSync(fullPath, '');
    }
    assert.throws(() => verifyDist(cwd), /dist differs from the selected manifest/);
    writeFileSync(join(cwd, 'extra.txt'), '');
    assert.throws(() => verifyDist(cwd), /static paths differ/);
    rmSync(join(cwd, 'extra.txt'));
    rmSync(join(cwd, 'index.html'));
    assert.throws(() => verifyDist(cwd), /static paths differ/);
  },
);

test('only explicit dispatch packages and uploads the candidate, isolated from release', () => {
  const workflow = (name) =>
    readFileSync(new URL('../../../../.github/workflows/' + name, import.meta.url), 'utf8');
  const ci = workflow('ci.yml');
  const browser = ci
    .split('\n  browser-external-memory-artifact:\n')[1]
    .split(/\n {2}[\w-]+:\n/)[0];
  const dispatch =
    "if: github.event_name == 'workflow_dispatch' && inputs.private_reader_candidate";
  const step = (name) => browser.split('- name: ' + name + '\n')[1]?.split('\n      - name:')[0];
  const buildCandidate = 'Package the opt-in private-reader staging candidate';
  const build = step(buildCandidate);
  const defaultBuild = 'Build and verify the spill-capable browser artifact';
  const deps = 'Install verifier dependencies';
  const install = 'Install browsers for the production bundle and external-memory qualification';
  const testEditor = 'Test the Turntable Preview editor against a loopback candidate';
  const testReader = 'Test the opt-in private reader';
  const upload = 'Upload the opt-in private-reader staging candidate';
  const focused = step(testReader);
  const uploadStep = step(upload);
  for (const gatedStep of [build, focused, uploadStep]) {
    assert.equal(gatedStep.trim().split('\n')[0], dispatch);
  }
  assert.match(ci, /turntable_preview_origin:\n[^\n]+\n\s+type: string\n\s+required: false/);
  assert.match(ci, /private_reader_candidate:\n[^\n]+\n\s+type: boolean\n\s+default: false/);
  assert.match(
    ci,
    /turntable_benchmark_system_fonts:\n[^\n]+\n\s+type: boolean\n\s+default: false/,
  );
  assert.match(step(deps), /apt-get install[^\n]*\bbrotli\b/);
  assert.match(step(defaultBuild), /run: npm run build/);
  assert.doesNotMatch(step(defaultBuild), /VITE_AXON_|inputs\./);
  assert.match(build, /AXON_RUNTIME_BUILD_SOURCE_COMMIT: \$\{\{ github\.sha \}\}/);
  assert.match(build, /AXON_RUNTIME_BUILD_REQUIRE_CLEAN: "1"/);
  assert.match(
    build,
    /VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: \$\{\{ inputs\.turntable_preview_origin \}\}/,
  );
  assert.match(
    build,
    /browser-runtime-build\.ts build-candidate \\\n\s+"\$RUNNER_TEMP\/axon-web-private-reader-candidate"/,
  );
  assert.doesNotMatch(build.split('run:')[1], /inputs\.turntable_preview_origin/);
  for (const gatedStep of [build, focused]) {
    assert.match(
      gatedStep,
      /AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS: \$\{\{ inputs\.turntable_benchmark_system_fonts && '1' \|\| '0' \}\}/,
    );
  }
  assert.match(step(install), /python3 scripts\/install-playwright-browsers\.py/);
  const installer = readFileSync(
    new URL('../../scripts/install-playwright-browsers.py', import.meta.url),
    'utf8',
  );
  assert.match(installer, /^BROWSERS = \[.*"chromium".*\]/m);
  assert.match(installer, /"install-deps", \*BROWSERS/);
  assert.match(installer, /"install", \*BROWSERS/);
  const editor = step(testEditor);
  assert.match(editor, /github\.event_name == 'pull_request' \|\|/);
  assert.match(
    editor,
    /github\.event_name == 'workflow_dispatch' && inputs\.private_reader_candidate &&\s+inputs\.turntable_benchmark_system_fonts && inputs\.turntable_preview_origin == 'https:\/\/127\.0\.0\.1:18443'/,
  );
  assert.doesNotMatch(editor, /AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS:/);
  assert.match(
    editor,
    /AXON_TURNTABLE_EDITOR_CANDIDATE_DIR: .*'axon-web-turntable-editor-loopback' \|\| 'axon-web-private-reader-candidate'/,
  );
  assert.match(
    editor,
    /if \[\[ "\$GITHUB_EVENT_NAME" == pull_request \]\]; then\s+[^]*build-candidate[^]*\bfi\n/,
  );
  assert.match(editor, /--test tests\/private-delta\/turntable-editor\.test\.mjs/);
  assert.match(
    focused,
    /AXON_EXPECTED_TURNTABLE_PREVIEW_ORIGIN: \$\{\{ inputs\.turntable_preview_origin \}\}/,
  );
  assert.match(
    focused,
    /AXON_PRIVATE_READER_CANDIDATE_DIR: \$\{\{ runner\.temp \}\}\/axon-web-private-reader-candidate/,
  );
  assert.match(focused, /AXON_RUNTIME_BUILD_SOURCE_COMMIT: \$\{\{ github\.sha \}\}/);
  assert.match(focused, /node --experimental-strip-types --test/);
  assert.match(focused, /tests\/private-delta\/turntable-preview\.test\.mjs/);
  assert.match(focused, /tests\/private-delta\/package-contract\.test\.mjs/);
  assert(
    uploadStep
      .trim()
      .split('\n')
      .map((line) => line.trim())
      .includes(
        "name: ${{ inputs.turntable_preview_origin != '' && 'axon-web-turntable-staging-candidate' || 'axon-web-private-reader-staging-candidate' }}",
      ),
  );
  assert.match(uploadStep, /uses: actions\/upload-artifact@v4/);
  assert.match(
    uploadStep,
    /^\s*path: \$\{\{ runner\.temp \}\}\/axon-web-private-reader-candidate$/m,
  );
  const steps = [deps, defaultBuild, buildCandidate, install, testEditor, testReader, upload];
  const positions = steps.map((name) => browser.indexOf('- name: ' + name + '\n'));
  assert(
    positions.every(
      (position, index) => position >= 0 && (!index || position > positions[index - 1]),
    ),
  );
  const releaseJob = ci.split('\n  wasm-stack-release-qualification:')[1];
  assert.match(releaseJob, /github\.event_name == 'push' && github\.ref == 'refs\/heads\/main'/);
  const release = workflow('deploy-axon-web.yml');
  assert.match(release, /run\.event !== "push" \|\| run\.head_branch !== "main"/);
  assert.match(release, /name: axon-web-qualified-prebuilt/);
  for (const releasePath of [releaseJob, release]) {
    assert.doesNotMatch(
      releasePath,
      /private.reader.candidate|turntable.*candidate|VITE_AXON_(BFF_AUTH_SERVICE_CONNECTORS|TURNTABLE_PREVIEW_ORIGIN)/i,
    );
  }
});
