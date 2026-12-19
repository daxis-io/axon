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

test('candidate packaging rejects unpinned, dirty, wrong-source and missing default builds', (t) => {
  const cwd = mkdtempSync(join(tmpdir(), 'axon-package-test-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  git(cwd, 'init', '-q');
  writeFileSync(join(cwd, '.gitignore'), 'dist/\n');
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
  const head = git(cwd, 'rev-parse', 'HEAD');
  function refuses(commit, why, origin = '') {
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
  for (const origin of [previewOrigin + '/', 'http://turntable.example.test', '   ']) {
    refuses(head, /must be an exact HTTPS origin/, origin);
  }
  mkdirSync(join(cwd, 'dist'));
  writeFileSync(
    join(cwd, 'dist/axon-runtime-build.json'),
    JSON.stringify({
      schema_version: 1,
      tier: 'external-memory',
      browser_external_memory: true,
      source_commit: head,
      source_dirty: false,
    }),
  );
  refuses(head, /dist\/assets/);
  mkdirSync(join(cwd, 'dist/assets'));
  writeFileSync(join(cwd, 'dist/assets/delta-facade-unexpected.js'), '');
  refuses(head, /default dist must not contain a private Delta facade/);
  writeFileSync(join(cwd, 'untracked'), '');
  refuses(head, /requires a clean source checkout/);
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
    const inventory = readFileSync(join(directory, 'bundle-manifest.json'));
    const attestation = join(directory, 'wasm-stack-attestation.json');
    assert.deepEqual(receipt, {
      schema: 'axon.turntable-staging-candidate.v1',
      axon_commit: commit,
      app_version: JSON.parse(readFileSync('package.json', 'utf8')).version,
      turntable_origin: origin,
      worker_path: receipt.worker_path,
      wasm_path: receipt.wasm_path,
      facade_decoded_wasm_sha256: FACADE_MODULE_SHA256,
      bundle_manifest_sha256: sha256(inventory),
      wasm_attestation_sha256: sha256(readFileSync(attestation)),
    });
    const files = Object.fromEntries(
      readdirSync(dist, { recursive: true })
        .filter((file) => statSync(join(dist, file)).isFile())
        .map((file) => [file, sha256(readFileSync(join(dist, file)))]),
    );
    assert.deepEqual(JSON.parse(inventory), files);
    assert.match(receipt.worker_path, /^assets\/brokered-delta-worker-.*\.js$/);
    assert(readFileSync(join(dist, receipt.worker_path), 'utf8').includes(origin));
    assert.match(receipt.wasm_path, /^assets\/.*\.wasm$/);
    assert.equal(files[receipt.wasm_path], sha256(readFileSync(join('dist', receipt.wasm_path))));
    assert.equal(sha256(brotliDecompressSync(wire)), receipt.facade_decoded_wasm_sha256);
    const compressed = join(directory, 'runtime.wasm.br');
    assert.equal(sha256(brotliDecompressSync(readFileSync(compressed))), files[receipt.wasm_path]);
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
      join(dist, receipt.wasm_path),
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
  const dispatch =
    "if: github.event_name == 'workflow_dispatch' && inputs.private_reader_candidate";
  const step = (name) => ci.split('- name: ' + name + '\n')[1]?.split('\n      - name:')[0];
  const build = step('Package the opt-in private-reader staging candidate');
  assert(build?.includes(dispatch));
  assert.match(build, /AXON_RUNTIME_BUILD_SOURCE_COMMIT: \$\{\{ github\.sha \}\}/);
  assert.match(build, /AXON_RUNTIME_BUILD_REQUIRE_CLEAN: "1"/);
  assert.match(
    build,
    /VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: \$\{\{ inputs\.turntable_preview_origin \}\}/,
  );
  assert.match(build, /browser-runtime-build\.ts build-candidate/);
  assert.doesNotMatch(build.split('run:')[1], /inputs\.turntable_preview_origin/);
  const install = 'Install browsers for the production bundle and external-memory qualification';
  const testReader = 'Test the opt-in private reader';
  const upload = 'Upload the opt-in private-reader staging candidate';
  const focused = step(testReader);
  assert.match(step(install), /playwright install --with-deps chromium/);
  assert(focused?.includes(dispatch));
  assert.match(focused, /node --experimental-strip-types --test/);
  assert.match(focused, /tests\/private-delta\/turntable-preview\.test\.mjs/);
  assert.match(focused, /tests\/private-delta\/package-contract\.test\.mjs/);
  assert(step(upload)?.includes(dispatch));
  assert.match(
    step(upload),
    /axon-web-turntable-staging-candidate.*axon-web-private-reader-staging-candidate/,
  );
  const position = (name) => ci.indexOf('- name: ' + name);
  assert(position(install) < position(testReader) && position(testReader) < position(upload));
  assert.match(
    ci.split('\n  wasm-stack-release-qualification:')[1],
    /github\.event_name == 'push' && github\.ref == 'refs\/heads\/main'/,
  );
  const release = workflow('deploy-axon-web.yml');
  assert.match(release, /run\.event !== "push" \|\| run\.head_branch !== "main"/);
  assert.match(release, /name: axon-web-qualified-prebuilt/);
  assert.doesNotMatch(
    release,
    /private.reader.candidate|turntable.*candidate|VITE_AXON_(BFF_AUTH_SERVICE_CONNECTORS|TURNTABLE_PREVIEW_ORIGIN)/i,
  );
});
