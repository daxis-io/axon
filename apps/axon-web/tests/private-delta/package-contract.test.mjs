import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { brotliDecompressSync } from 'node:zlib';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { BROKER_COMMIT, expectedManifest, staticRoutes } from './build-pin.mjs';
import { facadeAssets } from '../../scripts/facade-assets.ts';
import { verifyDist } from '../../../../infra/staging/private-editor/deploy.mjs';

const buildScript = fileURLToPath(
  new URL('../../scripts/browser-runtime-build.ts', import.meta.url),
);
const git = (cwd, ...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();

test('only the opt-in build emits the exact hosted checksum package', () => {
  const plugin = facadeAssets();
  const emitted = new Map();
  const ctx = { emitFile: ({ fileName, source }) => emitted.set(fileName, source) };
  const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex');

  plugin.configResolved({ env: {} });
  plugin.generateBundle.call(ctx);
  assert.equal(emitted.size, 0);

  plugin.configResolved({ env: { VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS: 'enabled' } });
  plugin.generateBundle.call(ctx);
  assert.deepEqual(
    [...emitted.keys()],
    ['assets/delta-facade-7e31a4608d7b8f93.js', 'assets/delta-facade-3f2b59c1959ec53c.wasm.br'],
  );
  const [glue, wire] = emitted.values();
  assert.equal(sha256(glue), '7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f');
  assert.equal(sha256(wire), '0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e');
  assert.equal(
    sha256(brotliDecompressSync(wire)),
    '3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019',
  );
});

test('the first-party Daxis reader emits the same pinned facade and refuses to share a BFF build', () => {
  const plugin = facadeAssets();
  const emitted = new Map();
  const ctx = { emitFile: ({ fileName, source }) => emitted.set(fileName, source) };
  const pinned = [
    'assets/delta-facade-7e31a4608d7b8f93.js',
    'assets/delta-facade-3f2b59c1959ec53c.wasm.br',
  ];
  const target = 'https://axon-private.test';

  plugin.configResolved({
    env: {
      VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
      VITE_AXON_DAXIS_FIRST_PARTY_TARGET: target,
    },
  });
  plugin.generateBundle.call(ctx);
  assert.deepEqual([...emitted.keys()], pinned);

  assert.throws(
    () =>
      plugin.configResolved({
        env: {
          VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS: 'enabled',
          VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
          VITE_AXON_DAXIS_FIRST_PARTY_TARGET: target,
        },
      }),
    /cannot be combined/,
  );
  assert.throws(
    () =>
      plugin.configResolved({
        env: {
          VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
          VITE_AXON_DAXIS_FIRST_PARTY_TARGET: 'https://axon-private.test/x',
        },
      }),
    /explicit origin/,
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
  function refuses(commit, why) {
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
        },
      },
    );
    assert.equal(result.status, 1);
    assert.match(result.stderr, why);
  }
  refuses('', /requires AXON_RUNTIME_BUILD_SOURCE_COMMIT/);
  refuses('0'.repeat(40), /resolved Axon source commit did not match/);
  refuses(head, /manifest could not be read from 'dist'/);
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
  assert.match(build, /browser-runtime-build\.ts build-candidate/);
  assert(step('Upload the opt-in private-reader staging candidate')?.includes(dispatch));
  assert.match(
    ci.split('\n  wasm-stack-release-qualification:')[1],
    /github\.event_name == 'push' && github\.ref == 'refs\/heads\/main'/,
  );
  const release = workflow('deploy-axon-web.yml');
  assert.match(release, /run\.event !== "push" \|\| run\.head_branch !== "main"/);
  assert.match(release, /name: axon-web-qualified-prebuilt/);
  assert.doesNotMatch(release, /private.reader.candidate|VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS/);
});

test('the first-party Daxis candidate is manual, validated, and separate from the BFF candidate', () => {
  const ci = readFileSync(new URL('../../../../.github/workflows/ci.yml', import.meta.url), 'utf8');
  const step = (name) => ci.split('- name: ' + name + '\n')[1]?.split('\n      - name:')[0];
  const dispatch =
    "if: github.event_name == 'workflow_dispatch' && inputs.daxis_first_party_target != ''";
  const build = step('Package the first-party Daxis reader staging candidate');
  assert(build?.includes(dispatch));
  assert.match(build, /\^https:\/\//);
  assert.match(build, /VITE_AXON_DAXIS_FIRST_PARTY_READER: enabled/);
  assert.doesNotMatch(build, /VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS/);
  assert(step('Upload the first-party Daxis reader staging candidate')?.includes(dispatch));
  assert.match(ci, /daxis_first_party_target:\n[\s\S]*?default: ''/);
});
