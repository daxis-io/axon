import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  cpSync,
  copyFileSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const tarball = process.argv[2] && resolve(process.argv[2]);
assert(tarball && existsSync(tarball) && statSync(tarball).isFile(), 'SDK tarball is required');

const browsers = process.argv.slice(3);
if (browsers.length === 0) browsers.push('chromium');
for (const name of browsers) {
  assert(['chromium', 'firefox', 'webkit'].includes(name), `unknown browser: ${name}`);
}
assert.equal(new Set(browsers).size, browsers.length, 'duplicate browser');

const here = fileURLToPath(new URL('.', import.meta.url));
const work = mkdtempSync(join(realpathSync(tmpdir()), 'axon-sdk-consumer-'));
console.log(`Clean consumer: ${work}`);
const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex');
const { HOME, PATH, TMPDIR, PLAYWRIGHT_BROWSERS_PATH } = process.env;
const env = {
  HOME,
  PATH,
  TMPDIR,
  PLAYWRIGHT_BROWSERS_PATH,
  npm_config_userconfig: join(work, '.npmrc'),
  npm_config_globalconfig: '/dev/null',
};
const run = (command, args) => execFileSync(command, args, { cwd: work, env, stdio: 'inherit' });
for (const file of [
  'package.json',
  'package-lock.json',
  'tsconfig.json',
  'index.html',
  'main.ts',
  'browser.mjs',
]) {
  copyFileSync(join(here, 'consumer', file), join(work, file));
}
copyFileSync(tarball, join(work, 'engine.tgz'));

const fixture = new URL('../../apps/axon-web/public/fixtures/s3-perf/', import.meta.url);
const fixtureBytes = readFileSync(new URL('s3-perf-fixture-manifest.json', fixture));
const provenance = JSON.parse(readFileSync(new URL('s3-perf-provenance.json', fixture)));
assert.equal(sha256(fixtureBytes), provenance.manifest_sha256);
const { table_uri, region, expected_latest_version, active_data_files } = JSON.parse(fixtureBytes);
assert.equal(expected_latest_version, 10);
assert.equal(table_uri, provenance.table_uri);
assert.equal(region, provenance.region);
assert.equal(active_data_files.length, 8);
const { hostname, pathname } = new URL(table_uri);
const snapshot = {
  table_uri,
  snapshot_version: 10,
  partition_column_types: { event_date: 'string', region: 'string' },
  active_files: active_data_files.map(({ relative_path, size_bytes, partition_values }) => ({
    path: relative_path,
    url: `https://${hostname}.s3.${region}.amazonaws.com${pathname}/${relative_path.split('/').map(encodeURIComponent).join('/')}`,
    size_bytes,
    partition_values,
  })),
};
writeFileSync(join(work, 'snapshot.json'), JSON.stringify(snapshot));
run('npm', ['ci', '--ignore-scripts', '--no-audit', '--no-fund']);
run('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund', '--no-save', './engine.tgz']);

const installed = join(work, 'node_modules/@axon/browser-engine');
assert.equal(realpathSync(installed), installed, 'tarball install must not be linked');
const manifest = JSON.parse(readFileSync(join(installed, 'asset-manifest.json')));
const packageManifest = JSON.parse(readFileSync(join(installed, 'package.json')));
assert.equal(manifest.schema, 'axon.browser-engine-assets.v1');
assert.deepEqual(Object.keys(manifest.assets).sort(), ['child', 'coordinator', 'glue', 'wasm']);
const payload = [
  'LICENSE',
  'README.md',
  'package.json',
  'index.js',
  'index.d.ts',
  'asset-manifest.json',
];
for (const { path, sha256: digest } of Object.values(manifest.assets)) {
  assert.match(path, /^assets\/[\w-]+\.(js|wasm)$/);
  const asset = join(installed, path);
  assert(existsSync(asset), `required SDK asset missing: ${path}`);
  assert.equal(sha256(readFileSync(asset)), digest, path);
  payload.push(path);
}
if (process.env.AXON_CI_BUILD_COMMIT) {
  assert.equal(packageManifest.private, true, 'CI build must not be publishable');
  assert.equal(manifest.source.ciBuild.source_commit, process.env.AXON_CI_BUILD_COMMIT);
  assert.equal(manifest.source.commit, process.env.AXON_CI_BUILD_COMMIT);
  assert.equal(manifest.source.ciBuild.source_dirty, false);
  assert.equal(manifest.assets.wasm.sha256, manifest.assets.wasm.buildSha256);
} else {
  assert.equal(packageManifest.private, undefined, 'qualified preview must be publishable');
  assert.equal(packageManifest.publishConfig?.access, 'public');
  assert.equal(manifest.assets.wasm.sha256, manifest.source.qualification.attestation.wasm_sha256);
}
const files = execFileSync('tar', ['-tzf', join(work, 'engine.tgz')])
  .toString()
  .trim()
  .split('\n');
assert.deepEqual(files.sort(), payload.map((file) => `package/${file}`).sort());

const bin = (name) => join(work, 'node_modules/.bin', name);
run(bin('tsc'), ['--project', 'tsconfig.json']);
run(bin('vite'), ['build', '--base=/preview/']);
cpSync(join(installed, 'assets'), join(work, 'dist/runtime/assets'), { recursive: true });
writeFileSync(join(work, 'dist/runtime/asset-manifest.json'), JSON.stringify(manifest));
writeFileSync(
  join(work, 'install-receipt.json'),
  JSON.stringify(
    {
      sha256: sha256(readFileSync(join(work, 'engine.tgz'))),
      payload: files,
      fixtureManifestSha256: provenance.manifest_sha256,
    },
    null,
    2,
  ) + '\n',
);
for (const name of browsers) {
  try {
    run(process.execPath, ['browser.mjs', name]);
  } catch (error) {
    console.error(`FAIL ${name}: ${error.message}`);
    process.exitCode = 1;
  }
}
