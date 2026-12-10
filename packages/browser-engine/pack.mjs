import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { brotliDecompressSync } from 'node:zlib';
import { checkWorkerAssets } from './worker-assets.mjs';

const here = fileURLToPath(new URL('.', import.meta.url));
const repo = fileURLToPath(new URL('../../', import.meta.url));
const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex');
const run = (cmd, args, cwd = repo) =>
  execFileSync(cmd, args, { cwd, maxBuffer: 64 * 1024 * 1024 });
const unpack = (archive, path) => run('unzip', ['-p', resolve(archive), path]);
const args = process.argv.slice(2);
const ciBuild = args[0] === '--ci-dist';
const source = (path) => run('git', ['show', `${commit}:${path}`]);
let commit, output, entries, readAsset, qualification, qualifiedWasm;
if (ciBuild) {
  const [, directory, head, destination] = args;
  assert.match(head, /^[a-f0-9]{40}$/);
  assert.equal(run('git', ['rev-parse', 'HEAD']).toString().trim(), head);
  commit = head;
  output = destination;
  entries = readdirSync(directory, { recursive: true }).map((path) => 'static/' + path);
  readAsset = (path) => readFileSync(join(directory, path.slice('static/'.length)));
} else {
  const [prebuilt, prebuiltDigest, evidence, evidenceDigest, destination] = args;
  assert(
    prebuilt && evidence && destination && prebuiltDigest && evidenceDigest,
    'usage: node pack.mjs <prebuilt.zip> <prebuilt sha256> <evidence.zip> <evidence sha256> <new output dir>',
  );
  output = destination;
  for (const [archive, digest] of [
    [prebuilt, prebuiltDigest],
    [evidence, evidenceDigest],
  ]) {
    assert.equal(sha256(readFileSync(archive)), digest.replace(/^sha256:/, ''), archive);
  }
  const release = JSON.parse(unpack(evidence, 'release-manifest.json'));
  const attestation = JSON.parse(unpack(evidence, 'wasm-stack-attestation.json'));
  commit = release.axon_commit;
  assert.match(commit, /^[a-f0-9]{40}$/);
  assert.equal(release.schema, 'axon.qualified-wasm-release.v1');
  assert.equal(attestation.schema, 'axon.wasm-stack-attestation.v1');
  assert.equal(attestation.axon_commit, commit);
  assert.equal(sha256(source('Cargo.lock')), attestation.cargo_lock_sha256);
  assert.equal(sha256(source('wasm-stack.lock.toml')), attestation.stack_lock_sha256);
  entries = run('unzip', ['-Z1', resolve(prebuilt)])
    .toString()
    .trimEnd()
    .split('\n');
  readAsset = (path) => unpack(prebuilt, path);
  qualification = {
    ...release,
    prebuiltSha256: prebuiltDigest.replace(/^sha256:/, ''),
    evidenceSha256: evidenceDigest.replace(/^sha256:/, ''),
    attestation,
  };
  const wasmPath = asset(/^static\/assets\/axon_web_wasm_bg-[\w-]+\.wasm$/);
  assert.equal(wasmPath, release.wasm_path);
  qualifiedWasm = readAsset(wasmPath);
  const compressed = unpack(evidence, `${basename(wasmPath)}.br`);
  assert.equal(sha256(qualifiedWasm), attestation.wasm_sha256);
  assert.equal(sha256(compressed), attestation.compressed_asset_sha256);
  assert.deepEqual(brotliDecompressSync(compressed), qualifiedWasm);
}
const runtime = JSON.parse(readAsset('static/axon-runtime-build.json'));
assert.equal(runtime.schema_version, 1);
assert.equal(runtime.tier, 'external-memory');
assert.equal(runtime.browser_external_memory, true);
assert.equal(runtime.source_dirty, false);
assert.equal(runtime.source_commit, commit);

function asset(pattern) {
  const paths = entries.filter((path) => pattern.test(path));
  assert.equal(paths.length, 1, `expected one asset matching ${pattern}`);
  return paths[0];
}
const paths = {
  coordinator: asset(/^static\/assets\/sandbox-query-worker-[\w-]+\.js$/),
  child: asset(/^static\/assets\/sandbox-query-child-worker-[\w-]+\.js$/),
  glue: asset(/^static\/assets\/axon_web_wasm-[\w-]+\.js$/),
  wasm: asset(/^static\/assets\/axon_web_wasm_bg-[\w-]+\.wasm$/),
};
const out = resolve(output);
mkdirSync(out);
const stage = join(out, 'package');
mkdirSync(join(stage, 'assets'), { recursive: true });
const assets = {};
const emitted = new Set(entries);
for (const [role, originalPath] of Object.entries(paths)) {
  const original = role === 'wasm' && qualifiedWasm ? qualifiedWasm : readAsset(originalPath);
  const path = originalPath.slice('static/'.length);
  let bytes = original;
  if (role !== 'wasm') {
    const dependency = role === 'coordinator' ? paths.child : paths.wasm;
    const from = `new URL("${dependency.slice('static'.length)}",import.meta.url)`;
    const to = `new URL("./${basename(dependency)}",import.meta.url)`;
    const js = original.toString();
    assert.equal(js.split(from).length, 2, `expected one asset URL in ${originalPath}`);
    const relocated = js.replace(from, to);
    checkWorkerAssets(relocated, originalPath, Object.values(paths), emitted);
    bytes = Buffer.from(relocated);
  }
  writeFileSync(join(stage, path), bytes);
  assets[role] = {
    path,
    sha256: sha256(bytes),
    ...(ciBuild ? { buildSha256: sha256(original) } : { qualifiedSha256: sha256(original) }),
  };
}

const sdkPath = 'apps/axon-web/src/axon-browser-sdk.ts';
const sdk = source(sdkPath);
const sdkInput = join(out, 'index.ts');
writeFileSync(sdkInput, sdk);
run('npm', [
  'exec',
  '--yes',
  '--ignore-scripts',
  '--package=typescript@5.9.3',
  '--',
  'tsc',
  sdkInput,
  '--strict',
  '--declaration',
  '--target',
  'ESNext',
  '--module',
  'ESNext',
  '--lib',
  'ESNext,DOM,DOM.Iterable',
  '--outDir',
  stage,
]);
const packageManifest = JSON.parse(readFileSync(join(here, 'package.json'), 'utf8'));
assert.equal(packageManifest.private, true, 'the source package must not be publishable');
if (!ciBuild) {
  delete packageManifest.private;
  packageManifest.publishConfig = { access: 'public' };
}
writeFileSync(join(stage, 'package.json'), JSON.stringify(packageManifest, null, 2) + '\n');
copyFileSync(join(here, 'README.md'), join(stage, 'README.md'));
writeFileSync(join(stage, 'LICENSE'), source('LICENSE'));
const manifest = {
  schema: 'axon.browser-engine-assets.v1',
  source: {
    commit,
    sdk: { path: sdkPath, sha256: sha256(sdk) },
    ...(ciBuild ? { ciBuild: runtime } : { qualification }),
  },
  assets,
};
writeFileSync(join(stage, 'asset-manifest.json'), JSON.stringify(manifest, null, 2) + '\n');

const [pack] = JSON.parse(
  run('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', out], stage),
);
const tarball = join(out, pack.filename);
const receipt = { tarball, sha256: sha256(readFileSync(tarball)), pack, manifest };
writeFileSync(join(out, 'pack-receipt.json'), JSON.stringify(receipt, null, 2) + '\n');
console.log(tarball);
