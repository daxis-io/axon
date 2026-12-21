import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import {
  cpSync,
  copyFileSync,
  createReadStream,
  existsSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { createServer } from 'node:https';
import { tmpdir } from 'node:os';
import { join, resolve, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  evolvedR2History, indexPath as reviewIndex, invalidR2Histories, largeR2History, r2Index,
} from '../../apps/axon-web/tests/fixtures/browser-kernel-r2/tables.ts';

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
const publicTable = 'r2://axon-sdk-fixture/kernel-table';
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

const localFixtureRoot = process.env.AXON_SDK_LOCAL_FIXTURE_ROOT;
const liveS3 = process.env.AXON_SDK_VERIFY_LIVE_S3 === '1';
assert(
  Boolean(localFixtureRoot) !== liveS3,
  'supply the generated SDK fixture with AXON_SDK_LOCAL_FIXTURE_ROOT, or explicitly select the live S3 range smoke',
);
assert(
  !liveS3 || process.env.GITHUB_EVENT_NAME !== 'pull_request',
  'pull request SDK verification requires a local range fixture',
);
const fixture = localFixtureRoot
  ? pathToFileURL(resolve(localFixtureRoot) + sep)
  : new URL('../../apps/axon-web/public/fixtures/s3-perf/', import.meta.url);
const fixtureBytes = readFileSync(new URL('s3-perf-fixture-manifest.json', fixture));
const provenance = JSON.parse(readFileSync(new URL('s3-perf-provenance.json', fixture)));
assert.equal(sha256(fixtureBytes), provenance.manifest_sha256);
const { table_uri, region, expected_latest_version, active_data_files } = JSON.parse(fixtureBytes);
assert.equal(expected_latest_version, 10);
assert.equal(table_uri, provenance.table_uri);
assert.equal(region, provenance.region);
assert.equal(active_data_files.length, 8);
let fixtureServer;
let tableUri = table_uri;
let objectRoot;
if (localFixtureRoot) {
  const key = join(work, 'loopback-key.pem');
  const cert = join(work, 'loopback-cert.pem');
  execFileSync('openssl', [
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-days',
    '1',
    '-subj',
    '/CN=127.0.0.1',
    '-addext',
    'subjectAltName=IP:127.0.0.1',
    '-keyout',
    key,
    '-out',
    cert,
  ]);
  fixtureServer = startFixtureServer(fileURLToPath(fixture), active_data_files, provenance, {
    key: readFileSync(key),
    cert: readFileSync(cert),
  });
  fixtureServer.listen(0, '127.0.0.1');
  await once(fixtureServer, 'listening');
  fixtureServer.unref();
  objectRoot = `https://127.0.0.1:${fixtureServer.address().port}/`;
  tableUri = `${objectRoot}table`;
} else {
  const { hostname, pathname } = new URL(table_uri);
  objectRoot = `https://${hostname}.s3.${region}.amazonaws.com${pathname}/`;
}
const snapshot = {
  table_uri: tableUri,
  snapshot_version: 10,
  partition_column_types: { event_date: 'string', region: 'string' },
  active_files: active_data_files.map(({ relative_path, size_bytes, partition_values }, index) => ({
    path: relative_path,
    url:
      objectRoot +
      (localFixtureRoot
        ? `objects/${index}`
        : relative_path.split('/').map(encodeURIComponent).join('/')),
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
cpSync(join(installed, 'assets'), join(work, 'dist/runtime/assets'), {
  recursive: true,
});
writeFileSync(join(work, 'dist/runtime/asset-manifest.json'), JSON.stringify(manifest));
writeFileSync(
  join(work, 'install-receipt.json'),
  JSON.stringify(
    {
      sha256: sha256(readFileSync(join(work, 'engine.tgz'))),
      payload: files,
      fixtureManifestSha256: provenance.manifest_sha256,
      fixtureOrigin: localFixtureRoot ? 'loopback' : 'public-s3',
      ...(localFixtureRoot ? { publicTable, publicEndpoint: new URL(objectRoot).origin } : {}),
    },
    null,
    2,
  ) + '\n',
);
try {
  for (const name of browsers) {
    const child = spawn(process.execPath, ['browser.mjs', name], {
      cwd: work,
      env,
      stdio: 'inherit',
    });
    const [status] = await once(child, 'exit');
    if (status !== 0) process.exitCode = 1;
  }
} finally {
  fixtureServer?.close();
}

function startFixtureServer(root, files, provenance, tls) {
  const checksumList = readFileSync(join(root, 's3-perf-object-sha256.txt'));
  assert.equal(sha256(checksumList), provenance.object_checksums_sha256);
  const checksums = new Map(
    checksumList
      .toString()
      .trim()
      .split('\n')
      .map((line) => line.split('  ').reverse()),
  );
  const objectRoot = resolve(root, 'table') + sep;
  const objects = files.map(({ relative_path, size_bytes }) => {
    const path = resolve(objectRoot, relative_path);
    assert(path.startsWith(objectRoot), 'fixture object must stay under the table directory');
    const bytes = readFileSync(path);
    assert.equal(bytes.length, size_bytes, relative_path);
    const digest = sha256(bytes);
    assert.equal(digest, checksums.get(`table/${relative_path}`), relative_path);
    return { path, size: size_bytes, etag: `"${digest}"` };
  });
  const kernelPrefix = '/kernel-table/';
  const add = (path) => ({
    add: { path, size: objects[0].size, modificationTime: 1, partitionValues: {}, dataChange: true },
  });
  const logs = new Map([
    ['_delta_log/00000000000000000000.json', Buffer.from([
      { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
      { metaData: {
        id: 'c4bb2745-2a93-4012-a301-24410f4ca88f',
        format: { provider: 'parquet', options: {} },
        schemaString: JSON.stringify({ type: 'struct', fields: [
          { name: 'event_id', type: 'long', nullable: false, metadata: {} },
        ] }),
        partitionColumns: [],
        configuration: {},
      } },
      add('first.parquet'),
    ].map((action) => JSON.stringify(action)).join('\n') + '\n')],
    ['_delta_log/00000000000000000001.json', Buffer.from(JSON.stringify(add('second.parquet')) + '\n')],
  ]);
  const indexPath = '_axon/public-delta-log-index.json';
  logs.set(indexPath, Buffer.from(JSON.stringify({
    schema_version: 1,
    table_uri: publicTable,
    objects: [...logs].map(([relative_path, bytes]) => ({ relative_path, size_bytes: bytes.length })),
  })));
  const reviewTables = new Map([
    ['large', largeR2History()],
    ...[4, 5, 6].map((writer) => [`writer-${writer}`, evolvedR2History(writer)]),
    ...invalidR2Histories.map((invalid) => [invalid, evolvedR2History(4, invalid)]),
  ]);
  return createServer(tls, (request, response) => {
    const index = /^\/objects\/(\d+)$/.exec(request.url)?.[1];
    const kernelPath = request.url.startsWith(kernelPrefix) && request.url.slice(kernelPrefix.length);
    const object = kernelPath === 'first.parquet' || kernelPath === 'second.parquet'
      ? objects[0]
      : objects[index];
    response.setHeader('Access-Control-Allow-Origin', '*');
    response.setHeader('Access-Control-Allow-Headers', 'Range, If-Range');
    response.setHeader('Access-Control-Allow-Methods', 'GET, HEAD');
    response.setHeader('Access-Control-Expose-Headers', 'Accept-Ranges, Content-Range, ETag');
    if (request.method === 'OPTIONS') return response.writeHead(204).end();
    if (request.method !== 'GET' && request.method !== 'HEAD') return response.writeHead(405).end();
    const review = /^\/kernel-review\/([\w-]+)\/(.+)$/.exec(request.url);
    if (review) {
      const [, name, path] = review;
      const table = reviewTables.get(name);
      if (!table) return response.writeHead(404).end();
      const data = table.data.get(path);
      const bytes = path === reviewIndex
        ? Buffer.from(JSON.stringify(r2Index(`r2://axon-sdk-fixture/kernel-review/${name}`, table.logs)))
        : table.logs.get(path) ?? data;
      if (!bytes) return response.writeHead(404).end();
      const range = data ? /^bytes=(\d+)-(\d*)$/.exec(request.headers.range ?? '') : null;
      const start = range ? Number(range[1]) : 0;
      const end = range?.[2] ? Math.min(Number(range[2]), bytes.length - 1) : bytes.length - 1;
      if (start > end || (data && request.headers.range && !range)) {
        return response.writeHead(416, { 'Content-Range': `bytes */${bytes.length}` }).end();
      }
      response.setHeader('Content-Length', end - start + 1);
      if (data) {
        response.setHeader('Accept-Ranges', 'bytes');
        response.setHeader('ETag', `"${sha256(bytes)}"`);
      }
      if (range) response.setHeader('Content-Range', `bytes ${start}-${end}/${bytes.length}`);
      response.writeHead(range ? 206 : 200);
      if (request.method !== 'GET') return response.end();
      if (!data && bytes.length > 512 * 1024) {
        // Deliver large commits in several Fetch chunks so replay cannot assume one read.
        const chunkBytes = 256 * 1024;
        const writeChunk = (offset) => {
          if (response.destroyed) return;
          if (offset + chunkBytes >= bytes.length) return response.end(bytes.subarray(offset));
          response.write(bytes.subarray(offset, offset + chunkBytes));
          setTimeout(() => writeChunk(offset + chunkBytes), 12);
        };
        return writeChunk(0);
      }
      return response.end(bytes.subarray(start, end + 1));
    }
    const log = logs.get(kernelPath);
    if (log) {
      response.setHeader('Content-Type', kernelPath === indexPath ? 'application/json' : 'application/x-ndjson');
      response.setHeader('Content-Length', log.length);
      response.setHeader('ETag', `"${sha256(log)}"`);
      return response.writeHead(200).end(request.method === 'GET' ? log : undefined);
    }
    if (!object) return response.writeHead(404).end();

    const ifRange = request.headers['if-range'];
    const rangeHeader = ifRange && ifRange !== object.etag ? undefined : request.headers.range;
    const range = /^bytes=(\d+)-(\d*)$/.exec(rangeHeader ?? '');
    const start = range ? Number(range[1]) : 0;
    const end = range?.[2] ? Math.min(Number(range[2]), object.size - 1) : object.size - 1;
    if ((rangeHeader && !range) || start > end) {
      return response.writeHead(416, { 'Content-Range': `bytes */${object.size}` }).end();
    }
    response.setHeader('Accept-Ranges', 'bytes');
    response.setHeader('Content-Length', end - start + 1);
    response.setHeader('ETag', object.etag);
    if (range) response.setHeader('Content-Range', `bytes ${start}-${end}/${object.size}`);
    response.writeHead(range ? 206 : 200);
    if (request.method === 'HEAD') response.end();
    else
      createReadStream(object.path, { start, end })
        .on('error', () => response.destroy())
        .pipe(response);
  });
}
