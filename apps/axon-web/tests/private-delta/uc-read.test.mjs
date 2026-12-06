import assert from 'node:assert/strict';
import test from 'node:test';
import { chmodSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  hash,
  projectTable,
  projectVend,
  projectGetObject,
  verifyUcRead,
  browserRead,
} from './uc-read.mjs';

const name = 'trial.test.orders',
  id = '00000000-0000-4000-8000-000000000001';
const root = 's3://trial/orders',
  key = 'orders/part.parquet',
  time = 1700000000000;
const reader = hash('reader'),
  denied = hash('denied'),
  authority = hash('issuer');
const runId = 'test-run',
  requestID = 's3-test-request';
const plan = {
  fullName: name,
  tableId: id,
  tableRoot: root,
  grantId: 'one',
  plan_type: 'brokered_delta',
  policyAuthority: { authority: 'unity_catalog', directExternalEngineRead: 'confirmed' },
};
const range = { requestId: runId, grantId: 'one', path: 'part.parquet', s3RequestId: requestID };
const body = {
  aws_temp_credentials: {
    access_key_id: 'test-id',
    secret_access_key: 'test-secret',
    session_token: 'test-token',
  },
  url: root,
  expiration_time: time + 60000,
};
const get = {
  eventSource: 's3.amazonaws.com',
  eventName: 'GetObject',
  eventTime: new Date(time).toISOString(),
  requestID,
  userIdentity: { accessKeyId: 'test-id' },
  requestParameters: { bucketName: 'trial', key },
};
const request = { table_id: id, operation: 'READ' };
const denial = { error_code: 'PERMISSION_DENIED' };
const post = {
  method: 'POST',
  path: '/api/2.1/unity-catalog/temporary-table-credentials',
  request,
};
const vend = (status, body) => projectVend({ ...post, status, body });
function fixture() {
  return {
    run: {
      mode: 'hosted-uc-read',
      status: 'incomplete',
      browser: 'chromium',
      version: 7,
      origin: hash('https://trial.test'),
      authority,
      reader,
      denied,
      trialStart: time - 2000,
      trialEnd: time + 2000,
      start: time - 100,
      end: time + 500,
      ...browserRead(name, runId, plan, [range]),
      ipcSha256: hash('fixture IPC'),
    },
    evidence: {
      source: 'live-uc-s3',
      origin: hash('https://trial.test'),
      authority,
      table: {
        ...projectTable({
          method: 'GET',
          path: '/api/2.1/unity-catalog/tables/' + name,
          status: 200,
          body: {
            catalog_name: 'trial',
            schema_name: 'test',
            name: 'orders',
            table_id: id,
            storage_location: root,
            data_source_format: 'DELTA',
          },
        }),
        principal: reader,
        at: time - 1000,
      },
      issue: { ...vend(200, body), principal: reader, at: time },
      noGrant: { ...vend(403, denial), principal: denied, at: time + 1000 },
      storage: projectGetObject(get),
    },
  };
}
test('mocked projections join a v7 browser data range to a UC-issued credential and a separate denied reader', () => {
  const { run, evidence } = fixture();
  assert.equal(verifyUcRead(run, evidence).status, 'verified');
  const json = JSON.stringify({ run, evidence });
  for (const s of [requestID, runId, root, key, name, id, 'test-secret', 'test-token', 'test-id'])
    assert(!json.includes(s));
});
test('the offline command requires both independent pins and prints only the scoped result', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-uc-test-'));
  t.after(() => rmSync(dir, { recursive: true }));
  const { run, evidence } = fixture();
  const files = [join(dir, 'run'), join(dir, 'evidence')];
  [run, evidence].forEach((obj, i) => writeFileSync(files[i], JSON.stringify(obj)));
  const pins = {
    AXON_UC_RUN_SHA256: hash(JSON.stringify(run)),
    AXON_UC_EVIDENCE_SHA256: hash(JSON.stringify(evidence)),
  };
  const cli = fileURLToPath(new URL('./uc-read.mjs', import.meta.url));
  const execute = (args, env = pins) =>
    spawnSync(process.execPath, args, { env, encoding: 'utf8' });
  const result = execute([cli, ...files]);
  assert.equal(result.status, 0);
  assert.equal(result.stderr, '');
  const verified = JSON.parse(result.stdout);
  assert.equal(verified.status, 'verified');
  assert.equal(verified.runSha256, pins.AXON_UC_RUN_SHA256);
  assert.equal(verified.evidenceSha256, pins.AXON_UC_EVIDENCE_SHA256);

  function incomplete(args, env) {
    const result = execute(args, env);
    assert.equal(result.status, 1);
    assert.equal(result.stdout, '');
    assert.match(result.stderr, /UC read incomplete/);
  }
  incomplete([cli]);
  for (const bad of [join(dir, 'missing'), dir]) {
    incomplete([cli, bad, files[1]]);
    incomplete([cli, files[0], bad]);
  }
  if (process.getuid?.() > 0) {
    for (const file of files) {
      chmodSync(file, 0);
      incomplete([cli, ...files]);
      chmodSync(file, 0o600);
    }
  }
  for (const key of Object.keys(pins))
    incomplete([cli, ...files], { ...pins, [key]: hash('other') });
  const label = JSON.stringify(plan);
  writeFileSync(files[1], label);
  incomplete([cli, ...files], { ...pins, AXON_UC_EVIDENCE_SHA256: hash(label) });

  const link = join(dir, 'verify.mjs');
  symlinkSync(cli, link);
  incomplete([link]);
  incomplete(['--preserve-symlinks', link]);
});
test('importing the offline verifier has no CLI output or exit status side effects', () => {
  const cli = fileURLToPath(new URL('./uc-read.mjs', import.meta.url));
  const result = spawnSync(
    process.execPath,
    ['--input-type=module', '-e', 'await import(process.argv[1])', cli],
    {
      encoding: 'utf8',
    },
  );
  assert.equal(result.status, 0);
  assert.equal(result.stdout, '');
  assert.equal(result.stderr, '');
});
test('a plan label alone, stale or unrelated evidence, and substituted controls never qualify', () => {
  const { run, evidence } = fixture();
  assert.throws(() => verifyUcRead(run));
  for (const change of [
    (r) => (r.mode = 'hosted-staging-test-broker'),
    (r) => (r.mode = 'hosted-origin'),
    (r) => (r.mode = 'loopback-runner-validation'),
    (_, e) => (e.origin = hash('https://another.test')),
    (r) => (r.version = 6),
    (r) => (r.ranges = []),
    (_, e) => (e.source = 'mocked'),
    (_, e) => (e.authority = hash('other')),
    (_, e) => (e.table.name = hash('other')),
    (_, e) => (e.table.root = hash('other')),
    (_, e) => (e.table.id = hash('other')),
    (_, e) => (e.table.principal = denied),
    (_, e) => (e.issue.principal = denied),
    (_, e) => (e.issue.operation = 'READ_WRITE'),
    (_, e) => (e.issue.status = 403),
    (_, e) => delete e.issue.accessKey,
    (_, e) => (e.issue.at = time - 200),
    (_, e) => (e.issue.expires = time),
    (_, e) => (e.storage.accessKey = hash('other')),
    (_, e) => (e.storage.object = hash('other')),
    (_, e) => (e.storage.request = hash('other')),
    (_, e) => (e.storage.at = time + 5000),
    (_, e) => (e.noGrant.at = time + 3000),
    (_, e) => (e.noGrant.principal = reader),
    (_, e) => (e.noGrant.id = hash('other')),
    (_, e) => (e.noGrant.status = 401),
    (_, e) => (e.noGrant.code = 'grant_expired'),
    (_, e) => (e.noGrant.accessKey = e.issue.accessKey),
    (_, e) => (e.noGrant.operation = 'READ_WRITE'),
    (_, e) => (e.issue.root = hash('other')),
  ]) {
    const [r, e] = structuredClone([run, evidence]);
    change(r, e);
    assert.throws(() => verifyUcRead(r, e));
  }
});
test('projection requires actual temporary credentials, authenticated denial and successful data GET', () => {
  for (const bad of [
    { url: root },
    { ...body, expiration_time: null },
    { ...body, aws_temp_credentials: {} },
    { ...body, aws_temp_credentials: { ...body.aws_temp_credentials, session_token: '' } },
  ])
    assert.throws(() => vend(200, bad));
  for (const [s, b] of [
    [401, denial],
    [403, { ...denial, r2_temp_credentials: {} }],
    [403, { code: 'blocked' }],
    [403, { ...denial, ...body }],
    [404, {}],
  ])
    assert.throws(() => vend(s, b));
  assert.throws(() =>
    projectVend({
      ...post,
      path: '/api/2.1/unity-catalog/temporary-path-credentials',
      status: 200,
      body,
    }),
  );
  assert.throws(() => projectGetObject({ ...get, errorCode: 'AccessDenied' }));
  for (const patch of [
    { grantId: 'other' },
    { requestId: 'other' },
    { path: '_delta_log/part.parquet' },
    { s3RequestId: undefined },
  ])
    assert.equal(browserRead(name, runId, plan, [{ ...range, ...patch }]).ranges.length, 0);
  assert.throws(() =>
    browserRead(name, runId, { ...plan, policyAuthority: { authority: 'delta_sharing' } }, [range]),
  );
});

test(
  'isolated UC server table, credential response and authenticated denial',
  {
    skip: !process.env.AXON_LOCAL_UC_PORT,
  },
  async () => {
    const port = Number(process.env.AXON_LOCAL_UC_PORT);
    assert(Number.isInteger(port) && port > 0 && port <= 65535);
    const fullName = process.env.AXON_PRIVATE_TABLE;
    assert(/^[a-z_]\w*\.[a-z_]\w*\.[a-z_]\w*$/i.test(fullName));
    const reader = readFileSync(process.env.AXON_LOCAL_UC_READER_FILE, 'utf8').trim();
    const denied = readFileSync(process.env.AXON_LOCAL_UC_DENIED_FILE, 'utf8').trim();
    assert(reader && denied && reader !== denied);
    async function call(path, token, body) {
      const res = await fetch('http://127.0.0.1:' + port + '/api/2.1/unity-catalog/' + path, {
        redirect: 'error',
        signal: AbortSignal.timeout(10000),
        method: body ? 'POST' : 'GET',
        headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json' },
        body: JSON.stringify(body),
      });
      return {
        path: new URL(res.url).pathname,
        method: body ? 'POST' : 'GET',
        request: body,
        status: res.status,
        body: await res.json(),
      };
    }
    const lookup = await call('tables/' + fullName, reader);
    const table = projectTable(lookup);
    assert.equal(table.name, hash(fullName));
    const req = { table_id: lookup.body.table_id, operation: 'READ' };
    for (const [principal, expected] of [
      [reader, 200],
      [denied, 403],
    ]) {
      const exchange = await call('temporary-table-credentials', principal, req);
      assert.equal(exchange.status, expected);
      const observed = projectVend(exchange);
      assert.equal(observed.id, table.id);
      if (exchange.status === 200) {
        assert.equal(observed.root, table.root);
        assert(observed.expires > Date.now());
      }
    }
  },
);
