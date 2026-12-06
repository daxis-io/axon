#!/usr/bin/env node
// Hosted verification of the staging target, without a browser. Writes a receipt that contains no
// secret: no bypass, operator key, session token or grant ID (checked before writing).
//
//   node infra/staging/private-editor/verify.mjs --stack <name> --receipt <path> [--operator-dir <dir>]
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:https';
import { once } from 'node:events';
import { brotliDecompressSync } from 'node:zlib';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import assert from 'node:assert/strict';
import { DEFAULT_OPERATOR_DIR, readOperator, writePrivate } from './operator-files.mjs';
import { deploymentCookie, projectSession } from './operator.mjs';
import { expectedManifest, FULL_NAME, BUILD_SOURCE, MANIFEST_SHA256 } from './deploy.mjs';
import { loadFixture, FIXTURE_REVISION } from './fixture.mjs';

const RUNNER = '8bd7b122c06b6465a3d6d5563cefb107aeb72426';
const here = dirname(fileURLToPath(import.meta.url));
const sha256 = (b) => createHash('sha256').update(b).digest('hex');
const { values } = parseArgs({
  options: {
    receipt: { type: 'string' },
    stack: { type: 'string' },
    'operator-dir': { type: 'string', default: DEFAULT_OPERATOR_DIR },
  },
});
const operator = readOperator(values['operator-dir']);
const origin = operator.origin;
const bypass = { 'x-vercel-protection-bypass': operator.bypassSecret };
const secrets = [operator.bypassSecret, operator.operatorKey];
const receipt = { schema: 'axon.private-editor-staging-verification.v1', origin, checks: {} };
const temp = mkdtempSync(join(tmpdir(), 'axon-staging-verify-'));

// Raw HTTPS like the #178 runner: no redirect following and no transparent Brotli decoding, so
// hashes are of the exact wire bodies.
async function http(path, { method = 'GET', headers = {}, body, cookie } = {}) {
  const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
  const req = request(new URL(path, origin), {
    method,
    headers: {
      'accept-encoding': 'identity',
      ...headers,
      ...(cookie && { cookie }),
      ...(payload && { 'content-type': 'application/json', 'content-length': payload.length }),
    },
    signal: AbortSignal.timeout(60_000),
  });
  req.end(payload);
  const [res] = await once(req, 'response');
  const chunks = [];
  for await (const chunk of res) chunks.push(chunk);
  const bytes = Buffer.concat(chunks);
  const get = (name) => {
    const v = res.headers[name.toLowerCase()];
    return Array.isArray(v) ? v.join(', ') : (v ?? null);
  };
  return { status: res.statusCode, headers: { get }, bytes, json: () => JSON.parse(bytes) };
}

async function session(scope) {
  const s = await projectSession(origin, operator, { scope, ttlSeconds: 1800 });
  secrets.push(s.cookies[0].value);
  return 'private_session=' + s.cookies[0].value;
}
const planReq = (cookie, requestId, snapshotVersion, fullName = FULL_NAME) =>
  http('/v1/catalog/read-access-plan', {
    method: 'POST',
    headers: { ...bypass, 'x-daxis-request-id': requestId },
    cookie,
    body: { fullName, snapshotVersion },
  });
const grantOp = (cookie, requestId, grantId, action, body) =>
  http(`/object-grants/${grantId}/${action}`, {
    method: 'POST',
    headers: { ...bypass, 'x-daxis-request-id': requestId },
    cookie,
    body,
  });
const rangeReq = (cookie, requestId, grantId, path, start, end) =>
  http(`/object-grants/${grantId}/range?` + new URLSearchParams({ path, start, end }), {
    headers: { ...bypass, 'x-daxis-request-id': requestId },
    cookie,
  });
async function grantOf(res) {
  assert.equal(res.status, 200);
  const plan = res.json();
  secrets.push(plan.grantId);
  return plan;
}

try {
  // 1. Served bytes are the #175 enabled build, before any project session exists.
  const manifest = expectedManifest();
  let checked = 0;
  // Every recorded file plus both HTML routes (a superset of the #178 runner's 24 paths).
  for (const path of ['connect', '', ...Object.keys(manifest)]) {
    const res = await http('/' + path, { headers: bypass });
    assert.equal(res.status, 200, path);
    assert.equal(
      sha256(res.bytes),
      manifest[path === 'connect' || path === '' ? 'index.html' : path],
      path,
    );
    if (path.endsWith('.wasm.br')) {
      assert.equal(res.headers.get('content-encoding'), 'br');
      assert.equal(res.headers.get('content-type').split(';')[0], 'application/wasm');
      receipt.module = {
        path,
        wireBytes: res.bytes.length,
        wireSha256: sha256(res.bytes),
        decodedSha256: sha256(brotliDecompressSync(res.bytes)),
        cdnCache: res.headers.get('x-vercel-cache'),
      };
      assert.equal(
        receipt.module.decodedSha256,
        '26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a',
      );
    }
    checked++;
  }
  const build = JSON.parse((await http('/axon-runtime-build.json', { headers: bypass })).bytes);
  assert.equal(build.source_commit, BUILD_SOURCE);
  receipt.build = {
    sourceCommit: build.source_commit,
    manifestSha256: MANIFEST_SHA256,
    verifiedPaths: checked,
  };

  // 2. Deployment protection: nothing is reachable without Vercel access.
  const outside = {};
  for (const [name, path, method] of [
    ['index', '/', 'GET'],
    ['module', '/' + receipt.module.path, 'GET'],
    ['plan', '/v1/catalog/read-access-plan', 'POST'],
    ['stagingHealth', '/v1/staging-test/health', 'GET'],
  ]) {
    const res = await http(path, {
      method,
      body: method === 'POST' ? { fullName: FULL_NAME, snapshotVersion: 7 } : undefined,
    });
    const location = res.headers.get('location') ?? '';
    assert(
      res.status === 401 ||
        (res.status >= 300 && res.status < 400 && location.startsWith('https://vercel.com/sso')),
      name,
    );
    outside[name] = res.status;
  }
  receipt.checks.withoutDeploymentAccess = outside;

  // 3. Private storage rejects anonymous list and data GET.
  const { objects, removedKey } = loadFixture();
  const bucket = JSON.parse(
    execFileSync(
      'aws',
      [
        '--region',
        'us-east-2',
        '--output',
        'json',
        'cloudformation',
        'describe-stacks',
        '--stack-name',
        values.stack,
        '--query',
        'Stacks[0].Outputs',
      ],
      { encoding: 'utf8' },
    ),
  ).find((o) => o.OutputKey === 'Bucket').OutputValue;
  const dataKey = objects.find((o) => o.path.includes('%') && o.path !== removedKey).path;
  const anonymous = [];
  for (const url of [
    `https://${bucket}.s3.us-east-2.amazonaws.com/?list-type=2`,
    `https://${bucket}.s3.us-east-2.amazonaws.com/orders/${dataKey.replaceAll('%', '%25')}`,
  ])
    anonymous.push((await fetch(url, { signal: AbortSignal.timeout(20_000) })).status);
  assert.deepEqual(anonymous, [403, 403]);
  receipt.checks.anonymousStorageStatus = anonymous;

  // 4. With deployment access only, the broker and operator plane stay closed.
  const noSession = await planReq(undefined, randomUUID(), 7);
  const forged = await planReq('private_session=' + 'A'.repeat(43), randomUUID(), 7);
  const noOperator = await http('/v1/staging-test/session', {
    method: 'POST',
    headers: bypass,
    body: {},
  });
  const wrongOperator = await http('/v1/staging-test/session', {
    method: 'POST',
    headers: { ...bypass, 'x-axon-staging-operator': 'B'.repeat(43) },
    body: {},
  });
  assert.deepEqual(
    [noSession.status, forged.status, noOperator.status, wrongOperator.status],
    [401, 401, 401, 401],
  );
  assert.equal(noSession.json().code, 'session_required');
  receipt.checks.unauthenticatedBroker = {
    noSession: 401,
    forgedSession: 401,
    noOperatorKey: 401,
    wrongOperatorKey: 401,
  };

  // The deployed broker reaches storage only through its OIDC-federated role.
  const health = await http('/v1/staging-test/health', {
    headers: { ...bypass, 'x-axon-staging-operator': operator.operatorKey },
  });
  assert.equal(health.status, 200);
  const { ok, stagingCommit, s3HeadStatus, authority } = health.json();
  assert(ok && s3HeadStatus === 200 && /^[0-9a-f]{40}$/.test(stagingCommit));
  receipt.deployment = { stagingCommit, authority, oidcRoleStorageHead: s3HeadStatus };

  // 5. Snapshot-scope controls, as in tests/private-delta/editor.mjs.
  const snap = await session('snapshot');
  const scopeId = randomUUID();
  const v6 = await grantOf(await planReq(snap, scopeId, 6));
  assert.equal((await planReq(snap, randomUUID(), 6)).headers.get('x-axon-snapshot-version'), '6');
  const statuses = [];
  for (const path of [
    '_delta_log/00000000000000000007.json',
    removedKey,
    '../another-project/private.parquet',
  ])
    statuses.push((await grantOp(snap, scopeId, v6.grantId, 'head', { path })).status);
  statuses.push((await planReq(snap, scopeId, 7)).status);
  statuses.push((await planReq(snap, scopeId, 6, 'other.project.orders')).status);
  statuses.push(
    (
      await grantOp(snap, randomUUID(), v6.grantId, 'head', {
        path: '_delta_log/00000000000000000006.json',
      })
    ).status,
  );
  assert.deepEqual(statuses, [403, 403, 403, 403, 403, 403]);
  const inScope = await grantOp(snap, scopeId, v6.grantId, 'head', {
    path: '_delta_log/00000000000000000006.json',
  });
  assert.equal(inScope.status, 200);
  receipt.checks.snapshotScope = {
    laterCommit: 403,
    removedFile: 403,
    traversal: 403,
    changedPin: 403,
    changedName: 403,
    otherExecution: 403,
    inScopeHead: 200,
  };

  // 6. Table scope: an independent v6 grant lists v6-v8 with checkpoint and sidecar, reads v7/v8.
  const table = await session('table');
  const tableId = randomUUID();
  const t6 = await grantOf(await planReq(table, tableId, 6));
  const listed = await grantOp(table, tableId, t6.grantId, 'list', { prefix: '_delta_log/' });
  assert.equal(listed.status, 200);
  const inventory = listed.json().objects;
  const commits = inventory
    .flatMap(({ path }) => /^_delta_log\/(\d{20})\.json$/.exec(path)?.[1] ?? [])
    .map(Number);
  assert.deepEqual(commits, [6, 7, 8]);
  assert(inventory.some((o) => o.path.startsWith('_delta_log/00000000000000000005.checkpoint.')));
  assert(inventory.some((o) => o.path.startsWith('_delta_log/_sidecars/')));
  const later = [];
  for (const [version, digest] of [
    [7, 'd37f36419c4fe4ea41d1eeb5c563856694cdec476dbdf32fc1cfbbed64747cc5'],
    [8, 'd3589581bb6fb75ec68bba7967e870596bcaa40fbc53590549088a986f6049ba'],
  ]) {
    const path = '_delta_log/' + String(version).padStart(20, '0') + '.json';
    const entry = inventory.find((o) => o.path === path);
    const read = await rangeReq(table, tableId, t6.grantId, path, 0, entry.sizeBytes);
    assert.equal(read.status, 206);
    assert.equal(sha256(read.bytes), digest);
    assert(read.headers.get('content-range') && read.headers.get('etag'));
    later.push({ version, bytes: entry.sizeBytes, sha256: digest });
  }
  const pctRead = await rangeReq(table, tableId, t6.grantId, dataKey, 0, 4);
  assert.equal(pctRead.status, 206);
  assert.equal(pctRead.bytes.toString(), 'PAR1');
  assert.equal(
    (
      await grantOp(table, tableId, t6.grantId, 'head', {
        path: '../another-project/private.parquet',
      })
    ).status,
    403,
  );
  receipt.checks.tableScope = {
    listedCommits: commits,
    checkpoint: true,
    sidecar: true,
    laterReadable: later,
    literalPercentDataRange: 206,
    traversal: 403,
  };

  // 7. Controlled renewal through the runner's adapter, checked by #178's own evidence contract.
  writeFileSync(
    join(temp, 'staging-evidence.mjs'),
    execFileSync('git', [
      'show',
      RUNNER + ':apps/axon-web/tests/private-delta/staging-evidence.mjs',
    ]),
  );
  const { stagingCommand, phaseEvidence } = await import(
    pathToFileURL(join(temp, 'staging-evidence.mjs')).href
  );
  const sessionFile = join(temp, 'session.json');
  writePrivate(sessionFile, {
    origin,
    cookies: [{ name: 'private_session', value: table.split('=')[1] }],
  });
  process.env.AXON_PRIVATE_SESSION_FILE = sessionFile;
  process.env.AXON_STAGING_OPERATOR_DIR = operator.dir;
  const adapter = join(here, 'control.mjs');
  assert.deepEqual(
    stagingCommand(adapter, { action: 'capabilities', origin, fullName: FULL_NAME }),
    { renewal: true },
  );
  const dataKeys = objects.filter(
    (o) => !o.path.startsWith('_delta_log/') && o.path !== removedKey,
  );
  receipt.checks.renewal = {};
  for (const phase of ['approved', 'denied']) {
    const startedAtMs = Date.now();
    stagingCommand(adapter, {
      action: 'arm',
      origin,
      fullName: FULL_NAME,
      phase,
      browser: 'none',
      snapshotVersion: 7,
    });
    const id = randomUUID();
    const first = await grantOf(await planReq(table, id, 7));
    const firstLifetimeMs = first.expiresAtEpochMs - startedAtMs;
    const [a, b] = dataKeys;
    assert.equal((await rangeReq(table, id, first.grantId, a.path, 0, a.sizeBytes)).status, 206);
    const expired = await rangeReq(table, id, first.grantId, b.path, 0, b.sizeBytes);
    assert.equal(expired.status, 403);
    assert.equal(expired.json().code, 'grant_expired');
    const renewal = await planReq(table, id, 7);
    let retry = null;
    if (phase === 'approved') {
      const second = await grantOf(renewal);
      const again = await rangeReq(table, id, second.grantId, b.path, 0, b.sizeBytes);
      assert.equal(again.status, 206);
      assert.equal(sha256(again.bytes), b.sha256);
      retry = 206;
    } else assert.equal(renewal.status, 403);
    const input = {
      action: 'collect',
      origin,
      fullName: FULL_NAME,
      phase,
      browser: 'none',
      snapshotVersion: 7,
      requestIds: [id],
      startedAtMs,
      endedAtMs: Date.now(),
    };
    const evidence = stagingCommand(adapter, input);
    const layers = phaseEvidence(input, evidence);
    receipt.checks.renewal[phase] = {
      firstGrantLifetimeMs: firstLifetimeMs,
      renewalStatus: renewal.status,
      exactRetryStatus: retry,
      operations: evidence.operations.map(({ action, status, generation, code, start, end }) => ({
        action,
        status,
        generation,
        ...(code && { code }),
        ...(start !== undefined && { start, end }),
      })),
      layers,
    };
  }
  // The arm was consumed: a following execution receives an ordinary grant.
  const ordinary = await grantOf(await planReq(table, randomUUID(), 7));
  assert(ordinary.expiresAtEpochMs - Date.now() > 50_000);
  receipt.checks.armOneShot = true;

  for (const cookie of [snap, table])
    await http('/v1/staging-test/control', {
      method: 'POST',
      headers: { ...bypass, 'x-axon-staging-operator': operator.operatorKey },
      cookie,
      body: { action: 'revoke' },
    });
  assert.equal((await planReq(table, randomUUID(), 7)).status, 401);
  receipt.checks.revokedSessionRejected = 401;
  receipt.fixtureRevision = FIXTURE_REVISION;
  receipt.fullName = FULL_NAME;
  receipt.verifiedAt = new Date().toISOString();

  const text = JSON.stringify(receipt, null, 2) + '\n';
  for (const s of secrets) assert(!text.includes(s), 'receipt contains a secret');
  writeFileSync(resolve(values.receipt), text);
  console.log(JSON.stringify({ ok: true, receipt: resolve(values.receipt) }));
} finally {
  rmSync(temp, { recursive: true, force: true });
}
