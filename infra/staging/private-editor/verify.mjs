#!/usr/bin/env node
// HTTP-level verification of the bound staging deployment. No browser runs here; browser coverage
// is the #178 runner's job.
//
// Both ends of the privacy claim are tied to ONE identity: the provider-verified deployment (team,
// project, immutable deployment ID, preview target, origin), the deployment's own runtime ID and
// broker commit, the owned stack, the tableRoot the broker actually returns, and the bucket's
// actual inventory compared with the pinned fixture and the broker's baked inventory.
//
// The receipt contains no bypass, operator key, session token or grant ID (checked before writing).
// Access-control invariants under concurrency and failure are exercised locally in test/, not by
// probing the live deployment.
//
// The receipt keeps the schema and fields the #178 runner reads (see README, "Verification
// receipt") and is written only after every comparison passed, with `status: "verified"`.
//
//   node infra/staging/private-editor/verify.mjs --origin <requested origin> \
//     --expect-commit <40-hex broker commit> --receipt <path> [--operator-dir <dir>]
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
import { projectSession, revokeSession } from './operator.mjs';
import {
  expectedManifest,
  FULL_NAME,
  BUILD_SOURCE,
  MANIFEST_SHA256,
  WASM_SHA256,
} from './deploy.mjs';
import { loadFixture, FIXTURE_REVISION } from './fixture.mjs';
import { readBinding, providerApi, checkDeployment, PINNED } from './binding.mjs';
import { bucketObjects, bucketPrivacy, describeOwnedStack } from './aws-operator.mjs';
import { inventorySha256 } from './broker/lib/inventory.mjs';
import { staticRoutes } from '../../../apps/axon-web/tests/private-delta/build-pin.mjs';

const RUNNER = '8bd7b122c06b6465a3d6d5563cefb107aeb72426';
const here = dirname(fileURLToPath(import.meta.url));
const sha256 = (b) => createHash('sha256').update(b).digest('hex');
const { values } = parseArgs({
  options: {
    receipt: { type: 'string' },
    origin: { type: 'string' },
    'expect-commit': { type: 'string' },
    'operator-dir': { type: 'string', default: DEFAULT_OPERATOR_DIR },
  },
});
const dir = resolve(values['operator-dir']);
const requestedOrigin = values.origin;
const expectedCommit = values['expect-commit'];
assert(
  /^https:\/\/[a-z0-9.-]+$/.test(requestedOrigin ?? ''),
  '--origin must be a bare https origin',
);
assert(/^[0-9a-f]{40}$/.test(expectedCommit ?? ''), '--expect-commit must be a 40-hex commit');
// Fail closed before any secret is read into a request: the binding must be provider-verified and
// name exactly the requested origin and expected broker commit.
const binding = readBinding(dir);
assert.equal(binding.origin, requestedOrigin, 'binding is not the requested origin');
assert.equal(
  binding.meta.stagingCommit,
  expectedCommit,
  'bound broker commit is not the expected commit',
);
const api = providerApi(dir);
const expectations = {
  id: binding.deployment.id,
  url: binding.deployment.url,
  stagingCommit: expectedCommit,
  stack: binding.meta.stack,
};
const providerView = (d) => ({
  api: '/v13/deployments/' + d.id,
  ownerId: d.ownerId,
  team: { id: d.team.id, slug: d.team.slug },
  projectId: d.projectId,
  projectName: d.name,
  deploymentId: d.id,
  url: d.url,
  origin: 'https://' + d.url,
  target: (d.target ?? null) === null ? 'preview' : d.target,
  readyState: d.readyState,
  public: d.public,
  createdAt: d.createdAt,
  oidcSubject: d.oidcTokenClaims.sub,
  meta: {
    purpose: d.meta.purpose,
    stagingCommit: d.meta.stagingCommit,
    stack: d.meta.stack,
    buildSource: d.meta.buildSource,
    fixture: d.meta.fixture,
  },
  fetchedAt: new Date().toISOString(),
});
const providerAtStart = providerView(
  checkDeployment(api('/v13/deployments/' + binding.deployment.id), expectations),
);
assert.equal(providerAtStart.origin, requestedOrigin);
assert.equal(providerAtStart.meta.buildSource, BUILD_SOURCE);
assert.equal(providerAtStart.meta.fixture, FIXTURE_REVISION);
const manifest = expectedManifest();
const operator = readOperator(dir);
const origin = binding.origin;
const bypass = { 'x-vercel-protection-bypass': operator.bypassSecret };
const secrets = [operator.bypassSecret, operator.operatorKey];
const temp = mkdtempSync(join(tmpdir(), 'axon-staging-verify-'));
// Fields read by the #178 runner (qualificationTarget) are kept at their v1 locations: origin,
// fullName, fixtureRevision, build.manifestSha256, deployment.authority, deployment.stagingCommit.
const receipt = {
  schema: 'axon.private-editor-staging-verification.v1',
  status: 'incomplete',
  coverage: 'http-only (no browser)',
  origin,
  fullName: FULL_NAME,
  fixtureRevision: FIXTURE_REVISION,
  expected: {
    origin: requestedOrigin,
    stagingCommit: expectedCommit,
    teamId: PINNED.teamId,
    teamSlug: PINNED.teamSlug,
    projectId: PINNED.projectId,
    projectName: PINNED.projectName,
    target: 'preview',
    oidcSubject: PINNED.oidcSubject,
  },
  provider: { atStart: providerAtStart },
  checks: {},
};

// Raw HTTPS: no redirect following and no transparent Brotli decoding.
async function http(path, { method = 'GET', headers = {}, body, cookie } = {}) {
  const url = new URL(path, origin);
  assert.equal(url.origin, origin);
  const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
  const req = request(url, {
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

const sessions = [];
async function revokeSessions() {
  const results = await Promise.allSettled(
    sessions.map((file) => revokeSession(binding, operator, file)),
  );
  for (let i = results.length - 1; i >= 0; i--) {
    if (results[i].status === 'fulfilled' && results[i].value === 200) sessions.splice(i, 1);
  }
  assert.equal(sessions.length, 0, 'Unconfirmed revocations. Owner-only files retained at ' + temp);
}

async function session(scope) {
  const s = await projectSession(binding, operator, { scope, ttlSeconds: 1800 });
  secrets.push(s.cookies[0].value);
  const file = join(temp, scope + '-' + sessions.length + '.json');
  writePrivate(file, { origin, deploymentId: binding.deployment.id, cookies: s.cookies });
  sessions.push(file);
  return { cookie: 'private_session=' + s.cookies[0].value, file };
}
const planReq = (cookie, requestId, snapshotVersion) =>
  http('/v1/catalog/read-access-plan', {
    method: 'POST',
    headers: { ...bypass, 'x-daxis-request-id': requestId },
    cookie,
    body: { fullName: FULL_NAME, snapshotVersion },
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
  // 1. The running broker reports the bound deployment, project, commit and stack.
  const health = await http('/v1/staging-test/health', {
    headers: { ...bypass, 'x-axon-staging-operator': operator.operatorKey },
  });
  assert.equal(health.status, 200);
  const h = health.json();
  assert.equal(h.deploymentId, binding.deployment.id, 'runtime deployment differs from binding');
  assert.equal(h.projectId, PINNED.projectId);
  assert.equal(h.vercelEnv, 'preview');
  assert.equal(h.stagingCommit, binding.meta.stagingCommit, 'broker source differs from binding');
  assert.equal(h.stack, binding.meta.stack);
  assert.equal(h.stagingCommit, expectedCommit);
  assert.equal(h.authority, 'mock_broker');
  assert.equal(h.buildSourceCommit, BUILD_SOURCE);
  assert.equal(h.manifestSha256, MANIFEST_SHA256);
  receipt.health = {
    deploymentId: h.deploymentId,
    projectId: h.projectId,
    vercelEnv: h.vercelEnv,
    stagingCommit: h.stagingCommit,
    stack: h.stack,
    bucket: h.bucket,
    table: h.table,
    tableRoot: h.tableRoot,
    inventorySha256: h.inventorySha256,
    configSha256: h.configSha256,
    authority: h.authority,
    oidcRoleStorageHead: h.s3HeadStatus,
  };

  // 2. The stack is ours (tags, status) and is the one the broker uses.
  const stack = describeOwnedStack(binding.meta.stack);
  assert.equal(h.bucket, stack.Bucket);
  assert.equal(h.table, stack.Table);
  receipt.stack = {
    name: stack.name,
    id: stack.id,
    bucket: stack.Bucket,
    table: stack.Table,
    roleArn: stack.RoleArn,
  };

  // 3. Compare every served file with the selected clean build.
  const routes = staticRoutes(manifest);
  for (const [path, file] of routes) {
    const res = await http(path, { headers: bypass });
    assert.equal(res.status, 200, path);
    assert.equal(
      sha256(res.bytes),
      manifest[file],
      path,
    );
    if (path.endsWith('.wasm.br')) {
      assert.equal(res.headers.get('content-encoding'), 'br');
      assert.equal(res.headers.get('content-type').split(';')[0], 'application/wasm');
      receipt.module = {
        path: file,
        wireBytes: res.bytes.length,
        wireSha256: sha256(res.bytes),
        decodedSha256: sha256(brotliDecompressSync(res.bytes)),
        cdnCache: res.headers.get('x-vercel-cache'),
      };
      assert.equal(receipt.module.decodedSha256, WASM_SHA256);
    }
  }
  receipt.build = {
    sourceCommit: BUILD_SOURCE,
    manifestSha256: MANIFEST_SHA256,
    verifiedPaths: routes.size,
  };

  // 4. Broker end: nothing without deployment access; no broker or operator plane without
  //    a session or operator key.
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
  const noSession = await planReq(undefined, randomUUID(), 7);
  const noOperator = await http('/v1/staging-test/session', {
    method: 'POST',
    headers: bypass,
    body: {},
  });
  assert.deepEqual([noSession.status, noOperator.status], [401, 401]);
  assert.equal(noSession.json().code, 'session_required');

  // 5. Storage end, derived from the tableRoot this deployment actually returns.
  const table = await session('table');
  const probeId = randomUUID();
  const plan = await grantOf(await planReq(table.cookie, probeId, 7));
  const root = /^s3:\/\/([a-z0-9.-]+)\/([\w./%-]+)$/.exec(plan.tableRoot);
  assert(root, 'unexpected tableRoot');
  const [, bucket, prefixPath] = root;
  const prefix = prefixPath.replace(/\/?$/, '/');
  assert.equal(bucket, stack.Bucket, 'tableRoot bucket is not the stack bucket');
  assert.equal(plan.tableRoot, h.tableRoot);
  const { objects: pinned, removedKey } = loadFixture();
  const live = bucketObjects(bucket);
  assert(
    live.every((o) => o.key.startsWith(prefix)),
    'bucket holds objects outside the table',
  );
  const liveInventory = live.map((o) => ({
    path: o.key.slice(prefix.length),
    sizeBytes: o.sizeBytes,
    etag: o.etag,
  }));
  const digests = {
    pinnedFixture: inventorySha256(pinned),
    liveBucket: inventorySha256(liveInventory),
    brokerConfig: h.inventorySha256,
  };
  assert.equal(digests.liveBucket, digests.pinnedFixture, 'bucket differs from the pinned fixture');
  assert.equal(digests.brokerConfig, digests.pinnedFixture, 'broker inventory differs');
  const privacy = bucketPrivacy(bucket);
  assert.deepEqual(
    [
      privacy.blockPublicAcls,
      privacy.ignorePublicAcls,
      privacy.blockPublicPolicy,
      privacy.restrictPublicBuckets,
      privacy.policyIsPublic,
    ],
    [true, true, true, true, false],
  );
  const dataKey = liveInventory.find((o) => o.path.includes('%') && o.path !== removedKey).path;
  const anonymous = {};
  for (const [name, url] of [
    [
      'list',
      `https://${bucket}.s3.us-east-2.amazonaws.com/?list-type=2&prefix=${encodeURIComponent(prefix)}`,
    ],
    [
      'get',
      `https://${bucket}.s3.us-east-2.amazonaws.com/${prefix}${dataKey.replaceAll('%', '%25')}`,
    ],
  ])
    anonymous[name] = (await fetch(url, { signal: AbortSignal.timeout(20_000) })).status;
  assert.deepEqual(anonymous, { list: 403, get: 403 });
  receipt.privacy = {
    tableRoot: plan.tableRoot,
    bucket,
    prefix,
    inventory: { objects: liveInventory.length, fixtureRevision: FIXTURE_REVISION, ...digests },
    storage: { ...privacy, anonymous },
    broker: {
      withoutDeploymentAccess: outside,
      noSession: noSession.status,
      noOperatorKey: noOperator.status,
    },
  };

  // 6. Scoped listing and reads for authenticated test sessions (functional, in-scope requests).
  const snap = await session('snapshot');
  const snapId = randomUUID();
  const v6 = await grantOf(await planReq(snap.cookie, snapId, 6));
  assert.equal(
    (await planReq(snap.cookie, randomUUID(), 6)).headers.get('x-axon-snapshot-version'),
    '6',
  );
  const snapList = (
    await grantOp(snap.cookie, snapId, v6.grantId, 'list', { prefix: '_delta_log/' })
  ).json().objects;
  const commitsOf = (objects) =>
    objects.flatMap(({ path }) => /^_delta_log\/(\d{20})\.json$/.exec(path)?.[1] ?? []).map(Number);
  assert.deepEqual(commitsOf(snapList), [6]);
  const tableId = randomUUID();
  const t6 = await grantOf(await planReq(table.cookie, tableId, 6));
  const inventory = (
    await grantOp(table.cookie, tableId, t6.grantId, 'list', { prefix: '_delta_log/' })
  ).json().objects;
  assert.deepEqual(commitsOf(inventory), [6, 7, 8]);
  assert(inventory.some((o) => o.path.startsWith('_delta_log/00000000000000000005.checkpoint.')));
  assert(inventory.some((o) => o.path.startsWith('_delta_log/_sidecars/')));
  const later = [];
  for (const version of [7, 8]) {
    const path = '_delta_log/' + String(version).padStart(20, '0') + '.json';
    const entry = inventory.find((o) => o.path === path);
    const read = await rangeReq(table.cookie, tableId, t6.grantId, path, 0, entry.sizeBytes);
    assert.equal(read.status, 206);
    assert.equal(sha256(read.bytes), pinned.find((o) => o.path === path).sha256);
    later.push({ version, bytes: entry.sizeBytes, sha256: sha256(read.bytes) });
  }
  const pct = await rangeReq(table.cookie, tableId, t6.grantId, dataKey, 0, 4);
  assert.equal(pct.status, 206);
  assert.equal(pct.bytes.toString(), 'PAR1');
  receipt.checks.scope = {
    snapshotV6ListedCommits: commitsOf(snapList),
    tableV6ListedCommits: commitsOf(inventory),
    checkpointAndSidecarListed: true,
    laterCommitBodies: later,
    literalPercentDataRange: pct.status,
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
  process.env.AXON_PRIVATE_SESSION_FILE = table.file;
  process.env.AXON_STAGING_OPERATOR_DIR = dir;
  const adapter = join(here, 'control.mjs');
  assert.deepEqual(
    stagingCommand(adapter, { action: 'capabilities', origin, fullName: FULL_NAME }),
    { renewal: true },
  );
  const dataKeys = pinned.filter((o) => !o.path.startsWith('_delta_log/') && o.path !== removedKey);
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
    const first = await grantOf(await planReq(table.cookie, id, 7));
    const [a, b] = dataKeys;
    assert.equal(
      (await rangeReq(table.cookie, id, first.grantId, a.path, 0, a.sizeBytes)).status,
      206,
    );
    const expired = await rangeReq(table.cookie, id, first.grantId, b.path, 0, b.sizeBytes);
    assert.equal(expired.status, 403);
    assert.equal(expired.json().code, 'grant_expired');
    const renewal = await planReq(table.cookie, id, 7);
    let retry = null;
    if (phase === 'approved') {
      const second = await grantOf(renewal);
      const again = await rangeReq(table.cookie, id, second.grantId, b.path, 0, b.sizeBytes);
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
    // Lifetime from the broker's own record of the issued grant, not from client-side timing.
    const issued = evidence.operations.find((o) => o.action === 'plan' && o.generation === 1);
    assert.equal(issued.grantExpiresAtMs, first.expiresAtEpochMs);
    receipt.checks.renewal[phase] = {
      firstGrant: {
        issuedAtMs: issued.grantIssuedAtMs,
        expiresAtMs: issued.grantExpiresAtMs,
        lifetimeMs: issued.grantExpiresAtMs - issued.grantIssuedAtMs,
      },
      renewalStatus: renewal.status,
      exactRetryStatus: retry,
      completeness: evidence.completeness,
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
  const ordinary = await grantOf(await planReq(table.cookie, randomUUID(), 7));
  assert(ordinary.expiresAtEpochMs - Date.now() > 50_000);
  receipt.checks.armOneShot = true;

  // Cleanup only: the verifier's own sessions are revoked; no request is made with them afterwards.
  receipt.checks.verifierSessionsRevoked = sessions.length;
  await revokeSessions();
  // The deployment must be unchanged at the provider after all checks.
  receipt.provider.atEnd = providerView(
    checkDeployment(api('/v13/deployments/' + binding.deployment.id), expectations),
  );
  const p = receipt.provider.atEnd;
  receipt.comparisons = {
    providerTeamIsExpected: p.ownerId === PINNED.teamId && p.team.id === PINNED.teamId,
    providerProjectIsExpected:
      p.projectId === PINNED.projectId && p.projectName === PINNED.projectName,
    providerTargetIsPreview: p.target === 'preview',
    providerOriginIsRequested: p.origin === requestedOrigin,
    providerCommitIsExpected: p.meta.stagingCommit === expectedCommit,
    providerUnchangedDuringVerification:
      JSON.stringify({ ...providerAtStart, fetchedAt: 0 }) ===
      JSON.stringify({ ...p, fetchedAt: 0 }),
    healthDeploymentIsProvider: h.deploymentId === p.deploymentId,
    healthProjectIsProvider: h.projectId === p.projectId,
    healthCommitIsProvider: h.stagingCommit === p.meta.stagingCommit,
    healthStackIsProvider: h.stack === p.meta.stack,
    grantRootIsStackBucket:
      receipt.privacy.tableRoot === 's3://' + receipt.stack.bucket + '/orders',
    grantRootIsHealth: receipt.privacy.tableRoot === h.tableRoot,
    liveInventoryIsPinnedFixture:
      receipt.privacy.inventory.liveBucket === receipt.privacy.inventory.pinnedFixture,
    brokerInventoryIsPinnedFixture:
      receipt.privacy.inventory.brokerConfig === receipt.privacy.inventory.pinnedFixture,
  };
  for (const [name, ok] of Object.entries(receipt.comparisons)) assert.equal(ok, true, name);
  receipt.deployment = {
    authority: h.authority,
    stagingCommit: p.meta.stagingCommit,
    id: p.deploymentId,
    url: p.url,
    target: p.target,
    teamId: p.team.id,
    projectId: p.projectId,
    stack: p.meta.stack,
  };
  receipt.verifiedAt = new Date().toISOString();
  receipt.status = 'verified';

  const text = JSON.stringify(receipt, null, 2) + '\n';
  for (const s of secrets) assert(!text.includes(s), 'receipt contains a secret');
  writeFileSync(resolve(values.receipt), text, { mode: 0o600 });
  console.log(
    JSON.stringify({
      ok: true,
      status: receipt.status,
      receipt: resolve(values.receipt),
      sha256: sha256(text),
    }),
  );
} finally {
  await revokeSessions();
  rmSync(temp, { recursive: true, force: true });
}
