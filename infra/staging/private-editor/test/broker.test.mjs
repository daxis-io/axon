// node --test infra/staging/private-editor/test/
import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { signRequest, encodeKeyPath } from '../broker/lib/aws.mjs';
import { harness, config, fixture, dataKeys, operatorKey } from './harness.mjs';

// #178's evidence contract at its pinned handoff, loaded verbatim from Git rather than copied.
// 8bd7b12 is not an ancestor of this branch: `git fetch origin 8bd7b122c06b6465a3d6d5563cefb107aeb72426`.
const RUNNER = '8bd7b122c06b6465a3d6d5563cefb107aeb72426';
const contractDir = mkdtempSync(join(tmpdir(), 'axon-staging-contract-'));
writeFileSync(
  join(contractDir, 'staging-evidence.mjs'),
  execFileSync('git', ['show', RUNNER + ':apps/axon-web/tests/private-delta/staging-evidence.mjs']),
);
const { verifyRenewal, phaseEvidence } = await import(
  pathToFileURL(join(contractDir, 'staging-evidence.mjs')).href
);

test('SigV4 matches the AWS S3 GET-object example signature', () => {
  const signed = signRequest({
    method: 'GET',
    host: 'examplebucket.s3.amazonaws.com',
    path: '/test.txt',
    headers: { range: 'bytes=0-9' },
    service: 's3',
    region: 'us-east-1',
    credentials: {
      accessKeyId: 'AKIAIOSFODNN7EXAMPLE',
      secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
    },
    now: new Date('2013-05-24T00:00:00Z'),
  });
  assert.equal(
    signed.signature,
    'f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41',
  );
});

test('literal percent keys are sent as %25 once', () => {
  assert.equal(
    encodeKeyPath('orders/test%file%prefix-a.parquet'),
    '/orders/test%25file%25prefix-a.parquet',
  );
});

test('broker and operator plane reject missing or forged credentials', async () => {
  const h = harness();
  assert.equal((await h.plan(undefined, 'x', 7)).status, 401);
  assert.equal((await h.plan('private_session=' + 'a'.repeat(43), 'x', 7)).status, 401);
  const session = (operator) => h.s('POST', '/v1/staging-test/session', { operator, body: {} });
  assert.equal((await session(undefined)).status, 401);
  assert.equal((await session('x'.repeat(43))).status, 401);
  assert.equal((await session(operatorKey)).status, 201);
  const cookie = await h.login('table');
  assert.equal(
    (
      await h.s('POST', '/v1/staging-test/control', {
        cookie,
        body: { action: 'arm', phase: 'denied' },
      })
    ).status,
    401,
  );
  assert.equal((await h.control(undefined, { action: 'arm', phase: 'denied' })).status, 401);
});

test('snapshot scope, pin, name and execution binding are enforced server-side', async () => {
  const h = harness();
  const cookie = await h.login('snapshot');
  const ok = await h.plan(cookie, 'scope-control', 6);
  assert.equal(ok.status, 200);
  assert.equal(ok.headers['x-axon-snapshot-version'], '6');
  assert.equal(ok.json.policyAuthority.authority, 'mock_broker');
  for (const path of [
    '_delta_log/00000000000000000007.json',
    fixture.removedKey,
    '../another-project/private.parquet',
  ])
    assert.equal((await h.head(cookie, 'scope-control', ok.json.grantId, path)).status, 403, path);
  assert.equal(
    (await h.head(cookie, 'scope-control', ok.json.grantId, '_delta_log/00000000000000000006.json'))
      .status,
    200,
  );
  assert.equal((await h.plan(cookie, 'scope-control', 7)).status, 403);
  assert.equal((await h.plan(cookie, 'scope-control', 6, 'other.project.orders')).status, 403);
  assert.equal((await h.plan(cookie, 'other', 5)).status, 403);
  assert.equal(
    (
      await h.head(
        cookie,
        'another-execution',
        ok.json.grantId,
        '_delta_log/00000000000000000006.json',
      )
    ).status,
    403,
  );
  const listed = (await h.list(cookie, 'scope-control', ok.json.grantId)).json.objects.map(
    (o) => o.path,
  );
  assert(!listed.some((p) => /0000000000000000000[78]\.json$/.test(p)));
  // A different session cannot use this grant even with the same execution ID.
  const other = await h.login('table');
  assert.equal(
    (await h.head(other, 'scope-control', ok.json.grantId, '_delta_log/00000000000000000006.json'))
      .status,
    403,
  );
});

test('withdrawing read access blocks the same configured table for only that session', async () => {
  const h = harness();
  const cookie = await h.login('snapshot');
  const noRead = await h.login('snapshot');
  const other = await h.login('snapshot');
  const id = 'same-table-access';
  const [data] = dataKeys;
  const withdraw = { action: 'withdraw-table-read' };
  const blocked = (res) => assert.deepEqual([res.status, res.json.code], [403, 'blocked']);
  const read = (session, grant) => h.range(session, id, grant, data.path, 0, 16);

  const plan = await h.plan(cookie, id, 7, config.fullName);
  assert.equal(plan.status, 200);
  assert.equal(plan.headers['x-axon-snapshot-version'], '7');
  assert.equal(plan.json.fullName, config.fullName);
  const { grantId, expiresAtEpochMs } = plan.json;
  const before = await read(cookie, grantId);
  assert.equal(before.status, 206);
  assert.deepEqual(before.body, data.bytes.subarray(0, 16));

  const route = '/v1/staging-test/control';
  assert.equal((await h.s('POST', route, { cookie, body: withdraw })).status, 401);
  assert.equal((await h.control(undefined, withdraw)).status, 401);
  assert.equal((await h.control(cookie, { ...withdraw, sessionId: 'other-session' })).status, 400);
  assert.equal(
    (await harness({ store: h.store, deploymentId: 'dpl_other' }).control(cookie, withdraw)).status,
    401,
  );
  const calls = h.s3.calls.length;
  assert.equal(calls, 1);
  assert.deepEqual((await h.control(noRead, withdraw)).json, {
    tableReadWithdrawn: true,
  });
  blocked(await h.plan(noRead, id, 7, config.fullName));
  const collect = { action: 'collect', requestIds: [id] };
  const noReadEvidence = await h.control(noRead, collect);
  assert.equal(noReadEvidence.status, 200, 'session can authenticate after withdrawal');
  assert.deepEqual(
    noReadEvidence.json.operations.map((o) => o.status),
    [403],
  );
  assert.equal(noReadEvidence.json.layers.storage.requests, 0);
  assert.equal((await read(cookie, grantId)).status, 206, 'control acts only on its own cookie');

  assert.equal((await h.control(cookie, withdraw)).status, 200);
  assert.equal((await h.control(cookie, withdraw)).status, 200, 'withdrawal is idempotent');
  blocked(await h.list(cookie, id, grantId));
  blocked(await h.head(cookie, id, grantId, data.path));
  blocked(await read(cookie, grantId));
  blocked(await h.range(cookie, id, grantId, '_delta_log/00000000000000000007.json', 0, 16));
  blocked(await h.plan(cookie, id, 7, config.fullName));
  assert.equal(expiresAtEpochMs - h.now(), config.grantMs, 'grant is still unexpired');
  assert.equal(h.s3.calls.length, calls + 1, 'all denied requests avoided storage');
  const evidence = await h.control(cookie, collect);
  assert.equal(evidence.status, 200, 'original cookie still authenticates');
  assert.equal(evidence.json.completeness.unknownOutcome, 0);
  assert.equal(evidence.json.layers.storage.requests, calls + 1);
  assert.deepEqual(
    evidence.json.operations.slice(-5).map((o) => [o.action, o.status, o.storageRequests]),
    ['list', 'head', 'range', 'range', 'plan'].map((action) => [action, 403, undefined]),
  );

  const otherPlan = await h.plan(other, id, 7, config.fullName);
  assert.equal(otherPlan.status, 200);
  assert.equal((await read(other, otherPlan.json.grantId)).status, 206);
});

test('table scope lists v6-v8 with checkpoint and sidecar and reads later commits', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const { json: grant } = await h.plan(cookie, 'table-scope-control', 6);
  const listed = await h.list(cookie, 'table-scope-control', grant.grantId);
  assert.equal(listed.status, 200);
  const paths = listed.json.objects.map((o) => o.path);
  assert(paths.some((p) => p.startsWith('_delta_log/00000000000000000005.checkpoint.')));
  assert(paths.some((p) => p.startsWith('_delta_log/_sidecars/')));
  for (const [version, sha256] of [
    [7, 'd37f36419c4fe4ea41d1eeb5c563856694cdec476dbdf32fc1cfbbed64747cc5'],
    [8, 'd3589581bb6fb75ec68bba7967e870596bcaa40fbc53590549088a986f6049ba'],
  ]) {
    const path = '_delta_log/' + String(version).padStart(20, '0') + '.json';
    const entry = listed.json.objects.find((o) => o.path === path);
    const read = await h.range(
      cookie,
      'table-scope-control',
      grant.grantId,
      path,
      0,
      entry.sizeBytes,
    );
    assert.equal(read.status, 206);
    assert.equal(createHash('sha256').update(read.body).digest('hex'), sha256);
  }
  assert.equal((await h.list(cookie, 'table-scope-control', grant.grantId, '')).status, 400);
});

for (const phase of ['approved', 'denied'])
  test(`armed ${phase} renewal satisfies #178's verifyRenewal and phaseEvidence`, async () => {
    const h = harness();
    const cookie = await h.login('table');
    assert.equal((await h.control(cookie, { action: 'arm', phase })).status, 200);
    const requestId = randomUUID();
    const first = await h.plan(cookie, requestId, 7);
    const [a, c] = dataKeys;
    assert.equal(
      (await h.range(cookie, requestId, first.json.grantId, a.path, 0, a.sizeBytes)).status,
      206,
    );
    const expired = await h.range(cookie, requestId, first.json.grantId, c.path, 0, c.sizeBytes);
    assert.equal(expired.json.code, 'grant_expired');
    const renewal = await h.plan(cookie, requestId, 7);
    if (phase === 'approved') {
      assert.equal(renewal.status, 200);
      assert.equal(
        (await h.range(cookie, requestId, renewal.json.grantId, c.path, 0, c.sizeBytes)).status,
        206,
      );
    } else assert.equal(renewal.status, 403);
    const collected = (await h.control(cookie, { action: 'collect', requestIds: [requestId] }))
      .json;
    verifyRenewal(collected.operations, phase);
    const layers = phaseEvidence({ phase, requestIds: [requestId] }, collected);
    assert.equal(layers.cdn, null);
    assert.equal(layers.broker.requests, collected.operations.length);
    assert.equal(collected.completeness.unknownOutcome, 0);
    assert(collected.operations.every((o) => o.snapshotVersion === 7 && !('grantId' in o)));
    assert(!JSON.stringify(collected).includes(cookie.split('=')[1]));
    // The arm was one-shot: the next Run is ordinary.
    const next = await h.plan(cookie, randomUUID(), 7);
    assert.equal(next.json.expiresAtEpochMs - h.now(), 60_000);
  });
