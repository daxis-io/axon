// State invariants under interleaving and failure, on synthetic state in the in-memory store.
// node --test infra/staging/private-editor/test/
import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { harness, dataKeys, sessionIdOf, T0 } from './harness.mjs';
import {
  compile,
  memoryStore,
  StoreError,
  withRetries,
  eq,
  exists,
  gt,
  missing,
  or,
} from '../broker/lib/ddb.mjs';
import { layersFor } from '../broker/lib/staging-core.mjs';
import { evidencePolicy } from '../control.mjs';

const sessionItem = (h, cookie) => h.store.items.get('session#' + sessionIdOf(cookie) + '\u0000-');
const execItems = (h, cookie) =>
  [...h.store.items.values()].filter((v) => v.pk === 'exec#' + sessionIdOf(cookie));
const grants = (h) => [...h.store.items.values()].filter((v) => v.kind === 'grant');

test('compiled expressions name every attribute and value through placeholders', () => {
  const c = compile({
    condition: [
      exists('pk'),
      eq('revoked', false),
      gt('expiresAt', 5),
      or(missing('firstRange'), eq('firstRange', 'k')),
    ],
    update: { set: { firstRange: 'k' }, inc: { generation: 1 }, remove: ['armId'] },
  });
  assert.equal(
    c.ConditionExpression,
    'attribute_exists(#a0) AND #a1 = :v0 AND #a2 > :v1 AND (attribute_not_exists(#a3) OR #a4 = :v2)',
  );
  assert.equal(c.UpdateExpression, 'SET #a5 = :v3, #a6 = if_not_exists(#a6, :v4) + :v5 REMOVE #a7');
  assert.deepEqual(c.ExpressionAttributeValues[':v0'], { BOOL: false });
  assert.deepEqual(c.ExpressionAttributeValues[':v1'], { N: '5' });
});

test('retries are bounded and only for transient failures', async () => {
  let n = 0;
  const sleep = async () => {};
  await assert.rejects(
    withRetries(
      async () => {
        n++;
        throw new StoreError('ThrottlingException', { retryable: true });
      },
      { sleep },
    ),
  );
  assert.equal(n, 3);
  n = 0;
  await assert.rejects(
    withRetries(
      async () => {
        n++;
        throw new StoreError('ConditionalCheckFailed');
      },
      { sleep },
    ),
  );
  assert.equal(n, 1);
});

test('revocation is terminal for every later transition, including stale readers', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const stale = await h.state.session(cookie.split('=')[1]);
  assert.equal((await h.control(cookie, { action: 'arm', phase: 'approved' })).status, 200);
  assert.equal((await h.control(cookie, { action: 'revoke' })).status, 200);
  const item = sessionItem(h, cookie);
  assert.equal(item.revoked, true);
  assert(!('armId' in item), 'revocation clears any arm');
  // The request path sees no session at all.
  assert.equal((await h.plan(cookie, randomUUID(), 7)).status, 401);
  assert.equal((await h.control(cookie, { action: 'arm', phase: 'denied' })).status, 401);
  // A reader that loaded the session before revocation still cannot arm, plan or renew.
  assert.equal(await h.state.arm(stale, { phase: 'denied', grantMs: 2000, windowMs: 1000 }), null);
  assert.equal((await h.state.plan(stale, randomUUID(), 7)).outcome, 'closed');
  assert.equal(await h.state.disarm(stale, 'anything'), false);
  await h.state.revoke(stale); // idempotent
  assert.equal(sessionItem(h, cookie).revoked, true);
  assert.equal(execItems(h, cookie).length, 0);
});

test('a renewal after revocation is refused atomically', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const id = randomUUID();
  assert.equal((await h.plan(cookie, id, 7)).status, 200);
  const stale = await h.state.session(cookie.split('=')[1]);
  await h.state.revoke(stale);
  assert.equal((await h.state.plan(stale, id, 7)).outcome, 'closed');
  assert.equal(execItems(h, cookie)[0].generation, 1, 'generation did not advance');
  assert.equal(grants(h).length, 1);
});

for (const mode of ['ordinary', 'armed', 'renewal']) {
  test(`withdrawal wins against a stale ${mode} plan transaction`, async () => {
    let withdraw;
    const h = harness({
      hooks: {
        async before(kind, { ops } = {}) {
          if (withdraw && kind === 'transact' && ops.some((op) => op.put?.item.kind === 'grant')) {
            const run = withdraw;
            withdraw = undefined;
            await run();
          }
        },
      },
    });
    const cookie = await h.login();
    const id = 'withdraw-race';
    if (mode === 'armed')
      assert.equal((await h.control(cookie, { action: 'arm', phase: 'approved' })).status, 200);
    if (mode === 'renewal') assert.equal((await h.plan(cookie, id, 7)).status, 200);
    withdraw = async () => {
      assert.equal((await h.control(cookie, { action: 'withdraw-table-read' })).status, 200);
    };
    const res = await h.plan(cookie, id, 7);
    assert.deepEqual([res.status, res.json.code], [403, 'blocked']);
    assert.deepEqual(
      execItems(h, cookie).map((exec) => exec.generation),
      mode === 'renewal' ? [1] : [],
    );
    assert.equal(grants(h).length, mode === 'renewal' ? 1 : 0);
    assert.equal(sessionItem(h, cookie).revoked, false);
    if (mode === 'armed') assert.equal(sessionItem(h, cookie).armPhase, 'approved');
  });
}

test('concurrent first plans bind one execution and number generations without gaps', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const id = randomUUID();
  const results = await Promise.all([
    h.plan(cookie, id, 7),
    h.plan(cookie, id, 7),
    h.plan(cookie, id, 7),
  ]);
  assert(results.every((r) => r.status === 200));
  const gens = grants(h)
    .map((g) => g.generation)
    .sort();
  assert.deepEqual(gens, [1, 2, 3]);
  const [exec] = execItems(h, cookie);
  assert.deepEqual(
    [exec.version, exec.scope, exec.mode, exec.generation],
    [7, 'table', 'ordinary', 3],
  );
  // A changed pin is refused and leaves the binding untouched.
  assert.equal((await h.plan(cookie, id, 6)).status, 403);
  assert.deepEqual(execItems(h, cookie)[0], exec);
});

test('concurrent renewals each advance the generation exactly once', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const id = randomUUID();
  await h.plan(cookie, id, 7);
  const results = await Promise.all([h.plan(cookie, id, 7), h.plan(cookie, id, 7)]);
  assert(results.every((r) => r.status === 200));
  assert.deepEqual(
    grants(h)
      .map((g) => g.generation)
      .sort(),
    [1, 2, 3],
  );
  assert.equal(execItems(h, cookie)[0].generation, 3);
  // The cap holds: generation 4 is the last admitted.
  assert.equal((await h.plan(cookie, id, 7)).status, 200);
  assert.equal((await h.plan(cookie, id, 7)).status, 403);
});

test('an arm is consumed by exactly one new execution', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'denied' });
  const ids = [randomUUID(), randomUUID(), randomUUID()];
  await Promise.all(ids.map((id) => h.plan(cookie, id, 7)));
  const modes = execItems(h, cookie)
    .map((e) => e.mode)
    .sort();
  assert.deepEqual(modes, ['denied', 'ordinary', 'ordinary']);
  assert(!('armId' in sessionItem(h, cookie)));
  // An existing execution is never re-moded by a later arm.
  const existing = execItems(h, cookie).find((e) => e.mode === 'ordinary');
  await h.control(cookie, { action: 'arm', phase: 'denied' });
  assert.equal((await h.plan(cookie, existing.sk, 7)).status, 200);
  assert.equal(execItems(h, cookie).find((e) => e.sk === existing.sk).mode, 'ordinary');
  assert('armId' in sessionItem(h, cookie), 'a renewal does not consume the arm');
});

test('an arm taken between read and write is not consumed twice', async () => {
  let interleave;
  const h = harness({
    hooks: {
      async before(kind) {
        if (kind === 'transact' && interleave) {
          const run = interleave;
          interleave = undefined;
          await run();
        }
      },
    },
  });
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'approved' });
  const session = await h.state.session(cookie.split('=')[1]);
  // Another execution consumes the arm after this one read the session.
  interleave = () => h.state.plan(session, 'other', 7);
  const result = await h.state.plan(session, 'mine', 7);
  const byId = Object.fromEntries(execItems(h, cookie).map((e) => [e.sk, e.mode]));
  assert.deepEqual(byId, { other: 'approved', mine: 'ordinary' });
  assert.equal(result.mode, 'ordinary');
});

test('an unused arm lapses, and collect clears only the arm it observed', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'denied' });
  h.advance(181_000);
  const id = randomUUID();
  const p = await h.plan(cookie, id, 7);
  assert.equal(p.json.expiresAtEpochMs - h.now(), 60_000);
  assert.equal(execItems(h, cookie)[0].mode, 'ordinary');
  const session = await h.state.session(cookie.split('=')[1]);
  await h.control(cookie, { action: 'arm', phase: 'approved' });
  assert.equal(
    await h.state.disarm(session, session.armId),
    false,
    'a stale arm id clears nothing',
  );
  assert.equal(sessionItem(h, cookie).armPhase, 'approved');
});

test('the first data range is reserved before storage I/O; others wait without reading', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'approved' });
  const id = randomUUID();
  const first = (await h.plan(cookie, id, 7)).json;
  const [a, b] = dataKeys;
  const before = h.s3.calls.length;
  const [ra, rb] = await Promise.all([
    h.range(cookie, id, first.grantId, a.path, 0, a.sizeBytes),
    h.range(cookie, id, first.grantId, b.path, 0, b.sizeBytes),
  ]);
  const statuses = [ra.status, rb.status].sort();
  assert.deepEqual(statuses, [206, 403]);
  assert.equal(h.s3.calls.length - before, 1, 'only the reserved range reached storage');
  const held = ra.status === 403 ? ra : rb;
  assert.equal(held.json.code, 'grant_expired');
  // The renewal admits the exact retry of the held range.
  const winner = ra.status === 206 ? a : b;
  const loser = winner === a ? b : a;
  const second = (await h.plan(cookie, id, 7)).json;
  assert.equal(second.expiresAtEpochMs - h.now(), 60_000);
  assert.equal(
    (await h.range(cookie, id, second.grantId, loser.path, 0, loser.sizeBytes)).status,
    206,
  );
});

test('the reservation holder may retry its own range; a later range waits', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'denied' });
  const id = randomUUID();
  const g = (await h.plan(cookie, id, 7)).json;
  const [a, b] = dataKeys;
  h.s3.failNext(3); // the first attempt at the reserved range fails in storage
  assert.equal((await h.range(cookie, id, g.grantId, a.path, 0, a.sizeBytes)).status, 503);
  assert.equal((await h.range(cookie, id, g.grantId, a.path, 0, a.sizeBytes)).status, 206);
  const calls = h.s3.calls.length;
  assert.equal((await h.range(cookie, id, g.grantId, b.path, 0, b.sizeBytes)).status, 403);
  assert.equal(h.s3.calls.length, calls);
  assert.equal((await h.plan(cookie, id, 7)).status, 403, 'denied renewal');
});

test('a session read failure fails closed without touching storage or records', async () => {
  let failing = false;
  const h = harness({
    faults: ({ kind }) => (failing && kind === 'get' ? 'retryable' : undefined),
  });
  const cookie = await h.login('table');
  failing = true;
  const res = await h.plan(cookie, randomUUID(), 7);
  assert.equal(res.status, 503);
  assert.equal(h.s3.calls.length, 0);
  assert.equal([...h.store.items.values()].filter((v) => v.pk.startsWith('ops#')).length, 0);
});

test('transient store failures are retried a bounded number of times', async () => {
  let budget = 0;
  const h = harness({
    faults: ({ kind }) => (kind === 'get' && budget > 0 ? (budget--, 'retryable') : undefined),
  });
  const cookie = await h.login('table');
  budget = 2;
  assert.equal((await h.plan(cookie, randomUUID(), 7)).status, 200);
  budget = 3;
  assert.equal((await h.plan(cookie, randomUUID(), 7)).status, 503);
});

test('an ambiguous write is retried idempotently and never applied twice', async () => {
  let ambiguous = 0;
  const h = harness({
    faults: ({ kind, ops }) =>
      kind === 'transact' && ambiguous > 0 && ops.some((o) => o.put?.item?.kind === 'grant')
        ? (ambiguous--, 'ambiguous')
        : undefined,
  });
  const cookie = await h.login('table');
  const id = randomUUID();
  ambiguous = 1;
  assert.equal((await h.plan(cookie, id, 7)).status, 200);
  assert.equal(grants(h).length, 1);
  ambiguous = 1;
  assert.equal((await h.plan(cookie, id, 7)).status, 200);
  assert.deepEqual(
    grants(h)
      .map((g) => g.generation)
      .sort(),
    [1, 2],
  );
  assert.equal(execItems(h, cookie)[0].generation, 2);
});

test('a grant read failure is answered 503 and recorded as failed traffic', async () => {
  let failGrant = false;
  const h = harness({
    faults: ({ kind, key }) =>
      failGrant && kind === 'get' && key.pk.startsWith('grant#') ? 'retryable' : undefined,
  });
  const cookie = await h.login('table');
  const id = randomUUID();
  const g = (await h.plan(cookie, id, 7)).json;
  failGrant = true;
  const res = await h.head(cookie, id, g.grantId, '_delta_log/00000000000000000006.json');
  assert.equal(res.status, 503);
  const out = (await h.control(cookie, { action: 'collect', requestIds: [id] })).json;
  assert.deepEqual(out.completeness, {
    started: 2,
    recorded: 2,
    unknownOutcome: 0,
    failed: 1,
    storageUnknown: 0,
  });
  assert.equal(out.layers.broker.requests, 2, 'failed traffic is counted, not dropped');
  assert.equal(out.operations[1].failed, true);
});

test('a lost record is reported as unknown and suppresses every service counter', async () => {
  let dropRecord = false;
  const h = harness({
    faults: ({ kind, ops }) =>
      dropRecord && kind === 'transact' && ops[0].put?.item?.kind === 'op'
        ? 'retryable'
        : undefined,
  });
  const cookie = await h.login('table');
  const id = randomUUID();
  await h.plan(cookie, id, 7);
  dropRecord = true;
  assert.equal((await h.plan(cookie, id, 7)).status, 200);
  dropRecord = false;
  const out = (await h.control(cookie, { action: 'collect', requestIds: [id] })).json;
  assert.equal(out.completeness.unknownOutcome, 1);
  assert.deepEqual(out.layers, {});
  assert.throws(() => evidencePolicy({ phase: 'approved' }, out), /incomplete/);
  assert.doesNotThrow(() => evidencePolicy({ phase: 'recovery' }, out));
});

test('storage attempts without a response are unknown, so only the broker layer is reported', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const id = randomUUID();
  const g = (await h.plan(cookie, id, 7)).json;
  h.s3.failNext(1);
  assert.equal((await h.list(cookie, id, g.grantId)).status, 200);
  const out = (await h.control(cookie, { action: 'collect', requestIds: [id] })).json;
  assert.equal(out.completeness.storageUnknown, 1);
  assert(out.layers.broker && !out.layers.storage);
  assert.deepEqual(
    layersFor({ operations: [], completeness: { unknownOutcome: 0, storageUnknown: 0 } }),
    {
      broker: { requests: 0, requestBodyBytes: 0, responseBodyBytes: 0 },
      storage: { requests: 0, requestBodyBytes: 0, responseBodyBytes: 0 },
    },
  );
});

test('sessions are bound to the deployment that minted them', async () => {
  const store = memoryStore();
  const a = harness({ store, deploymentId: 'dpl_a' });
  const b = harness({ store, deploymentId: 'dpl_b' });
  const cookie = await a.login('table');
  assert.equal((await a.plan(cookie, randomUUID(), 7)).status, 200);
  assert.equal((await b.plan(cookie, randomUUID(), 7)).status, 401);
  assert.equal((await b.control(cookie, { action: 'arm', phase: 'approved' })).status, 401);
});

test('state never holds a bearer token, only its digest', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const token = cookie.split('=')[1];
  assert(
    ![...h.store.items.entries()].some(
      ([k, v]) => k.includes(token) || JSON.stringify(v).includes(token),
    ),
  );
  assert.equal(sessionItem(h, cookie).expiresAt, T0 + 8 * 3_600_000);
});

// Object admission follows the execution, not only the grant.
const reservation = (ops) => ops?.some((o) => o.update?.update?.set?.firstRange !== undefined);
const logPath = '_delta_log/00000000000000000006.json';

test('a denied renewal ends the execution even while an earlier grant is unexpired', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'denied' });
  const id = randomUUID();
  const g1 = (await h.plan(cookie, id, 7)).json;
  assert(g1.expiresAtEpochMs > h.now(), 'generation 1 is still unexpired');
  assert.equal((await h.plan(cookie, id, 7)).status, 403, 'early renewal is denied');
  const calls = h.s3.calls.length;
  for (const res of [
    await h.head(cookie, id, g1.grantId, logPath),
    await h.range(cookie, id, g1.grantId, logPath, 0, 10),
    await h.list(cookie, id, g1.grantId),
  ]) {
    assert.equal(res.status, 403);
    assert.equal(res.json.code, 'blocked');
  }
  assert.equal(h.s3.calls.length, calls, 'no storage I/O after denial');
  assert.equal(execItems(h, cookie)[0].denied, true);
  assert.equal((await h.plan(cookie, id, 7)).status, 403, 'denial stays terminal');
  assert.equal(execItems(h, cookie)[0].denied, true);
});

test('an approved renewal supersedes the earlier grant before it expires', async () => {
  const h = harness();
  const cookie = await h.login('table');
  const id = randomUUID();
  const g1 = (await h.plan(cookie, id, 7)).json;
  const g2 = (await h.plan(cookie, id, 7)).json;
  assert(g1.expiresAtEpochMs > h.now());
  const calls = h.s3.calls.length;
  const stale = await h.head(cookie, id, g1.grantId, logPath);
  assert.deepEqual([stale.status, stale.json.code], [403, 'grant_expired']);
  assert.equal(h.s3.calls.length, calls);
  assert.equal((await h.head(cookie, id, g2.grantId, logPath)).status, 200);
});

test('invalid object requests never take the first-range reservation', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'approved' });
  const id = randomUUID();
  const g = (await h.plan(cookie, id, 7)).json;
  const [a] = dataKeys;
  const post = await h.b(
    'POST',
    `/object-grants/${g.grantId}/range?` + new URLSearchParams({ path: a.path, start: 0, end: 10 }),
    { cookie, requestId: id, body: {} },
  );
  assert.equal(post.status, 400);
  assert.equal((await h.range(cookie, id, g.grantId, a.path, 10, 5)).status, 400);
  assert.equal((await h.range(cookie, id, g.grantId, a.path, 0, 5 * 1024 * 1024)).status, 400);
  assert.equal((await h.range(cookie, id, g.grantId, 'not-in-fixture.parquet', 0, 10)).status, 403);
  assert.equal(grants(h)[0].firstRange, undefined, 'nothing reserved');
  assert.equal(h.s3.calls.length, 0);
  assert.equal((await h.range(cookie, id, g.grantId, a.path, 0, a.sizeBytes)).status, 206);
  assert.equal(grants(h)[0].firstRange, JSON.stringify([a.path, 0, a.sizeBytes]));
});

for (const [name, fault] of [
  ['a store failure', 'retryable'],
  ['exhausted transaction conflicts', 'conflict'],
])
  test(`${name} while reserving is a service error, not a controlled expiry`, async () => {
    let failing = true;
    const h = harness({
      faults: ({ kind, ops }) =>
        failing && kind === 'transact' && reservation(ops) ? fault : undefined,
    });
    const cookie = await h.login('table');
    await h.control(cookie, { action: 'arm', phase: 'approved' });
    const id = randomUUID();
    const g = (await h.plan(cookie, id, 7)).json;
    const [a] = dataKeys;
    const before = h.now();
    const res = await h.range(cookie, id, g.grantId, a.path, 0, a.sizeBytes);
    assert.deepEqual([res.status, res.json.code], [503, 'broker_unavailable']);
    assert(h.now() - before < 1000, 'no wait for expiry');
    assert.equal(h.s3.calls.length, 0);
    const reservationCalls = h.store.calls.filter(
      (c) => c.kind === 'transact' && reservation(c.ops),
    );
    assert.equal(reservationCalls.length, 3, 'bounded retries');
    failing = false;
    assert.equal((await h.range(cookie, id, g.grantId, a.path, 0, a.sizeBytes)).status, 206);
    const out = (await h.control(cookie, { action: 'collect', requestIds: [id] })).json;
    assert.equal(out.completeness.failed, 1);
  });

for (const [name, interleave, code] of [
  ['the grant expires', (h) => h.advance(10_000), 'grant_expired'],
  ['a renewal lands', (h, cookie, id) => h.plan(cookie, id, 7), 'grant_expired'],
  [
    'read access is withdrawn',
    (h, cookie) => h.control(cookie, { action: 'withdraw-table-read' }),
    'blocked',
  ],
])
  test(`when ${name} during the awaited reservation, storage is not read`, async () => {
    let hook;
    const h = harness({
      hooks: {
        async before(kind, detail) {
          if (hook && kind === 'transact' && reservation(detail.ops)) {
            const run = hook;
            hook = undefined;
            await run();
          }
        },
      },
    });
    const cookie = await h.login('table');
    await h.control(cookie, { action: 'arm', phase: 'approved' });
    const id = randomUUID();
    const g = (await h.plan(cookie, id, 7)).json;
    const [a] = dataKeys;
    hook = () => interleave(h, cookie, id);
    const res = await h.range(cookie, id, g.grantId, a.path, 0, a.sizeBytes);
    assert.deepEqual([res.status, res.json.code], [403, code]);
    assert.equal(h.s3.calls.length, 0);
  });

test('plan records carry the issued grant timestamps, so lifetime is derived', async () => {
  const h = harness();
  const cookie = await h.login('table');
  await h.control(cookie, { action: 'arm', phase: 'approved' });
  const id = randomUUID();
  await h.plan(cookie, id, 7);
  const [plan] = (await h.control(cookie, { action: 'collect', requestIds: [id] })).json.operations;
  assert.equal(plan.grantExpiresAtMs - plan.grantIssuedAtMs, 4_500);
});
