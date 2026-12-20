import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { mock, test } from 'node:test';
import { createPrivateBroker, fullName, verifyRevokedRun } from './broker.mjs';

function fixture() {
  const store = mock.fn(async () => ({ objects: [], storageRequests: [] }));
  const { control, handle } = createPrivateBroker({ store, authority: 'daxis' });
  control.phase = 'revoke-on-first-object';

  async function request(url, id, body) {
    const req = Readable.from([Buffer.from(JSON.stringify(body))]);
    req.url = url;
    req.headers = { cookie: 'private_session=' + control.session, 'x-daxis-request-id': id };
    const response = {};
    await handle(req, {
      writeHead(status) {
        response.status = status;
      },
      end(bytes) {
        response.body = JSON.parse(bytes);
      },
    });
    return response;
  }

  return {
    control,
    store,
    plan: (id) => request('/v1/catalog/read-access-plan', id, { fullName, snapshotVersion: 7 }),
    list: (id, grantId) => request(`/object-grants/${grantId}/list`, id, { prefix: '_delta_log/' }),
  };
}

test('withdraws the newly minted Run grant before storage, refuses renewal, and admits recovery', async () => {
  const { control, store, plan, list } = fixture();
  const mint = await plan('run');
  assert.equal(mint.status, 200);
  const { grantId } = mint.body;
  assert.deepEqual(await list('run', grantId), { status: 403, body: { code: 'grant_expired' } });
  assert.equal((await plan('run')).status, 403);
  assert.equal(verifyRevokedRun(control.records, 'run').upstreamStorageRequests, 0);
  assert.equal(store.mock.callCount(), 0);

  control.phase = 'recovery';
  const recovery = await plan('next-run');
  assert.equal(recovery.status, 200);
  assert.notEqual(recovery.body.grantId, grantId);
  assert.equal((await list('next-run', recovery.body.grantId)).status, 200);
  assert.equal(store.mock.callCount(), 1);
});

test('rejects pre-mint revocation as mid-Run evidence', async () => {
  const { control, store, plan } = fixture();
  control.revoked = true;
  assert.equal((await plan('run')).status, 403);
  assert.throws(() => verifyRevokedRun(control.records, 'run'), /must mint a fresh grant/);
  assert.equal(store.mock.callCount(), 0);
});

test('rejects a successful mint record marked revoked at issuance', async () => {
  const { control, plan, list } = fixture();
  const mintResponse = await plan('run');
  const { grantId } = mintResponse.body;
  await list('run', grantId);
  await plan('run');
  assert.doesNotThrow(() => verifyRevokedRun(control.records, 'run'));

  const records = structuredClone(control.records);
  const [mint] = records;
  mint.revokedAtEpochMs = mint.issuedAtEpochMs;
  assert.throws(() => verifyRevokedRun(records, 'run'), {
    code: 'ERR_ASSERTION',
    actual: mint.issuedAtEpochMs,
    expected: undefined,
  });
});
