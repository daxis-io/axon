import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { fixtureRevision, qualificationTarget, targetOrigin } from './hosted-origin.mjs';

const staging = 'https://axon-private-editor-staging-abcdef123-daxis-tech.vercel.app';
const other = 'https://another-preview.example';
const loopback = 'https://private-editor.test:4242';
const fullName = 'axon_staging.analytics.orders';
const receipt = {
  schema: 'axon.private-editor-staging-verification.v1',
  origin: staging,
  fullName,
  fixtureRevision,
  deployment: { authority: 'mock_broker', stagingCommit: 'a'.repeat(40) },
  build: { manifestSha256: 'ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a' },
};
function bind(value) {
  const bytes = Buffer.from(JSON.stringify(value));
  return { bytes, sha256: createHash('sha256').update(bytes).digest('hex'), fullName };
}

test('the operator pin binds the exact verified preview, table, and test authority', () => {
  const pin = bind(receipt);
  assert.deepEqual(qualificationTarget(targetOrigin(staging), pin), {
    mode: 'hosted-staging-test-broker',
    authorities: ['mock_broker'],
    stagingVerification: { sha256: pin.sha256, stagingCommit: receipt.deployment.stagingCommit },
  });
  const next = staging.replace('abcdef123', 'abcdef124');
  assert.throws(() => qualificationTarget(next, pin));
  assert.equal(
    qualificationTarget(next, bind({ ...receipt, origin: next })).mode,
    'hosted-staging-test-broker',
  );
  assert.throws(() => qualificationTarget(staging, { ...pin, sha256: '0'.repeat(64) }));
  assert.throws(() => qualificationTarget(staging, { ...pin, fullName: 'other.table.name' }));
  for (const authority of ['unity_catalog', 'delta_sharing'])
    assert.throws(() =>
      qualificationTarget(
        staging,
        bind({ ...receipt, deployment: { ...receipt.deployment, authority } }),
      ),
    );
  assert.throws(() =>
    qualificationTarget(
      staging,
      bind({
        ...receipt,
        deployment: {
          ...receipt.deployment,
          stagingCommit: '622e1b57b99ceee0789996fe9d52322af79db92e',
        },
      }),
    ),
  );
  for (const origin of [other, staging + '.example.org', staging + ':444', loopback])
    assert.throws(() => qualificationTarget(targetOrigin(origin), bind({ ...receipt, origin })));
});

test('normal hosted qualification rejects mock_broker even on the staging deployment', () => {
  for (const origin of [staging, other])
    assert.deepEqual(qualificationTarget(targetOrigin(origin)), {
      mode: 'hosted-origin',
      authorities: ['unity_catalog', 'delta_sharing'],
    });
  assert.equal(qualificationTarget(targetOrigin(loopback)).mode, 'loopback-runner-validation');
});
