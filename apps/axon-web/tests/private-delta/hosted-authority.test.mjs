import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  fixtureRevision,
  qualificationTarget,
  readSession,
  targetOrigin,
} from './hosted-origin.mjs';

import { BROKER_COMMIT, BUILD_SOURCE, MANIFEST_SHA256, combined } from './build-pin.mjs';
import { verifyRenewal } from './staging-evidence.mjs';

const staging = 'https://axon-private-editor-staging-abcdef123-daxis-tech.vercel.app';
const other = 'https://another-preview.example';
const loopback = 'https://private-editor.test:4242';
const fullName = 'axon_staging.analytics.orders';

test('approval must repeat the rejected half-open range rather than an earlier success', () => {
  const path = 'orders.parquet';
  const rejected = {
    action: 'range',
    generation: 1,
    status: 403,
    code: 'grant_expired',
    path,
    start: 16,
    end: 32,
  };
  const prefix = [
    { action: 'plan', generation: 1, status: 200 },
    { action: 'range', generation: 1, status: 206, path, start: 0, end: 16 },
    rejected,
    { action: 'plan', generation: 2, status: 200 },
  ];
  const retry = { action: 'range', generation: 2, status: 206, path, start: 16, end: 32 };
  verifyRenewal([...prefix, retry], 'approved');
  for (const wrong of [{ start: 0, end: 16 }, { end: 31 }, { path: 'other.parquet' }]) {
    assert.throws(
      () => verifyRenewal([...prefix, { ...retry, ...wrong }], 'approved'),
      /same rejected expired range/,
    );
  }
});

function verifiedReceipt(origin, stagingCommit = BROKER_COMMIT ?? 'a'.repeat(40)) {
  const id = 'dpl_Example';
  const provider = {
    deploymentId: id,
    origin,
    target: 'preview',
    readyState: 'READY',
    public: false,
    meta: { stagingCommit, buildSource: BUILD_SOURCE },
  };
  return {
    schema: 'axon.private-editor-staging-verification.v1',
    status: 'verified',
    origin,
    fullName,
    fixtureRevision,
    expected: { origin, stagingCommit },
    deployment: {
      authority: 'mock_broker',
      stagingCommit,
      id,
      target: 'preview',
      url: new URL(origin).host,
    },
    health: { authority: 'mock_broker', stagingCommit, deploymentId: id },
    provider: { atStart: provider, atEnd: structuredClone(provider) },
    comparisons: {
      providerTeamIsExpected: true,
      providerProjectIsExpected: true,
      providerTargetIsPreview: true,
      providerOriginIsRequested: true,
      providerCommitIsExpected: true,
      providerUnchangedDuringVerification: true,
      healthDeploymentIsProvider: true,
      healthProjectIsProvider: true,
      healthCommitIsProvider: true,
      healthStackIsProvider: true,
      grantRootIsStackBucket: true,
      grantRootIsHealth: true,
      liveInventoryIsPinnedFixture: true,
      brokerInventoryIsPinnedFixture: true,
    },
    build: { manifestSha256: MANIFEST_SHA256, sourceCommit: BUILD_SOURCE },
  };
}
const receipt = verifiedReceipt(staging);
function bind(value) {
  const bytes = Buffer.from(JSON.stringify(value));
  return { bytes, sha256: createHash('sha256').update(bytes).digest('hex'), fullName };
}

test('the operator pin binds the exact verified preview, table, and test authority', () => {
  const pin = bind(receipt);
  assert.deepEqual(qualificationTarget(targetOrigin(staging), pin), {
    mode: 'hosted-staging-test-broker',
    authorities: ['mock_broker'],
    stagingVerification: {
      sha256: pin.sha256,
      stagingCommit: receipt.deployment.stagingCommit,
      deploymentId: receipt.deployment.id,
    },
  });
  for (const stale of [
    { ...receipt, build: { ...receipt.build, sourceCommit: '1'.repeat(40) } },
    { ...receipt, build: { ...receipt.build, manifestSha256: '0'.repeat(64) } },
    {
      ...receipt,
      provider: {
        ...receipt.provider,
        atEnd: {
          ...receipt.provider.atEnd,
          meta: { ...receipt.provider.atEnd.meta, buildSource: '2'.repeat(40) },
        },
      },
    },
  ])
    assert.throws(() => qualificationTarget(staging, bind(stale)));
  const next = staging.replace('abcdef123', 'abcdef124');
  assert.throws(() => qualificationTarget(next, pin));
  assert.equal(
    qualificationTarget(next, bind(verifiedReceipt(next))).mode,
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
    assert.throws(() => qualificationTarget(targetOrigin(origin), bind(verifiedReceipt(origin))));
});

test(
  'the CI staging pin rejects a separately verified but different broker',
  {
    skip: !BROKER_COMMIT,
  },
  () => {
    assert.throws(
      () => qualificationTarget(staging, bind(verifiedReceipt(staging, 'b'.repeat(40)))),
      /reviewed broker pin/,
    );
  },
);

test('even a pinned receipt needs completed comparisons and matching provider identity', () => {
  for (const change of [
    (r) => delete r.status,
    (r) => delete r.comparisons.grantRootIsHealth,
    (r) => (r.comparisons.liveInventoryIsPinnedFixture = false),
    (r) => (r.provider.atStart.deploymentId = 'dpl_Other'),
    (r) => (r.provider.atEnd.origin = other),
    (r) => (r.health.authority = 'unity_catalog'),
    (r) => (r.health.deploymentId = 'dpl_Other'),
    (r) => (r.deployment.url = new URL(other).host),
  ]) {
    const r = verifiedReceipt(staging);
    change(r);
    assert.throws(() => qualificationTarget(staging, bind(r)));
  }
});

test('staging cookies belong to the verified deployment', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'private-editor-cookie-'));
  t.after(() => rmSync(dir, { recursive: true }));
  const path = join(dir, 'cookie.json');
  const cookie = { origin: staging, cookies: [{ name: 'example', value: 'example' }] };
  for (const deploymentId of [undefined, 'dpl_Other', receipt.deployment.id]) {
    writeFileSync(path, JSON.stringify({ ...cookie, deploymentId }), { mode: 0o600 });
    if (deploymentId === receipt.deployment.id)
      assert.equal(readSession(path, staging, receipt.deployment.id).length, 1);
    else assert.throws(() => readSession(path, staging, receipt.deployment.id));
  }
});

test('normal hosted qualification rejects mock_broker even on the staging deployment', () => {
  assert.deepEqual(qualificationTarget(targetOrigin(loopback)), {
    mode: 'loopback-runner-validation',
    authorities: ['unity_catalog', 'delta_sharing', 'mock_broker'],
  });
  if (combined) {
    for (const origin of [staging, other])
      assert.throws(
        () => qualificationTarget(targetOrigin(origin)),
        /requires the verified staging/,
      );
    return;
  }
  for (const origin of [staging, other])
    assert.deepEqual(qualificationTarget(targetOrigin(origin)), {
      mode: 'hosted-origin',
      authorities: ['unity_catalog', 'delta_sharing'],
    });
});
