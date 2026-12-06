import assert from 'node:assert/strict';
import test from 'node:test';
import { qualificationTarget, targetOrigin } from './hosted-origin.mjs';

const staging = 'https://axon-private-editor-staging-msitlguas-daxis-tech.vercel.app';
const other = 'https://another-preview.example';
const loopback = 'https://private-editor.test:4242';

test('the staging opt-in binds the deployment and requires mock_broker', () => {
  assert.deepEqual(qualificationTarget(targetOrigin(staging), true), {
    mode: 'hosted-staging-test-broker',
    authorities: ['mock_broker'],
  });
  for (const origin of [other, staging + '.example.org', staging + ':444', loopback])
    assert.throws(() => qualificationTarget(targetOrigin(origin), true));
});

test('normal hosted qualification rejects mock_broker even on the staging deployment', () => {
  for (const origin of [staging, other])
    assert.deepEqual(qualificationTarget(targetOrigin(origin), false), {
      mode: 'hosted-origin',
      authorities: ['unity_catalog', 'delta_sharing'],
    });
  assert.equal(
    qualificationTarget(targetOrigin(loopback), false).mode,
    'loopback-runner-validation',
  );
});
