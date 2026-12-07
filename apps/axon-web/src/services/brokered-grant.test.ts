import { expect, it } from 'vitest';
import { readGrant, requireSameTable } from './brokered-grant.ts';

const identity = {
  fullName: 'project.analytics.orders',
  tableId: 'orders-123',
  tableRoot: 's3://private/orders',
};
const plan = {
  ...identity,
  plan_type: 'brokered_delta',
  grantId: 'grant-1',
  expiresAtEpochMs: Date.now() + 60_000,
  deltaAccessMode: 'delta_log',
  policyAuthority: { authority: 'unity_catalog', directExternalEngineRead: 'confirmed' },
  objectAccess: {
    list: true,
    head: true,
    get: true,
    rangeGet: true,
    batchSign: false,
    proxyRange: true,
  },
};
it.each([
  ['unconfirmed pin', '8', plan],
  [
    'unconfirmed policy',
    '7',
    {
      ...plan,
      policyAuthority: { authority: 'unity_catalog', directExternalEngineRead: 'not_confirmed' },
    },
  ],
  ['missing proxy', '7', { ...plan, objectAccess: { ...plan.objectAccess, proxyRange: false } }],
  ['different name', '7', { ...plan, fullName: 'other.table.name' }],
  ['expired grant', '7', { ...plan, expiresAtEpochMs: 1 }],
  ['different access mode', '7', { ...plan, deltaAccessMode: 'presigned_files' }],
] as const)('rejects a %s from the broker', async (_, version, payload) => {
  const send: typeof fetch = async () =>
    Response.json(payload, { headers: { 'x-axon-snapshot-version': version } });
  await expect(readGrant(identity.fullName, 7, 'one-read', send)).rejects.toThrow();
});
it.each(['fullName', 'tableId', 'tableRoot'] as const)('checks %s on grant renewal', (field) => {
  expect(() => requireSameTable({ ...identity, [field]: 'changed' }, identity)).toThrow('identity');
});
