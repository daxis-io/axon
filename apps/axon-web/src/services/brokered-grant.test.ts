import { afterEach, expect, it, vi } from 'vitest';
import { readGrant, requireSameTable } from './brokered-grant.ts';
import { CONNECTOR_FEATURES, connectorFeaturesFromEnv } from './connector-features.ts';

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
const selection = { fullName: identity.fullName, version: 7, requestId: 'one-read' };
const origin = 'https://preview.example.test:4179';
const preview = { ...selection, mode: 'turntable_preview' } as const;
const turntable = {
  ...plan,
  policyAuthority: { authority: 'turntable', directExternalEngineRead: 'not_confirmed' },
};
const reply = (payload: unknown) =>
  Response.json(payload, { headers: { 'x-axon-snapshot-version': '7' } });

afterEach(() => {
  delete CONNECTOR_FEATURES.turntablePreviewOrigin;
  vi.unstubAllGlobals();
});

it.each(['unity_catalog', 'delta_sharing', 'mock_broker'])(
  'retains the confirmed legacy %s proxy',
  async (authority) => {
    const payload = { ...plan, policyAuthority: { ...plan.policyAuthority, authority } };
    await expect(readGrant(selection, async () => reply(payload))).resolves.toMatchObject(payload);
  },
);

it.each([
  undefined,
  '',
  'not a URL',
  'https://*.example.test',
  'http://preview.example.test',
  'https://preview.example.test:443',
  'https://user:pass@preview.example.test',
  'https://Preview.example.test',
  origin + '/',
  origin + '/preview',
  origin + '?preview=1',
  origin + '#preview',
])('ignores invalid or absent origin configuration %s', (value) => {
  expect(
    connectorFeaturesFromEnv({ VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: value }).turntablePreviewOrigin,
  ).toBeUndefined();
});

it.each(['https://preview.example.test', origin])('accepts canonical HTTPS origin %s', (value) => {
  expect(
    connectorFeaturesFromEnv({ VITE_AXON_TURNTABLE_PREVIEW_ORIGIN: value }).turntablePreviewOrigin,
  ).toBe(value);
});

it('requires a build origin, exact browser origin and explicit valid mode', async () => {
  const send = vi.fn<typeof fetch>(async () => reply(turntable));
  vi.stubGlobal('location', { origin });
  await expect(readGrant(preview, send)).rejects.toThrow('opt-in');
  CONNECTOR_FEATURES.turntablePreviewOrigin = origin;
  vi.stubGlobal('location', { origin: 'https://preview.example.test' });
  await expect(readGrant(preview, send)).rejects.toThrow('trusted origin');
  vi.stubGlobal('location', { origin });
  // Workers receive untyped messages at runtime.
  await expect(
    readGrant({ ...preview, mode: 'other' } as unknown as typeof preview, send),
  ).rejects.toThrow('opt-in');
  await expect(readGrant({ ...preview, version: -1 }, send)).rejects.toThrow('exact snapshot');
  expect(send).not.toHaveBeenCalled();
  await expect(readGrant(preview, send)).resolves.toMatchObject(turntable);
  expect(send).toHaveBeenCalledExactlyOnceWith('/v1/catalog/read-access-plan', {
    method: 'POST',
    mode: 'same-origin',
    credentials: 'same-origin',
    redirect: 'error',
    cache: 'no-store',
    headers: { 'content-type': 'application/json', 'x-daxis-request-id': selection.requestId },
    body: JSON.stringify({ fullName: selection.fullName, snapshotVersion: selection.version }),
  });
});

it.each([
  ['legacy authority', plan],
  [
    'direct claim',
    {
      ...turntable,
      policyAuthority: { ...turntable.policyAuthority, directExternalEngineRead: 'confirmed' },
    },
  ],
  [
    'signed URL capability',
    { ...turntable, objectAccess: { ...plan.objectAccess, batchSign: true } },
  ],
  ['presigned mode', { ...turntable, deltaAccessMode: 'presigned_files' }],
  ['storage bearer URL', { ...turntable, grantId: 'https://store.test/data?signature=abc' }],
  ['raw credential field', { ...turntable, aws_session_token: 'rejected' }],
])('rejects Turntable preview with %s', async (_, payload) => {
  CONNECTOR_FEATURES.turntablePreviewOrigin = origin;
  vi.stubGlobal('location', { origin });
  await expect(readGrant(preview, async () => reply(payload))).rejects.toThrow();
});

it('never accepts Turntable on the legacy path, even if the grant claims direct support', async () => {
  for (const payload of [
    turntable,
    {
      ...turntable,
      policyAuthority: { ...turntable.policyAuthority, directExternalEngineRead: 'confirmed' },
    },
  ]) {
    await expect(readGrant(selection, async () => reply(payload))).rejects.toThrow();
  }
});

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
  await expect(readGrant(selection, send)).rejects.toThrow();
});
it.each(['fullName', 'tableId', 'tableRoot'] as const)('checks %s on grant renewal', (field) => {
  expect(() => requireSameTable({ ...identity, [field]: 'changed' }, identity)).toThrow('identity');
});
