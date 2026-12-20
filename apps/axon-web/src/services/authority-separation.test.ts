import { expect, it } from 'vitest';
import { brokeredDispatchAllowed, brokeredKindAllowed } from './brokered-source.ts';
import { snapshotFromBrokeredDeltaReadPlan } from '../axon-browser-sdk.ts';

const daxisFeatures = { daxisFirstPartyReader: true };
const plainFeatures = { daxisFirstPartyReader: false };

it('dispatches a persisted kind only in the build mode that owns it', () => {
  expect(brokeredKindAllowed('daxis', daxisFeatures)).toBe(true);
  expect(brokeredKindAllowed('daxis', plainFeatures)).toBe(false);
  expect(brokeredKindAllowed('unity_catalog', plainFeatures)).toBe(true);
  expect(brokeredKindAllowed('unity_catalog', daxisFeatures)).toBe(false);
  expect(brokeredDispatchAllowed('local', plainFeatures)).toBe(false);
});

const resolved = {
  table_uri: 's3://private/orders',
  snapshot_version: 7,
  partition_column_types: {},
  browser_compatibility: {},
  required_capabilities: {},
  active_files: [],
} as never;

function plan(authority: string, direct: 'confirmed' | 'not_confirmed') {
  return {
    plan_type: 'brokered_delta',
    tableId: 'orders-123',
    fullName: 'project.analytics.orders',
    tableRoot: 's3://private/orders',
    grantId: 'grant-1',
    expiresAtEpochMs: Date.now() + 60_000,
    deltaAccessMode: 'delta_log',
    policyAuthority: { authority, directExternalEngineRead: direct },
    objectAccess: {
      list: true,
      head: true,
      get: true,
      rangeGet: true,
      batchSign: true,
      proxyRange: true,
    },
  } as never;
}

it('refuses a daxis plan at the direct-read converter even when it claims confirmed', () => {
  for (const direct of ['confirmed', 'not_confirmed'] as const) {
    expect(() => snapshotFromBrokeredDeltaReadPlan(plan('daxis', direct), resolved, {})).toThrow(
      'grant proxy',
    );
  }
});
