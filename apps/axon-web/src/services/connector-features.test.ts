import { expect, it } from 'vitest';
import {
  assertDaxisFirstPartyOrigin,
  brokeredGrantDomain,
  connectorFeaturesFromEnv,
} from './connector-features.ts';

const target = 'https://axon-private.test';

it('is off by default and never shares a build with the BFF connectors', () => {
  const off = connectorFeaturesFromEnv({});
  expect(off).toEqual({ bffAuthServiceConnectors: false, daxisFirstPartyReader: false });
  expect(brokeredGrantDomain(off)).toBe('external');
  expect(() =>
    connectorFeaturesFromEnv({
      VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS: 'enabled',
      VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
      VITE_AXON_DAXIS_FIRST_PARTY_TARGET: target,
    }),
  ).toThrow('cannot be combined');
});

it('requires an explicit origin for the first-party reader', () => {
  for (const bad of [
    undefined,
    '',
    'https://axon-private.test/path',
    'http://axon-private.test',
    'https://user:pass@axon-private.test',
  ]) {
    expect(() =>
      connectorFeaturesFromEnv({
        VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
        VITE_AXON_DAXIS_FIRST_PARTY_TARGET: bad,
      }),
    ).toThrow('explicit origin');
  }
  expect(
    connectorFeaturesFromEnv({
      VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
      VITE_AXON_DAXIS_FIRST_PARTY_TARGET: 'http://127.0.0.1:4173',
    }).daxisFirstPartyTarget,
  ).toBe('http://127.0.0.1:4173');
});

it('binds the first-party domain to exactly its explicit origin', () => {
  const features = connectorFeaturesFromEnv({
    VITE_AXON_DAXIS_FIRST_PARTY_READER: 'enabled',
    VITE_AXON_DAXIS_FIRST_PARTY_TARGET: target,
  });
  expect(brokeredGrantDomain(features)).toBe('daxis');
  expect(() => assertDaxisFirstPartyOrigin(features, target)).not.toThrow();
  expect(() => assertDaxisFirstPartyOrigin(features, 'https://evil.test')).toThrow(
    'not bound to this origin',
  );
  expect(() => assertDaxisFirstPartyOrigin(connectorFeaturesFromEnv({}), target)).toThrow(
    'not bound to this origin',
  );
});
