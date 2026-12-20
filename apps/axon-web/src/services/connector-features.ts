type ViteEnv = Record<string, string | boolean | undefined>;

export type ConnectorFeatureFlags = {
  bffAuthServiceConnectors: boolean;
  /** First-party Daxis private reader. Opt-in, exclusive of the BFF auth-service connectors. */
  daxisFirstPartyReader: boolean;
  /** Explicit origin the Daxis reader is bound to; present only when the reader is enabled. */
  daxisFirstPartyTarget?: string;
};

const env = ((import.meta as ImportMeta & { readonly env?: ViteEnv }).env ?? {}) as ViteEnv;

export function connectorFeaturesFromEnv(input: ViteEnv): ConnectorFeatureFlags {
  const rawMode = String(input.VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS ?? '').toLowerCase();
  const rawDaxis = String(input.VITE_AXON_DAXIS_FIRST_PARTY_READER ?? '').toLowerCase();
  const bffAuthServiceConnectors = rawMode === 'enabled';
  const daxisFirstPartyReader = rawDaxis === 'enabled';
  // Fail closed: the Daxis authority must never share a build with the BFF authority domain.
  if (bffAuthServiceConnectors && daxisFirstPartyReader)
    throw new Error(
      'VITE_AXON_DAXIS_FIRST_PARTY_READER cannot be combined with VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS.',
    );
  if (!daxisFirstPartyReader) return { bffAuthServiceConnectors, daxisFirstPartyReader };
  return {
    bffAuthServiceConnectors,
    daxisFirstPartyReader,
    daxisFirstPartyTarget: explicitDaxisTarget(input.VITE_AXON_DAXIS_FIRST_PARTY_TARGET),
  };
}

/** An explicit origin only: https, or loopback http for local runs. No path, query or credentials. */
function explicitDaxisTarget(value: unknown): string {
  const raw = typeof value === 'string' ? value : '';
  let target: URL;
  try {
    target = new URL(raw);
  } catch {
    throw new Error('VITE_AXON_DAXIS_FIRST_PARTY_TARGET must be an explicit origin.');
  }
  const loopback = target.hostname === 'localhost' || target.hostname === '127.0.0.1';
  const exact = target.origin === raw.replace(/\/$/, '');
  if (
    !exact ||
    target.username ||
    target.password ||
    !(target.protocol === 'https:' || (target.protocol === 'http:' && loopback))
  )
    throw new Error('VITE_AXON_DAXIS_FIRST_PARTY_TARGET must be an explicit origin.');
  return target.origin;
}

/**
 * Refuses to hand out a Daxis grant unless this page is the explicit target the build pinned.
 * Runs before any plan request, so no hosted credential is sent to any other origin.
 */
export function assertDaxisFirstPartyOrigin(
  features: ConnectorFeatureFlags,
  pageOrigin: string,
): void {
  if (!features.daxisFirstPartyReader || features.daxisFirstPartyTarget !== pageOrigin)
    throw new Error('Daxis first-party reader is not bound to this origin.');
}

/** The policy authority domain a build accepts for brokered Delta grants. */
export function brokeredGrantDomain(features: ConnectorFeatureFlags): 'daxis' | 'external' {
  return features.daxisFirstPartyReader ? 'daxis' : 'external';
}

export const CONNECTOR_FEATURES = connectorFeaturesFromEnv(env);
