type ViteEnv = Record<string, string | boolean | undefined>;

export type ConnectorFeatureFlags = {
  bffAuthServiceConnectors: boolean;
  turntablePreviewOrigin?: string;
};

const env = ((import.meta as ImportMeta & { readonly env?: ViteEnv }).env ?? {}) as ViteEnv;

export function connectorFeaturesFromEnv(input: ViteEnv): ConnectorFeatureFlags {
  const rawMode = String(input.VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS ?? '').toLowerCase();

  const origin = input.VITE_AXON_TURNTABLE_PREVIEW_ORIGIN;
  let turntablePreviewOrigin: string | undefined;
  if (typeof origin === 'string') {
    try {
      const preview = new URL(origin);
      if (
        preview.protocol === 'https:' &&
        preview.origin === origin &&
        !preview.hostname.includes('*')
      ) {
        turntablePreviewOrigin = preview.origin;
      }
    } catch {
      // A malformed origin leaves the preview disabled.
    }
  }

  return {
    bffAuthServiceConnectors: rawMode === 'enabled',
    turntablePreviewOrigin,
  };
}

export const CONNECTOR_FEATURES = connectorFeaturesFromEnv(env);

export const TURNTABLE_PREVIEW_TABLE = {
  fullName: 'preview.analytics.orders',
  version: 0,
} as const;

export function isTurntablePreviewOrigin(features: ConnectorFeatureFlags): boolean {
  return (
    !!features.turntablePreviewOrigin &&
    globalThis.location?.origin === features.turntablePreviewOrigin
  );
}

export function assertFacadeMode(mode: unknown): void {
  if (mode === undefined) return;
  if (mode !== 'turntable_preview' || !isTurntablePreviewOrigin(CONNECTOR_FEATURES)) {
    throw new Error('Turntable preview requires opt-in at its trusted origin.');
  }
}
