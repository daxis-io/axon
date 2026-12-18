// Sources whose Delta reads go through a broker-issued ReadAccessPlan and the brokered worker.
// `daxis` is the first-party opt-in; `unity_catalog` is unchanged.
export const BROKERED_CATALOG_KINDS = ['unity_catalog', 'daxis'] as const;

export function isBrokeredSource(kind: string | null | undefined): boolean {
  return kind === 'unity_catalog' || kind === 'daxis';
}

/** Which persisted brokered kinds this build may dispatch: daxis only in the daxis build, UC only outside it. */
export function brokeredKindAllowed(
  kind: string | null | undefined,
  features: { daxisFirstPartyReader: boolean },
): boolean {
  if (kind === 'daxis') return features.daxisFirstPartyReader;
  if (kind === 'unity_catalog') return !features.daxisFirstPartyReader;
  return false;
}

/** Brokered dispatch gate: a persisted kind is dispatched only if this build mode allows it. */
export function brokeredDispatchAllowed(
  kind: string | null | undefined,
  features: { daxisFirstPartyReader: boolean },
): boolean {
  return isBrokeredSource(kind) && brokeredKindAllowed(kind, features);
}
