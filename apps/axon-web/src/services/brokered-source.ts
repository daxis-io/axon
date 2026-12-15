// Sources whose Delta reads go through a broker-issued ReadAccessPlan and the brokered worker.
// `daxis` is the first-party opt-in; `unity_catalog` is unchanged.
export const BROKERED_CATALOG_KINDS = ['unity_catalog', 'daxis'] as const;

export function isBrokeredSource(kind: string | null | undefined): boolean {
  return kind === 'unity_catalog' || kind === 'daxis';
}
