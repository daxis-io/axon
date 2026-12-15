import { parseReadAccessPlan } from '../axon-browser-sdk.ts';

/**
 * `daxis` accepts only first-party Daxis plans; `external` (BFF/UC/mock) rejects them.
 * The worker derives the domain from its own build flags, never from the page.
 */
export type GrantAuthorityDomain = 'daxis' | 'external';

export async function readGrant(
  fullName: string,
  version: number,
  requestId: string,
  send: typeof fetch,
  domain: GrantAuthorityDomain = 'external',
) {
  const response = await send('/v1/catalog/read-access-plan', {
    method: 'POST',
    credentials: 'same-origin',
    redirect: 'error',
    cache: 'no-store',
    headers: { 'content-type': 'application/json', 'x-daxis-request-id': requestId },
    body: JSON.stringify({ fullName, snapshotVersion: version }),
  });
  if (!response.ok) throw new Error('Broker denied or could not authorize this table.');
  if (response.headers.get('x-axon-snapshot-version') !== String(version))
    throw new Error('Broker did not confirm the selected snapshot version.');
  const plan = parseReadAccessPlan(await response.json());
  if (
    plan.plan_type !== 'brokered_delta' ||
    plan.fullName !== fullName ||
    (plan.policyAuthority.authority === 'daxis') !== (domain === 'daxis') ||
    plan.deltaAccessMode !== 'delta_log' ||
    // Direct external-engine reads need `confirmed`. The Daxis proxy path never performs them,
    // so `daxis` plans are gated by their proxy routes below, not by this field.
    (domain === 'external' && plan.policyAuthority.directExternalEngineRead !== 'confirmed') ||
    !plan.objectAccess.list ||
    !plan.objectAccess.head ||
    !plan.objectAccess.get ||
    !plan.objectAccess.rangeGet ||
    !plan.objectAccess.proxyRange ||
    plan.expiresAtEpochMs <= Date.now() ||
    !/^[\w-]+$/.test(plan.grantId) ||
    !/^[\w.-]+$/.test(plan.tableId) ||
    !/^(s3|gs|r2|abfss):\/\/[\w.-]+\/[\w./%-]+$/.test(plan.tableRoot)
  ) {
    throw new Error('Broker did not authorize a private Delta log and range read.');
  }
  return plan;
}

export function requireSameTable(
  plan: { tableId: string; tableRoot: string; fullName: string },
  expected: { tableId: string; tableRoot: string; fullName: string },
) {
  if (
    plan.fullName !== expected.fullName ||
    plan.tableId !== expected.tableId ||
    plan.tableRoot !== expected.tableRoot
  ) {
    throw new Error('Broker changed the selected table identity.');
  }
}
