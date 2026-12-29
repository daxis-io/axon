import { parseReadAccessPlan } from '../axon-browser-sdk.ts';
import { assertFacadeMode } from './connector-features.ts';
import type { FacadeOpen } from './facade-client.ts';

export function validFacadeSelection({ fullName, version, requestId }: FacadeOpen) {
  return (
    typeof fullName === 'string' &&
    /^[a-z_]\w*\.[a-z_]\w*\.[a-z_]\w*$/i.test(fullName) &&
    Number.isSafeInteger(version) &&
    version >= 0 &&
    typeof requestId === 'string' &&
    /^[\w-]+$/.test(requestId)
  );
}

export async function readGrant(input: FacadeOpen, send: typeof fetch) {
  const { fullName, version, requestId, mode } = input;
  assertFacadeMode(mode);
  const turntable = mode === 'turntable_preview';
  if (turntable && !validFacadeSelection(input)) {
    throw new Error('Select one Turntable table and exact snapshot version.');
  }
  const response = await send('/v1/catalog/read-access-plan', {
    method: 'POST',
    credentials: 'same-origin',
    ...(turntable && { mode: 'same-origin' }),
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
    plan.deltaAccessMode !== 'delta_log' ||
    (turntable
      ? plan.policyAuthority.authority !== 'turntable' ||
        plan.policyAuthority.directExternalEngineRead !== 'not_confirmed' ||
        plan.objectAccess.batchSign
      : plan.policyAuthority.authority === 'turntable' ||
        plan.policyAuthority.directExternalEngineRead !== 'confirmed') ||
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
