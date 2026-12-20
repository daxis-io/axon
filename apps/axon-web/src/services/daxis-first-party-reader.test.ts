import { expect, it } from 'vitest';
import { readGrant, requireSameTable } from './brokered-grant.ts';
import {
  createDaxisObjectGrantClient,
  DaxisObjectGrantError,
} from '../../examples/daxis-object-grant-adapter.ts';

const fullName = 'project.analytics.orders';
const table = { tableId: 'orders-123', tableRoot: 's3://private/orders', latestVersion: 7 };
const files = new Map<string, Uint8Array>([
  ['_delta_log/00000000000000000007.json', new TextEncoder().encode('{"commitInfo":{}}\n')],
  ['part-0.parquet', new Uint8Array([80, 65, 82, 49, 1, 2, 3, 4, 5, 6, 7, 8])],
]);

// The agreed local test authority: the read-access plan plus the grant list/head/range shapes.
// It is in-process, so every request it receives is observable in `log`.
function localDaxisAuthority(authority: 'daxis' | 'mock_broker' = 'daxis') {
  const grants = new Map<string, { expiresAtEpochMs: number; revoked: boolean }>();
  const log: string[] = [];
  const send = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(String(input), 'https://axon.test');
    log.push(`${init?.method ?? 'GET'} ${url.pathname}`);
    if (url.pathname === '/v1/catalog/read-access-plan') {
      const body = JSON.parse(String(init?.body));
      if (body.fullName !== fullName || body.snapshotVersion !== table.latestVersion)
        return Response.json({ code: 'blocked' }, { status: 403 });
      const grantId = crypto.randomUUID();
      const expiresAtEpochMs = Date.now() + 60_000;
      grants.set(grantId, { expiresAtEpochMs, revoked: false });
      return Response.json(
        {
          plan_type: 'brokered_delta',
          tableId: table.tableId,
          fullName,
          tableRoot: table.tableRoot,
          grantId,
          expiresAtEpochMs,
          deltaAccessMode: 'delta_log',
          // Conservative: Daxis never confirms external-engine direct reads; the proxy path does not need it.
          policyAuthority: {
            authority,
            directExternalEngineRead: authority === 'daxis' ? 'not_confirmed' : 'confirmed',
          },
          objectAccess: {
            list: true,
            head: true,
            get: true,
            rangeGet: true,
            batchSign: false,
            proxyRange: true,
          },
        },
        { headers: { 'x-axon-snapshot-version': String(body.snapshotVersion) } },
      );
    }
    const [, , grantId, action] = url.pathname.split('/');
    const grant = grants.get(grantId);
    if (!grant || grant.revoked || Date.now() >= grant.expiresAtEpochMs)
      return Response.json({ code: 'grant_expired' }, { status: 403 });
    if (action === 'list') {
      const { prefix } = JSON.parse(String(init?.body));
      const objects = [...files]
        .filter(([path]) => path.startsWith(prefix))
        .map(([path, bytes]) => ({ path, sizeBytes: bytes.byteLength, etag: `"${path}"` }));
      return Response.json({ objects });
    }
    if (action === 'head') {
      const { path } = JSON.parse(String(init?.body));
      const bytes = files.get(path);
      if (!bytes) return Response.json({ code: 'blocked' }, { status: 403 });
      return Response.json({ path, sizeBytes: bytes.byteLength, etag: `"${path}"` });
    }
    if (action === 'range') {
      const path = url.searchParams.get('path') ?? '';
      const start = Number(url.searchParams.get('start'));
      const end = Number(url.searchParams.get('end'));
      const bytes = files.get(path);
      if (!bytes) return Response.json({ code: 'blocked' }, { status: 403 });
      return new Response(bytes.slice(start, end), {
        status: 206,
        headers: { 'content-type': 'application/octet-stream' },
      });
    }
    return Response.json({ code: 'invalid_request' }, { status: 400 });
  }) as typeof globalThis.fetch;
  return {
    send,
    log,
    revoke(grantId: string) {
      const grant = grants.get(grantId);
      if (grant) grant.revoked = true;
    },
  };
}

it('reads the exact enrolled snapshot only through grant routes, with no query or Arrow route', async () => {
  const authority = localDaxisAuthority();
  const plan = await readGrant(fullName, 7, 'req-1', authority.send, 'daxis');
  expect(plan.policyAuthority.authority).toBe('daxis');
  const client = createDaxisObjectGrantClient({ fetch: authority.send, requestId: 'req-1' });

  const listed = await client.list(plan, '_delta_log/');
  expect(listed.objects.map((object) => object.path)).toEqual([
    '_delta_log/00000000000000000007.json',
  ]);
  const head = await client.head(plan, 'part-0.parquet');
  expect(head.sizeBytes).toBe(12);
  const bytes = await client.range(plan, { path: 'part-0.parquet', start: 0, end: 4 });
  expect([...bytes]).toEqual([80, 65, 82, 49]);

  expect(authority.log.map((line) => line.replace(/[0-9a-f-]{36}/, '<grant>'))).toEqual([
    'POST /v1/catalog/read-access-plan',
    'POST /object-grants/<grant>/list',
    'POST /object-grants/<grant>/head',
    'GET /object-grants/<grant>/range',
  ]);
});

it('denies a table that is not enrolled and a snapshot that is not the enrolled one', async () => {
  const authority = localDaxisAuthority();
  await expect(
    readGrant('project.analytics.not_enrolled', 7, 'req-2', authority.send, 'daxis'),
  ).rejects.toThrow('Broker denied or could not authorize this table.');
  await expect(readGrant(fullName, 6, 'req-3', authority.send, 'daxis')).rejects.toThrow(
    'Broker denied or could not authorize this table.',
  );
  // Denial happens at the plan request, so no object route was ever reached.
  expect(authority.log).toEqual([
    'POST /v1/catalog/read-access-plan',
    'POST /v1/catalog/read-access-plan',
  ]);
});

it('keeps the daxis and external authority domains separate in both directions', async () => {
  const daxis = localDaxisAuthority('daxis');
  const mock = localDaxisAuthority('mock_broker');
  const refusal = 'Broker did not authorize a private Delta log and range read.';
  await expect(readGrant(fullName, 7, 'req-4', daxis.send, 'external')).rejects.toThrow(refusal);
  await expect(readGrant(fullName, 7, 'req-5', mock.send, 'daxis')).rejects.toThrow(refusal);
  await expect(readGrant(fullName, 7, 'req-6', mock.send)).resolves.toMatchObject({
    policyAuthority: { authority: 'mock_broker' },
  });
});

it('accepts the conservative not_confirmed status on the proxy path only', async () => {
  const authority = localDaxisAuthority('daxis');
  const plan = await readGrant(fullName, 7, 'req-8', authority.send, 'daxis');
  expect(plan.policyAuthority).toEqual({
    authority: 'daxis',
    directExternalEngineRead: 'not_confirmed',
  });
  const client = createDaxisObjectGrantClient({ fetch: authority.send, requestId: 'req-8' });
  expect([...(await client.range(plan, { path: 'part-0.parquet', start: 0, end: 4 }))]).toEqual([
    80, 65, 82, 49,
  ]);
});

it('still requires proxy range access for a daxis plan', async () => {
  const authority = localDaxisAuthority('daxis');
  const origin = authority.send;
  const send = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const response = await origin(input, init);
    if (!String(input).startsWith('/v1/catalog/read-access-plan')) return response;
    const plan = await response.json();
    return Response.json(
      { ...plan, objectAccess: { ...plan.objectAccess, proxyRange: false } },
      { headers: response.headers },
    );
  }) as typeof globalThis.fetch;
  await expect(readGrant(fullName, 7, 'req-9', send, 'daxis')).rejects.toThrow(
    'Broker did not authorize a private Delta log and range read.',
  );
});

it('reports grant revocation to the client and recovers through a fresh grant', async () => {
  const authority = localDaxisAuthority();
  const plan = await readGrant(fullName, 7, 'req-7', authority.send, 'daxis');
  const client = createDaxisObjectGrantClient({ fetch: authority.send, requestId: 'req-7' });
  authority.revoke(plan.grantId);

  const error = await client
    .range(plan, { path: 'part-0.parquet', start: 0, end: 4 })
    .catch((caught: unknown) => caught);
  expect(error).toBeInstanceOf(DaxisObjectGrantError);
  expect((error as DaxisObjectGrantError).code).toBe('grant_expired');

  const renewed = await readGrant(fullName, 7, 'req-7', authority.send, 'daxis');
  requireSameTable(renewed, plan);
  expect(renewed.grantId).not.toBe(plan.grantId);
  const bytes = await client.range(renewed, { path: 'part-0.parquet', start: 0, end: 4 });
  expect([...bytes]).toEqual([80, 65, 82, 49]);
});
