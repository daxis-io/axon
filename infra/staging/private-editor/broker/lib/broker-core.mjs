// Same-origin staging broker for the #175 private Delta reader.
//
// This ports the semantics of apps/axon-web/tests/private-delta/broker.mjs and minio.py to a hosted
// deployment: a session-bound plan, grants bound to session + execution + table + snapshot, a server
// enforced object allowlist, a complete scoped `_delta_log/` listing, and controlled renewal. State
// transitions are atomic (see state.mjs). Storage or state failures fail closed with 503.
import { createHash, timingSafeEqual } from 'node:crypto';
import { validGrantId, validRequestId } from './state.mjs';

export const MAX_RANGE_BYTES = 4 * 1024 * 1024;
const ARMED = new Set(['approved', 'denied']);

export function cookie(header, name) {
  for (const part of String(header ?? '').split(';')) {
    const [k, ...v] = part.trim().split('=');
    if (k === name) return v.join('=');
  }
  return undefined;
}

export function operatorAuthorized(header, expectedSha256) {
  if (typeof header !== 'string' || !/^[\w-]{43}$/.test(header)) return false;
  const actual = createHash('sha256').update(header).digest();
  return timingSafeEqual(actual, Buffer.from(expectedSha256, 'hex'));
}

// Snapshot scope exposes log entries up to the pin and hides the file v6 removed (except at v7).
// Table scope exposes every fixture object. Anything outside the fixture inventory is never visible.
export function visible(key, version, scope, fixture) {
  if (!fixture.keys.has(key)) return false;
  if (scope === 'table') return true;
  if (scope !== 'snapshot') return false;
  if (key.startsWith('_delta_log/')) return Number(key.split('/').pop().slice(0, 20)) <= version;
  return version === 7 || key !== fixture.removedKey;
}

// Vercel rewrites forward the original path to the function; the fallback names are set by the
// rewrite destination and must each appear exactly once.
export function route(url) {
  const p = url.pathname;
  if (p === '/v1/catalog/read-access-plan') return { op: 'plan' };
  let m = /^\/object-grants\/([^/]+)\/([^/]+)$/.exec(p);
  if (m) return { op: 'object', grantId: m[1], action: m[2] };
  m = /^\/v1\/staging-test\/([a-z]+)$/.exec(p);
  if (m) return { op: m[1] };
  const one = (name) => {
    const all = url.searchParams.getAll(name);
    return all.length === 1 ? all[0] : undefined;
  };
  const op = one('__op');
  if (op === 'plan') return { op };
  if (op === 'object') return { op, grantId: one('__grant'), action: one('__action') };
  if (op && /^[a-z]+$/.test(op)) return { op };
  return null;
}

export function json(status, data, headers = {}) {
  return {
    status,
    headers: { 'content-type': 'application/json', 'cache-control': 'no-store', ...headers },
    body: Buffer.from(JSON.stringify(data)),
  };
}

export function createBroker({ config, s3, state, now = Date.now, sleep }) {
  const fixture = {
    keys: new Set(config.inventory.map((o) => o.path)),
    removedKey: config.removedKey,
  };
  return async function handle({ method, url, headers, body: raw }) {
    const r = route(url);
    if (!r || (r.op !== 'plan' && r.op !== 'object')) return json(404, { code: 'not_found' });
    const action = r.op === 'plan' ? 'plan' : r.action;
    let body = {};
    if (raw.length) {
      try {
        body = JSON.parse(raw.toString('utf8'));
      } catch {
        body = null;
      }
    }
    const requestId = headers['x-daxis-request-id'];
    const pathParam = body?.path ?? url.searchParams.get('path') ?? undefined;
    const record = {
      action,
      requestId: validRequestId(requestId) ? requestId : undefined,
      path: typeof pathParam === 'string' ? pathParam : undefined,
      requestBytes: raw.length,
    };
    // Session reads that fail cannot be attributed to a session; they fail closed unrecorded.
    const sessionToken = cookie(headers.cookie, 'private_session');
    let session;
    try {
      session = await state.session(sessionToken);
    } catch {
      return json(503, { code: 'broker_unavailable' });
    }
    if (!session) return json(401, { code: 'session_required' });
    let opId;
    if (record.requestId) {
      try {
        opId = await state.beginOp(session, requestId);
      } catch {
        return json(503, { code: 'broker_unavailable' });
      }
    }
    async function reply(status, data, extra = {}) {
      const response = Buffer.isBuffer(data)
        ? { status, headers: { 'cache-control': 'no-store', ...extra }, body: data }
        : json(status, data, extra);
      Object.assign(record, {
        status,
        bodyBytes: response.body.length,
        atMs: now(),
        ...(data?.code === 'grant_expired' && { code: 'grant_expired' }),
        ...(status >= 500 && { failed: true, code: data?.code }),
      });
      // A lost record leaves its start marker unmatched, which collect reports as unknown.
      if (opId) await state.finishOp(session, requestId, opId, record).catch(() => {});
      return response;
    }
    try {
      return await serve();
    } catch (error) {
      return reply(error?.status === 416 ? 416 : 503, {
        code: error?.status === 416 ? 'invalid_range' : 'broker_unavailable',
      });
    }

    async function serve() {
      if (body === null || typeof body !== 'object' || Array.isArray(body))
        return reply(400, { code: 'invalid_request' });

      if (r.op === 'plan') {
        if (method !== 'POST') return reply(400, { code: 'invalid_request' });
        if (body.fullName !== config.fullName || !record.requestId)
          return reply(403, { code: 'blocked' });
        const version = body.snapshotVersion;
        if (!config.versions.includes(version)) return reply(403, { code: 'blocked' });
        const result = await state.plan(session, requestId, version);
        if (result.outcome === 'closed') return reply(401, { code: 'session_required' });
        if (result.outcome === 'blocked') return reply(403, { code: 'blocked' });
        Object.assign(record, {
          generation: result.generation,
          scope: result.scope,
          mode: result.mode,
          snapshotVersion: version,
        });
        if (result.outcome === 'denied') return reply(403, { code: 'blocked' });
        // The issued grant's own timestamps, so its lifetime is derived, never inferred.
        Object.assign(record, {
          grantIssuedAtMs: result.issuedAt,
          grantExpiresAtMs: result.expiresAt,
        });
        return reply(
          200,
          {
            plan_type: 'brokered_delta',
            fullName: config.fullName,
            tableId: config.tableId,
            tableRoot: config.tableRoot,
            grantId: result.grantId,
            expiresAtEpochMs: result.expiresAt,
            deltaAccessMode: 'delta_log',
            policyAuthority: { authority: config.authority, directExternalEngineRead: 'confirmed' },
            objectAccess: {
              list: true,
              head: true,
              get: true,
              rangeGet: true,
              batchSign: false,
              proxyRange: true,
            },
          },
          { 'x-axon-snapshot-version': String(version) },
        );
      }

      const grant = validGrantId(r.grantId) ? await state.grant(r.grantId) : null;
      if (!grant || grant.sessionId !== session.id || grant.requestId !== requestId)
        return reply(403, { code: 'blocked' });
      Object.assign(record, {
        generation: grant.generation,
        scope: grant.scope,
        mode: grant.mode,
        snapshotVersion: grant.version,
      });
      const path = record.path;
      const start = Number(url.searchParams.get('start'));
      const end = Number(url.searchParams.get('end'));
      if (action === 'range' && Number.isSafeInteger(start) && Number.isSafeInteger(end))
        Object.assign(record, { start, end });
      // Admission follows the execution's current state, not just the grant: a denied renewal is
      // terminal, and a grant from an earlier generation stops reading even before it expires.
      const admission = async () => {
        const current = await state.session(sessionToken);
        if (!current) return { status: 401, code: 'session_required' };
        if (current.tableReadWithdrawn) return { status: 403, code: 'blocked' };
        const execution = await state.execution(session, requestId);
        if (!execution || execution.denied) return { status: 403, code: 'blocked' };
        if (execution.generation !== grant.generation || now() >= grant.expiresAt)
          return { status: 403, code: 'grant_expired' };
        return null;
      };
      let refusal = await admission();
      if (refusal) return reply(refusal.status, { code: refusal.code });
      // The whole request is validated before any reservation or storage I/O.
      if (action === 'list') {
        if (method !== 'POST' || body.prefix !== '_delta_log/')
          return reply(400, { code: 'invalid_request' });
      } else if (action === 'head' || action === 'range') {
        if (method !== (action === 'head' ? 'POST' : 'GET'))
          return reply(400, { code: 'invalid_request' });
        if (
          action === 'range' &&
          (record.start === undefined || start < 0 || end <= start || end - start > MAX_RANGE_BYTES)
        )
          return reply(400, { code: 'invalid_request' });
        if (path === undefined || !visible(path, grant.version, grant.scope, fixture))
          return reply(403, { code: 'blocked' });
      } else return reply(400, { code: 'invalid_request' });
      // An armed first grant permits exactly one valid data range, reserved before storage I/O.
      // Only a confirmed competing reservation waits for expiry; store errors stay service errors.
      if (
        action === 'range' &&
        !path.startsWith('_delta_log/') &&
        grant.generation === 1 &&
        ARMED.has(grant.mode)
      ) {
        if (!(await state.reserveFirstRange(r.grantId, JSON.stringify([path, start, end])))) {
          await sleep(Math.max(0, grant.expiresAt - now() + 5));
          return reply(403, { code: 'grant_expired' });
        }
        // The reservation was awaited: re-check admission before reading storage.
        refusal = await admission();
        if (refusal) return reply(refusal.status, { code: refusal.code });
      }
      const trace = [];
      record.storageRequests = trace;

      if (action === 'list') {
        const objects = (await s3.list(trace, config.prefix + '_delta_log/', config.listPageSize))
          .map((o) => ({
            path: o.key.slice(config.prefix.length),
            sizeBytes: o.sizeBytes,
            etag: o.etag,
          }))
          .filter((o) => visible(o.path, grant.version, grant.scope, fixture));
        record.listedCommits = objects.flatMap(({ path }) => {
          const commit = /^_delta_log\/(\d{20})\.json$/.exec(path);
          return commit ? [Number(commit[1])] : [];
        });
        return reply(200, { objects });
      }
      if (action === 'head') {
        const head = await s3.head(trace, config.prefix + path);
        return reply(200, { path, ...head });
      }
      const result = await s3.range(trace, config.prefix + path, start, end);
      if (result.status === 416) return reply(416, { code: 'invalid_range' });
      if (result.status !== 206) return reply(502, { code: 'storage' });
      return reply(206, result.bytes, {
        'content-type': 'application/octet-stream',
        'content-range': result.contentRange,
        etag: result.etag,
      });
    }
  };
}
