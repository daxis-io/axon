// Same-origin staging broker for the #175 private Delta reader.
//
// This ports the semantics of apps/axon-web/tests/private-delta/broker.mjs and minio.py to a hosted
// deployment: a session-bound plan, grants bound to session + execution + table + snapshot, a server
// enforced object allowlist, a complete scoped `_delta_log/` listing, and controlled renewal.
import { randomUUID, createHash, timingSafeEqual } from 'node:crypto';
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
    const session = await state.session(cookie(headers.cookie, 'private_session'));
    async function reply(status, data, extra = {}) {
      const response = Buffer.isBuffer(data)
        ? { status, headers: { 'cache-control': 'no-store', ...extra }, body: data }
        : json(status, data, extra);
      Object.assign(record, {
        status,
        bodyBytes: response.body.length,
        atMs: now(),
        ...(data?.code === 'grant_expired' && { code: 'grant_expired' }),
      });
      if (session && record.requestId) await state.appendRecord(session, record);
      return response;
    }
    if (!session) return reply(401, { code: 'session_required' });
    if (body === null || typeof body !== 'object' || Array.isArray(body))
      return reply(400, { code: 'invalid_request' });

    if (r.op === 'plan') {
      if (method !== 'POST') return reply(400, { code: 'invalid_request' });
      if (body.fullName !== config.fullName || !record.requestId)
        return reply(403, { code: 'blocked' });
      const version = body.snapshotVersion;
      if (!config.versions.includes(version)) return reply(403, { code: 'blocked' });
      const execution = await state.getExecution(session, requestId);
      if (execution && execution.version !== version) return reply(403, { code: 'blocked' });
      const generation = execution ? execution.generation + 1 : 1;
      let mode = execution?.mode ?? 'ordinary';
      let lifetime = config.grantMs;
      // An arm is one-shot: the session's next new execution consumes it. An unused arm lapses.
      if (!execution && session.armed) {
        if (session.armedUntilEpochMs > now()) {
          mode = session.armed;
          lifetime = session.armedGrantMs ?? config.armedGrantMs;
        }
        Object.assign(session, { armed: null, armedGrantMs: null, armedUntilEpochMs: null });
        await state.saveSession(session);
      }
      const scope = execution ? execution.scope : session.scope;
      Object.assign(record, { generation, scope, mode, snapshotVersion: version });
      if (generation > config.maxGenerations) return reply(403, { code: 'blocked' });
      await state.putExecution(session, requestId, { version, scope, mode, generation });
      if (execution && mode === 'denied') return reply(403, { code: 'blocked' });
      const grantId = randomUUID();
      const expiresAtEpochMs = now() + lifetime;
      await state.putGrant(session, grantId, {
        session: session.id,
        requestId,
        version,
        scope,
        mode,
        generation,
        expiresAtEpochMs,
        started: false,
      });
      return reply(
        200,
        {
          plan_type: 'brokered_delta',
          fullName: config.fullName,
          tableId: config.tableId,
          tableRoot: config.tableRoot,
          grantId,
          expiresAtEpochMs,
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

    const grant = validGrantId(r.grantId) ? await state.getGrant(r.grantId) : null;
    if (!grant || grant.session !== session.id || grant.requestId !== requestId)
      return reply(403, { code: 'blocked' });
    Object.assign(record, {
      generation: grant.generation,
      scope: grant.scope,
      mode: grant.mode,
      snapshotVersion: grant.version,
    });
    const path = record.path;
    const dataRange = action === 'range' && path !== undefined && !path.startsWith('_delta_log/');
    const start = Number(url.searchParams.get('start'));
    const end = Number(url.searchParams.get('end'));
    if (action === 'range' && Number.isSafeInteger(start) && Number.isSafeInteger(end))
      Object.assign(record, { start, end });
    // An armed execution's first grant stalls its second data range until expiry, so the browser
    // must renew mid-scan and retry the exact failed range.
    if (dataRange && grant.started && grant.generation === 1 && ARMED.has(grant.mode))
      await sleep(Math.max(0, grant.expiresAtEpochMs - now() + 5));
    if (now() >= grant.expiresAtEpochMs) return reply(403, { code: 'grant_expired' });
    const trace = [];
    record.storageRequests = trace;

    if (action === 'list' && method === 'POST' && body.prefix === '_delta_log/') {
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
    if (action === 'head' && method === 'POST') {
      if (path === undefined || !visible(path, grant.version, grant.scope, fixture))
        return reply(403, { code: 'blocked' });
      const head = await s3.head(trace, config.prefix + path);
      return reply(200, { path, ...head });
    }
    if (action !== 'range' || method !== 'GET') return reply(400, { code: 'invalid_request' });
    if (record.start === undefined || start < 0 || end <= start || end - start > MAX_RANGE_BYTES)
      return reply(400, { code: 'invalid_request' });
    if (path === undefined || !visible(path, grant.version, grant.scope, fixture))
      return reply(403, { code: 'blocked' });
    const result = await s3.range(trace, config.prefix + path, start, end);
    if (result.status !== 206) return reply(result.status === 416 ? 416 : 502, { code: 'storage' });
    if (dataRange && !grant.started) {
      grant.started = true;
      await state.putGrant(session, r.grantId, grant);
    }
    return reply(206, result.bytes, {
      'content-type': 'application/octet-stream',
      'content-range': result.contentRange,
      etag: result.etag,
    });
  };
}
