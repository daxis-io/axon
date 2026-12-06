// Test-only operator plane for the staging broker. Every call needs the operator key (whose SHA-256
// is baked into the deployment) on top of Vercel deployment protection. Controls act only on the
// session named by the caller's own `private_session` cookie.
import { cookie, json, operatorAuthorized, route } from './broker-core.mjs';
import { validRequestId } from './state.mjs';

const SESSION_TTL_MS = { min: 60_000, max: 12 * 3_600_000, default: 8 * 3_600_000 };
const ARM_WINDOW_MS = 180_000;

export function createStaging({ config, state, health, now = Date.now }) {
  return async function handle({ method, url, headers, body: raw }) {
    const r = route(url);
    if (!r || !['session', 'control', 'health'].includes(r.op))
      return json(404, { code: 'not_found' });
    if (!operatorAuthorized(headers['x-axon-staging-operator'], config.operatorKeySha256))
      return json(401, { code: 'operator_required' });
    if (r.op === 'health') return json(200, await health());
    if (method !== 'POST') return json(405, { code: 'method_not_allowed' });
    let body;
    try {
      body = raw.length ? JSON.parse(raw.toString('utf8')) : {};
    } catch {
      return json(400, { code: 'invalid_request' });
    }
    if (!body || typeof body !== 'object' || Array.isArray(body))
      return json(400, { code: 'invalid_request' });

    if (r.op === 'session') {
      const scope = body.scope ?? 'table';
      const ttlMs = body.ttlSeconds === undefined ? SESSION_TTL_MS.default : body.ttlSeconds * 1000;
      if (
        !['table', 'snapshot'].includes(scope) ||
        !Number.isSafeInteger(ttlMs) ||
        ttlMs < SESSION_TTL_MS.min ||
        ttlMs > SESSION_TTL_MS.max
      )
        return json(400, { code: 'invalid_request' });
      const { token, session } = await state.createSession({ scope, ttlMs });
      return json(
        201,
        { scope, expiresAtEpochMs: session.expiresAtEpochMs },
        {
          'set-cookie':
            `private_session=${token}; Path=/; HttpOnly; Secure; SameSite=Strict; ` +
            `Max-Age=${Math.floor(ttlMs / 1000)}`,
        },
      );
    }

    const session = await state.session(cookie(headers.cookie, 'private_session'));
    if (!session) return json(401, { code: 'session_required' });
    switch (body.action) {
      case 'arm': {
        const firstGrantMs = body.firstGrantMs ?? config.armedGrantMs;
        if (
          !['approved', 'denied'].includes(body.phase) ||
          !Number.isSafeInteger(firstGrantMs) ||
          firstGrantMs < 1000 ||
          firstGrantMs > 60_000
        )
          return json(400, { code: 'invalid_request' });
        Object.assign(session, {
          armed: body.phase,
          armedGrantMs: firstGrantMs,
          armedUntilEpochMs: now() + ARM_WINDOW_MS,
        });
        await state.saveSession(session);
        return json(200, {
          armed: body.phase,
          firstGrantMs,
          armedUntilEpochMs: session.armedUntilEpochMs,
        });
      }
      case 'disarm':
      case 'revoke': {
        Object.assign(session, { armed: null, armedGrantMs: null, armedUntilEpochMs: null });
        if (body.action === 'revoke') session.revoked = true;
        await state.saveSession(session);
        return json(200, { [body.action === 'revoke' ? 'revoked' : 'disarmed']: true });
      }
      case 'collect': {
        const ids = body.requestIds;
        if (
          !Array.isArray(ids) ||
          ids.length === 0 ||
          ids.length > 64 ||
          !ids.every(validRequestId) ||
          new Set(ids).size !== ids.length
        )
          return json(400, { code: 'invalid_request' });
        const rows = (await Promise.all(ids.map((id) => state.records(session, id)))).flat();
        rows.sort((a, b) => (a.sk < b.sk ? -1 : a.sk > b.sk ? 1 : 0));
        const operations = rows.map(({ value }) => value);
        const upstream = operations.flatMap((o) => o.storageRequests ?? []);
        if (session.armed) {
          Object.assign(session, { armed: null, armedGrantMs: null, armedUntilEpochMs: null });
          await state.saveSession(session);
        }
        return json(200, {
          requestIds: ids.filter((id) => operations.some((o) => o.requestId === id)),
          operations,
          layers: {
            broker: {
              requests: operations.length,
              requestBodyBytes: operations.reduce((s, o) => s + o.requestBytes, 0),
              responseBodyBytes: operations.reduce((s, o) => s + o.bodyBytes, 0),
            },
            storage: {
              requests: upstream.length,
              requestBodyBytes: 0,
              responseBodyBytes: upstream.reduce((s, o) => s + o.bodyBytes, 0),
            },
          },
        });
      }
      default:
        return json(400, { code: 'invalid_request' });
    }
  };
}
