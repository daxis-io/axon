// Test-only operator plane for the staging broker. Every call needs the operator key (whose SHA-256
// is baked into the deployment) on top of Vercel deployment protection. Sessions are bound to this
// deployment, and controls act only on the session named by the caller's own cookie.
import { cookie, json, operatorAuthorized, route } from './broker-core.mjs';
import { validRequestId } from './state.mjs';

const SESSION_TTL_MS = { min: 60_000, max: 12 * 3_600_000, default: 8 * 3_600_000 };
export const ARM_WINDOW_MS = 180_000;

// Service counters are only reported when every attributable operation is accounted for.
// Unknown outcomes (a start marker without a record) or unknown storage traffic omit the layer.
export function layersFor({ operations, completeness }) {
  const layers = {};
  if (completeness.unknownOutcome === 0) {
    layers.broker = {
      requests: operations.length,
      requestBodyBytes: operations.reduce((s, o) => s + o.requestBytes, 0),
      responseBodyBytes: operations.reduce((s, o) => s + o.bodyBytes, 0),
    };
    if (completeness.storageUnknown === 0) {
      const upstream = operations.flatMap((o) => o.storageRequests ?? []);
      layers.storage = {
        requests: upstream.length,
        requestBodyBytes: 0,
        responseBodyBytes: upstream.reduce((s, o) => s + o.bodyBytes, 0),
      };
    }
  }
  return layers;
}

export function createStaging({ config, state, health }) {
  return async function handle({ method, url, headers, body: raw }) {
    const r = route(url);
    if (!r || !['session', 'control', 'health'].includes(r.op))
      return json(404, { code: 'not_found' });
    if (!operatorAuthorized(headers['x-axon-staging-operator'], config.operatorKeySha256))
      return json(401, { code: 'operator_required' });
    try {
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
        const ttlMs =
          body.ttlSeconds === undefined ? SESSION_TTL_MS.default : body.ttlSeconds * 1000;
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
          { scope, expiresAtEpochMs: session.expiresAt, deploymentId: session.deploymentId },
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
          const arm = await state.arm(session, {
            phase: body.phase,
            grantMs: firstGrantMs,
            windowMs: ARM_WINDOW_MS,
          });
          if (!arm) return json(401, { code: 'session_required' });
          return json(200, { armed: arm.armPhase, firstGrantMs, armedUntilEpochMs: arm.armUntil });
        }
        case 'disarm':
          return json(200, { disarmed: await state.disarm(session, session.armId) });
        case 'revoke':
          await state.revoke(session);
          return json(200, { revoked: true });
        case 'withdraw-table-read':
          if (Object.keys(body).length !== 1) return json(400, { code: 'invalid_request' });
          if (!(await state.withdrawTableRead(session)))
            return json(401, { code: 'session_required' });
          return json(200, { tableReadWithdrawn: true });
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
          const evidence = await state.evidence(session, ids);
          // A control left unused by this phase must not leak into the next one.
          await state.disarm(session, session.armId);
          return json(200, {
            requestIds: ids.filter((id) => evidence.operations.some((o) => o.requestId === id)),
            operations: evidence.operations,
            completeness: evidence.completeness,
            layers: layersFor(evidence),
          });
        }
        default:
          return json(400, { code: 'invalid_request' });
      }
    } catch {
      return json(503, { code: 'broker_unavailable' });
    }
  };
}
