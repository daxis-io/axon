// Broker state with atomic, conditional transitions.
//
// Invariants (exercised by test/state.test.mjs against the in-memory store):
// - A session is stored by SHA-256 of its bearer token and is bound to one deployment.
// - Revocation is terminal. Nothing sets `revoked` back, and every arm, execution, renewal and
//   grant transition requires `revoked = false` in the same transaction.
// - An execution binds version, scope and mode once. Each renewal advances `generation` by exactly
//   one from the value it read.
// - An arm is consumed by at most one new execution, atomically with that execution's creation.
// - On an armed first grant, exactly one data range (by path and bounds) is reserved before any
//   storage I/O. Every other data range on that grant waits for expiry without touching storage.
// - Object requests are admitted only on the execution's current generation; a denied renewal
//   marks the execution terminal, so no earlier grant keeps reading.
// - Every attributable broker operation writes a start marker before work and a record after.
//   A marker without a record is reported as an operation of unknown outcome. Records are ordered
//   by an atomic per-execution completion counter.
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { eq, exists, gt, missing, or, withRetries } from './ddb.mjs';

const DAY_MS = 86_400_000;
const ARM = ['armId', 'armPhase', 'armGrantMs', 'armUntil'];
export const tokenId = (token) => createHash('sha256').update(token).digest('hex');
export const validToken = (token) => typeof token === 'string' && /^[\w-]{43}$/.test(token);
export const validRequestId = (id) => typeof id === 'string' && /^[\w.:-]{1,128}$/.test(id);
export const validGrantId = (id) => typeof id === 'string' && /^[0-9a-f-]{36}$/.test(id);

const sessionKey = (sid) => ({ pk: 'session#' + sid, sk: '-' });
const execKey = (sid, rid) => ({ pk: 'exec#' + sid, sk: rid });
const grantKey = (gid) => ({ pk: 'grant#' + gid, sk: '-' });
const opsPk = (sid, rid) => 'ops#' + sid + '#' + rid;

export function createState({
  store,
  config,
  deploymentId,
  now = Date.now,
  sleep,
  random = randomUUID,
}) {
  const retry = (fn) => withRetries(fn, { sleep });
  // One token per logical transition, reused across retries, makes every write idempotent.
  const tx = (ops) => {
    const token = random();
    return retry(() => store.transact(ops, token));
  };
  const read = (key) => retry(() => store.get(key));
  // A conditional answer only when DynamoDB confirms a failed condition (on `index`, if given).
  // Cancellations for conflict or throttling are service errors: retried, then thrown.
  const conditionFailed = (e, index) =>
    e.code === 'TransactionCanceled' &&
    Array.isArray(e.reasons) &&
    (index === undefined
      ? e.reasons.includes('ConditionalCheckFailed')
      : e.reasons[index] === 'ConditionalCheckFailed');
  const ttl = (session) => Math.ceil((session.expiresAt + DAY_MS) / 1000);
  const live = () => [
    exists('pk'),
    eq('revoked', false),
    gt('expiresAt', now()),
    eq('deploymentId', deploymentId),
  ];
  const usable = (s) =>
    s && s.revoked === false && s.expiresAt > now() && s.deploymentId === deploymentId;
  // Older sessions and newly minted sessions start with read access to the sole fixture table.
  const canRead = () => [...live(), missing('tableReadWithdrawn')];

  return {
    deploymentId,
    async createSession({ scope, ttlMs }) {
      const token = randomBytes(32).toString('base64url');
      const id = tokenId(token);
      const t = now();
      const session = { scope, deploymentId, createdAt: t, expiresAt: t + ttlMs, revoked: false };
      await tx([
        {
          put: { key: sessionKey(id), item: { kind: 'session', ...session, ttl: ttl(session) } },
          condition: [missing('pk')],
        },
      ]);
      return { token, session: { id, ...session } };
    },

    // Returns the usable session or null. A storage failure throws; callers fail closed.
    async session(token) {
      if (!validToken(token)) return null;
      const id = tokenId(token);
      const item = await read(sessionKey(id));
      return usable(item) ? { ...item, id } : null;
    },

    async revoke(session) {
      await tx([
        {
          update: { key: sessionKey(session.id), update: { set: { revoked: true }, remove: ARM } },
          condition: [exists('pk')],
        },
      ]);
    },

    async withdrawTableRead(session) {
      try {
        await tx([
          {
            update: {
              key: sessionKey(session.id),
              update: { set: { tableReadWithdrawn: true } },
            },
            condition: live(),
          },
        ]);
        return true;
      } catch (e) {
        if (conditionFailed(e)) return false;
        throw e;
      }
    },

    async arm(session, { phase, grantMs, windowMs }) {
      const arm = {
        armId: random(),
        armPhase: phase,
        armGrantMs: grantMs,
        armUntil: now() + windowMs,
      };
      try {
        await tx([
          { update: { key: sessionKey(session.id), update: { set: arm } }, condition: live() },
        ]);
        return arm;
      } catch (e) {
        if (conditionFailed(e)) return null;
        throw e;
      }
    },

    // Clears only the arm that was observed, never a newer one.
    async disarm(session, armId) {
      if (!armId) return false;
      try {
        await tx([
          {
            update: { key: sessionKey(session.id), update: { remove: ARM } },
            condition: [exists('pk'), eq('revoked', false), eq('armId', armId)],
          },
        ]);
        return true;
      } catch (e) {
        if (conditionFailed(e)) return false;
        throw e;
      }
    },

    // Admits a first plan or a renewal for one execution. Outcomes: granted, denied (renewal of a
    // denied execution), blocked (pin or generation), closed (session no longer usable).
    async plan(session, requestId, version) {
      for (let attempt = 0; attempt < 4; attempt++) {
        const s =
          attempt === 0 ? session : { ...(await read(sessionKey(session.id))), id: session.id };
        if (!usable(s)) return { outcome: 'closed' };
        if (s.tableReadWithdrawn) return { outcome: 'blocked', reason: 'table_read' };
        const exec = await read(execKey(s.id, requestId));
        const grantId = random();
        const t = now();
        if (!exec) {
          const armed = s.armId && s.armUntil > t ? s : null;
          const binding = {
            version,
            scope: s.scope,
            mode: armed ? armed.armPhase : 'ordinary',
            generation: 1,
          };
          const expiresAt = t + (armed ? armed.armGrantMs : config.grantMs);
          try {
            await tx([
              {
                put: {
                  key: execKey(s.id, requestId),
                  item: { kind: 'execution', ...binding, ttl: ttl(s) },
                },
                condition: [missing('pk')],
              },
              armed
                ? {
                    update: { key: sessionKey(s.id), update: { remove: ARM } },
                    condition: [...canRead(), eq('armId', armed.armId), gt('armUntil', t)],
                  }
                : { check: { key: sessionKey(s.id) }, condition: canRead() },
              {
                put: {
                  key: grantKey(grantId),
                  item: {
                    kind: 'grant',
                    sessionId: s.id,
                    requestId,
                    ...binding,
                    expiresAt,
                    ttl: ttl(s),
                  },
                },
                condition: [missing('pk')],
              },
            ]);
            return { outcome: 'granted', ...binding, grantId, issuedAt: t, expiresAt };
          } catch (e) {
            if (conditionFailed(e)) continue; // re-read the session and execution
            throw e;
          }
        }
        if (exec.version !== version) return { outcome: 'blocked', reason: 'pin' };
        // A denied renewal is terminal; later renewals stay denied and record their generation.
        const generation = exec.generation + 1;
        if (generation > config.maxGenerations) return { outcome: 'blocked', reason: 'generation' };
        const binding = { version, scope: exec.scope, mode: exec.mode, generation };
        const denied = exec.mode === 'denied';
        const expiresAt = t + config.grantMs;
        try {
          await tx([
            {
              update: {
                key: execKey(s.id, requestId),
                update: { set: denied ? { generation, denied: true } : { generation } },
              },
              condition: [
                eq('generation', exec.generation),
                eq('version', version),
                eq('mode', exec.mode),
                eq('scope', exec.scope),
              ],
            },
            { check: { key: sessionKey(s.id) }, condition: canRead() },
            ...(denied
              ? []
              : [
                  {
                    put: {
                      key: grantKey(grantId),
                      item: {
                        kind: 'grant',
                        sessionId: s.id,
                        requestId,
                        ...binding,
                        expiresAt,
                        ttl: ttl(s),
                      },
                    },
                    condition: [missing('pk')],
                  },
                ]),
          ]);
          return denied
            ? { outcome: 'denied', ...binding }
            : { outcome: 'granted', ...binding, grantId, issuedAt: t, expiresAt };
        } catch (e) {
          if (conditionFailed(e)) continue; // re-read the session and execution
          throw e;
        }
      }
      throw Object.assign(new Error('contention'), { code: 'contention' });
    },

    grant: (grantId) => read(grantKey(grantId)),
    execution: (session, requestId) => read(execKey(session.id, requestId)),

    // Reserves the single permitted data range of an armed first grant. Idempotent for the holder.
    async reserveFirstRange(grantId, rangeKey) {
      try {
        await tx([
          {
            update: { key: grantKey(grantId), update: { set: { firstRange: rangeKey } } },
            condition: [exists('pk'), or(missing('firstRange'), eq('firstRange', rangeKey))],
          },
        ]);
        return true;
      } catch (e) {
        // Only a confirmed competing reservation answers false. Store failures and exhausted
        // conflicts propagate as service errors.
        if (conditionFailed(e, 0)) return false;
        throw e;
      }
    },

    async beginOp(session, requestId) {
      const opId = random().replaceAll('-', '').slice(0, 16);
      await tx([
        {
          put: {
            key: { pk: opsPk(session.id, requestId), sk: 'b#' + opId },
            item: { kind: 'op-start', startedAt: now(), ttl: ttl(session) },
          },
          condition: [missing('pk')],
        },
      ]);
      return opId;
    },

    // Records are ordered by an atomic per-execution completion counter, not by clocks. A
    // causally later request increments it after the earlier reply was sent, so its position is
    // strictly later even across function instances with skewed clocks.
    async finishOp(session, requestId, opId, record) {
      const pk = opsPk(session.id, requestId);
      const seq = await retry(() => store.increment({ pk, sk: 'seq' }, 'n'));
      await tx([
        {
          put: {
            key: { pk, sk: 'r#' + String(seq).padStart(12, '0') + '#' + opId },
            item: { kind: 'op', data: JSON.stringify(record), ttl: ttl(session) },
          },
          condition: [missing('pk')],
        },
      ]);
    },

    // Ordered records for these executions in this session, with what could not be accounted for.
    async evidence(session, requestIds) {
      const started = new Set();
      const finished = [];
      for (const requestId of requestIds)
        for (const item of await retry(() => store.query(opsPk(session.id, requestId))))
          if (item.sk === 'seq') continue;
          else if (item.sk.startsWith('b#')) started.add(item.sk.slice(2));
          else
            finished.push({
              sk: item.sk,
              opId: item.sk.split('#').pop(),
              ...JSON.parse(item.data),
            });
      finished.sort((a, b) => (a.sk < b.sk ? -1 : a.sk > b.sk ? 1 : 0));
      const done = new Set(finished.map((r) => r.opId));
      const operations = finished.map(({ sk: _sk, opId: _op, ...record }) => record);
      const storage = operations.flatMap((o) => o.storageRequests ?? []);
      return {
        operations,
        completeness: {
          started: started.size,
          recorded: finished.length,
          unknownOutcome: [...started].filter((id) => !done.has(id)).length,
          failed: operations.filter((o) => o.failed).length,
          storageUnknown: storage.filter((r) => r.status === null).length,
        },
      };
    },
  };
}
