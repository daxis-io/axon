// Broker state. Sessions are stored by SHA-256 of the bearer token, never by the token itself.
// Every item expires through DynamoDB TTL one day after the owning session.
import { createHash, randomBytes } from 'node:crypto';

const DAY_MS = 86_400_000;
export const tokenId = (token) => createHash('sha256').update(token).digest('hex');
export const validToken = (token) => typeof token === 'string' && /^[\w-]{43}$/.test(token);
export const validRequestId = (id) => typeof id === 'string' && /^[\w.:-]{1,128}$/.test(id);
export const validGrantId = (id) => typeof id === 'string' && /^[0-9a-f-]{36}$/.test(id);

let sequence = 0;
// Records sort by time, then by a per-instance counter. Causally ordered requests are milliseconds apart.
const recordKey = (atMs) =>
  String(atMs).padStart(15, '0') +
  '#' +
  String(sequence++ % 1e6).padStart(6, '0') +
  randomBytes(3).toString('hex');

function core(store, now) {
  const ttl = (session) => Math.ceil((session.expiresAtEpochMs + DAY_MS) / 1000);
  return {
    async createSession({ scope, ttlMs }) {
      const token = randomBytes(32).toString('base64url');
      const session = {
        id: tokenId(token),
        scope,
        armed: null,
        armedGrantMs: null,
        revoked: false,
        createdAtEpochMs: now(),
        expiresAtEpochMs: now() + ttlMs,
      };
      await store.put('session#' + session.id, '-', session, ttl(session), true);
      return { token, session };
    },
    async session(token) {
      if (!validToken(token)) return null;
      const session = await store.get('session#' + tokenId(token), '-');
      if (!session || session.revoked || session.expiresAtEpochMs <= now()) return null;
      return session;
    },
    async saveSession(session) {
      await store.put('session#' + session.id, '-', session, ttl(session));
    },
    getExecution: (session, requestId) => store.get('exec#' + session.id, requestId),
    putExecution: (session, requestId, execution) =>
      store.put('exec#' + session.id, requestId, execution, ttl(session)),
    getGrant: (grantId) => store.get('grant#' + grantId, '-'),
    putGrant: (session, grantId, grant) => store.put('grant#' + grantId, '-', grant, ttl(session)),
    appendRecord: (session, record) =>
      store.put(
        'rec#' + session.id + '#' + record.requestId,
        recordKey(record.atMs),
        record,
        ttl(session),
      ),
    async records(session, requestId) {
      return (await store.query('rec#' + session.id + '#' + requestId)).map(([sk, value]) => ({
        sk,
        value,
      }));
    },
  };
}

export function dynamoState({ dynamodb, table, now = Date.now }) {
  const key = (pk, sk) => ({ pk: { S: pk }, sk: { S: sk } });
  const store = {
    async get(pk, sk) {
      const result = await dynamodb('GetItem', {
        TableName: table,
        Key: key(pk, sk),
        ConsistentRead: true,
      });
      return result.Item ? JSON.parse(result.Item.data.S) : null;
    },
    async put(pk, sk, value, ttl, mustBeNew = false) {
      await dynamodb('PutItem', {
        TableName: table,
        Item: { ...key(pk, sk), data: { S: JSON.stringify(value) }, ttl: { N: String(ttl) } },
        ...(mustBeNew && { ConditionExpression: 'attribute_not_exists(pk)' }),
      });
    },
    async query(pk) {
      const items = [];
      let start;
      do {
        const result = await dynamodb('Query', {
          TableName: table,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': { S: pk } },
          ConsistentRead: true,
          ...(start && { ExclusiveStartKey: start }),
        });
        for (const item of result.Items ?? []) items.push([item.sk.S, JSON.parse(item.data.S)]);
        start = result.LastEvaluatedKey;
      } while (start);
      return items;
    },
  };
  return core(store, now);
}

export function memoryState({ now = Date.now } = {}) {
  const items = new Map();
  const id = (pk, sk) => pk + '\u0000' + sk;
  const store = {
    async get(pk, sk) {
      const value = items.get(id(pk, sk));
      return value ? structuredClone(value) : null;
    },
    async put(pk, sk, value, _ttl, mustBeNew) {
      if (mustBeNew && items.has(id(pk, sk))) throw new Error('conditional');
      items.set(id(pk, sk), structuredClone(value));
    },
    async query(pk) {
      return [...items.entries()]
        .filter(([k]) => k.startsWith(pk + '\u0000'))
        .map(([k, v]) => [k.slice(pk.length + 1), structuredClone(v)])
        .sort(([a], [b]) => (a < b ? -1 : 1));
    },
  };
  return { ...core(store, now), items };
}
