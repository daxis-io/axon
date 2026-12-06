// Conditional DynamoDB writes described once and used two ways: compiled to DynamoDB expressions
// for the deployed broker, and evaluated by an in-memory store for deterministic invariant tests.
//
// Conditions are lists of clauses (ANDed). Updates set, increment or remove top-level attributes.
// Every conditional write goes through TransactWriteItems with a ClientRequestToken, so a retry
// after an ambiguous failure (sent, outcome unknown) cannot apply twice or report a false conflict.
import { createHash } from 'node:crypto';

export const exists = (a) => ({ op: 'exists', a });
export const missing = (a) => ({ op: 'missing', a });
export const eq = (a, v) => ({ op: 'eq', a, v });
export const gt = (a, v) => ({ op: 'gt', a, v });
export const or = (...cs) => ({ op: 'or', cs });

export class StoreError extends Error {
  constructor(code, { retryable = false, ambiguous = false, reasons } = {}) {
    super(code);
    this.code = code;
    this.retryable = retryable;
    this.ambiguous = ambiguous;
    if (reasons) this.reasons = reasons;
  }
}

const marshal = (v) => {
  if (typeof v === 'string') return { S: v };
  if (typeof v === 'number') return { N: String(v) };
  if (typeof v === 'boolean') return { BOOL: v };
  if (v === null) return { NULL: true };
  throw new TypeError('unsupported attribute value');
};
const unmarshal = (v) =>
  'S' in v ? v.S : 'N' in v ? Number(v.N) : 'BOOL' in v ? v.BOOL : 'NULL' in v ? null : undefined;
export const marshalItem = (item) =>
  Object.fromEntries(Object.entries(item).map(([k, v]) => [k, marshal(v)]));
export const unmarshalItem = (item) =>
  item && Object.fromEntries(Object.entries(item).map(([k, v]) => [k, unmarshal(v)]));

export function compile({ condition = [], update }) {
  const names = {};
  const values = {};
  const name = (a) => {
    const key = '#a' + Object.keys(names).length;
    names[key] = a;
    return key;
  };
  const value = (v) => {
    const key = ':v' + Object.keys(values).length;
    values[key] = marshal(v);
    return key;
  };
  const clause = (c) => {
    switch (c.op) {
      case 'exists':
        return `attribute_exists(${name(c.a)})`;
      case 'missing':
        return `attribute_not_exists(${name(c.a)})`;
      case 'eq':
        return `${name(c.a)} = ${value(c.v)}`;
      case 'gt':
        return `${name(c.a)} > ${value(c.v)}`;
      case 'or':
        return '(' + c.cs.map(clause).join(' OR ') + ')';
      default:
        throw new TypeError('unknown clause');
    }
  };
  const out = {};
  if (condition.length) out.ConditionExpression = condition.map(clause).join(' AND ');
  if (update) {
    const parts = [];
    const set = [
      ...Object.entries(update.set ?? {}).map(([a, v]) => `${name(a)} = ${value(v)}`),
      ...Object.entries(update.inc ?? {}).map(([a, n]) => {
        const k = name(a);
        return `${k} = if_not_exists(${k}, ${value(0)}) + ${value(n)}`;
      }),
    ];
    if (set.length) parts.push('SET ' + set.join(', '));
    if (update.remove?.length) parts.push('REMOVE ' + update.remove.map(name).join(', '));
    out.UpdateExpression = parts.join(' ');
  }
  if (Object.keys(names).length) out.ExpressionAttributeNames = names;
  if (Object.keys(values).length) out.ExpressionAttributeValues = values;
  return out;
}

export function holds(item, condition = []) {
  const clause = (c) => {
    switch (c.op) {
      case 'exists':
        return item != null && c.a in item;
      case 'missing':
        return item == null || !(c.a in item);
      case 'eq':
        return item != null && item[c.a] === c.v;
      case 'gt':
        return item != null && typeof item[c.a] === 'number' && item[c.a] > c.v;
      case 'or':
        return c.cs.some(clause);
      default:
        throw new TypeError('unknown clause');
    }
  };
  return condition.every(clause);
}

export function applyUpdate(item, key, update) {
  const next = { ...(item ?? key) };
  for (const [a, v] of Object.entries(update.set ?? {})) next[a] = v;
  for (const [a, n] of Object.entries(update.inc ?? {})) next[a] = (next[a] ?? 0) + n;
  for (const a of update.remove ?? []) delete next[a];
  return next;
}

const RETRYABLE = new Set([
  'ThrottlingException',
  'ProvisionedThroughputExceededException',
  'RequestLimitExceeded',
  'InternalServerError',
  'ServiceUnavailable',
  'TransactionConflictException',
  'TransactionInProgressException',
]);

// Bounded retries for transient failures only. A conditional failure is an answer, not an error.
export async function withRetries(fn, { attempts = 3, sleep, baseMs = 40 }) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn(attempt);
    } catch (error) {
      if (!error.retryable || attempt >= attempts) throw error;
      await sleep(baseMs * 2 ** (attempt - 1));
    }
  }
}

// The deployed store: DynamoDB JSON API calls through the signed client in aws.mjs.
export function dynamoStore({ call, table }) {
  async function send(operation, payload) {
    let response;
    try {
      response = await call(operation, payload);
    } catch {
      // Sent or not, the outcome is unknown. Only token-idempotent or read calls are retried.
      throw new StoreError('network', { retryable: true, ambiguous: true });
    }
    if (response.ok) return response.body;
    const type = String(response.body?.__type ?? '')
      .split('#')
      .pop();
    if (type === 'ConditionalCheckFailedException') throw new StoreError('ConditionalCheckFailed');
    if (type === 'TransactionCanceledException') {
      const reasons = (response.body.CancellationReasons ?? []).map((r) => r.Code ?? 'None');
      const retryable = reasons.some((r) => RETRYABLE.has(r) || r === 'TransactionConflict');
      throw new StoreError('TransactionCanceled', { reasons, retryable });
    }
    throw new StoreError(type || 'http_' + response.status, {
      retryable: response.status >= 500 || RETRYABLE.has(type),
    });
  }
  return {
    async get(key) {
      const body = await send('GetItem', {
        TableName: table,
        Key: marshalItem(key),
        ConsistentRead: true,
      });
      return body.Item ? unmarshalItem(body.Item) : null;
    },
    async query(pk) {
      const items = [];
      let start;
      do {
        const body = await send('Query', {
          TableName: table,
          KeyConditionExpression: 'pk = :pk',
          ExpressionAttributeValues: { ':pk': { S: pk } },
          ConsistentRead: true,
          ...(start && { ExclusiveStartKey: start }),
        });
        items.push(...(body.Items ?? []).map(unmarshalItem));
        start = body.LastEvaluatedKey;
      } while (start);
      return items.sort((a, b) => (a.sk < b.sk ? -1 : a.sk > b.sk ? 1 : 0));
    },
    // Atomic counter. A retry after an ambiguous failure may skip a value; it never repeats one.
    async increment(key, attribute) {
      const c = compile({ update: { inc: { [attribute]: 1 } } });
      const body = await send('UpdateItem', {
        TableName: table,
        Key: marshalItem(key),
        ...c,
        ReturnValues: 'UPDATED_NEW',
      });
      return unmarshalItem(body.Attributes)[attribute];
    },
    // ops: [{ put: { key, item } | update: { key, update } | check: { key }, condition }]
    async transact(ops, token) {
      const items = ops.map(({ put, update, check, condition }) => {
        const c = compile({ condition, update: update?.update });
        if (put)
          return {
            Put: { TableName: table, Item: marshalItem({ ...put.key, ...put.item }), ...c },
          };
        if (update) return { Update: { TableName: table, Key: marshalItem(update.key), ...c } };
        return { ConditionCheck: { TableName: table, Key: marshalItem(check.key), ...c } };
      });
      await send('TransactWriteItems', { TransactItems: items, ClientRequestToken: token });
    },
  };
}

// Deterministic in-memory store with DynamoDB's transaction semantics and fault injection.
// `faults` is consulted before (and optionally after) every call:
//   faults(call) -> undefined | 'retryable' (fails unsent) | 'conflict' (transaction conflict,
//   unsent) | 'ambiguous' (applies, then fails)
export function memoryStore({ faults = () => undefined, hooks = {} } = {}) {
  const items = new Map();
  const tokens = new Map();
  const id = (key) => key.pk + '\u0000' + key.sk;
  const calls = [];
  async function enter(kind, detail) {
    calls.push({ kind, ...detail });
    await Promise.resolve();
    if (hooks.before) await hooks.before(kind, detail);
    const fault = faults({ kind, ...detail, n: calls.length });
    if (fault === 'retryable') throw new StoreError('ThrottlingException', { retryable: true });
    if (fault === 'conflict')
      throw new StoreError('TransactionCanceled', {
        reasons: (detail.ops ?? [null]).map(() => 'TransactionConflict'),
        retryable: true,
      });
    return fault;
  }
  return {
    items,
    calls,
    async get(key) {
      await enter('get', { key });
      const v = items.get(id(key));
      return v ? structuredClone(v) : null;
    },
    async query(pk) {
      await enter('query', { pk });
      return [...items.values()]
        .filter((v) => v.pk === pk)
        .map((v) => structuredClone(v))
        .sort((a, b) => (a.sk < b.sk ? -1 : a.sk > b.sk ? 1 : 0));
    },
    async increment(key, attribute) {
      const fault = await enter('increment', { key, attribute });
      const next = applyUpdate(items.get(id(key)) ?? null, key, { inc: { [attribute]: 1 } });
      items.set(id(key), next);
      if (fault === 'ambiguous')
        throw new StoreError('network', { retryable: true, ambiguous: true });
      return next[attribute];
    },
    async transact(ops, token) {
      const fault = await enter('transact', { ops, token });
      const fingerprint = createHash('sha256').update(JSON.stringify(ops)).digest('hex');
      if (tokens.has(token)) {
        if (tokens.get(token) !== fingerprint) throw new StoreError('IdempotentParameterMismatch');
        if (fault === 'ambiguous')
          throw new StoreError('network', { retryable: true, ambiguous: true });
        return;
      }
      const reasons = ops.map(({ put, update, check, condition }) =>
        holds(items.get(id((put ?? update ?? check).key)) ?? null, condition)
          ? 'None'
          : 'ConditionalCheckFailed',
      );
      if (reasons.some((r) => r !== 'None'))
        throw new StoreError('TransactionCanceled', { reasons });
      for (const { put, update } of ops) {
        if (put) items.set(id(put.key), structuredClone({ ...put.key, ...put.item }));
        if (update)
          items.set(
            id(update.key),
            applyUpdate(items.get(id(update.key)) ?? null, update.key, update.update),
          );
      }
      tokens.set(token, fingerprint);
      if (fault === 'ambiguous')
        throw new StoreError('network', { retryable: true, ambiguous: true });
    },
  };
}
