// The original COUNT fixture has one part and one manifest page per stage.
import { sha256Hex } from "./gate.js";
import { executionJournal, executionUnknown } from "./execution-probe.mjs";

export const exchangeEnabled = env =>
  env.COUNT_EXECUTION_PROBE === "1" && env.COUNT_JOINED_DISPATCH === "1" && env.COUNT_JOINED_EXCHANGE === "1";
export const fields = (value, names) => value && Object.keys(value).sort().join() === names;
export const hex = body => Array.from(body, b => b.toString(16).padStart(2, "0")).join("");
export const bytes = value => Uint8Array.from(value.match(/../g), b => Number.parseInt(b, 16));
const decoder = new TextDecoder("utf-8", { fatal: true });
export const parse = value => JSON.parse(decoder.decode(bytes(value)));
// Compare objects structurally: Serde and the authority need not insert fields in the same order.
export function same(a, b) {
  if (a === b) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object" || Array.isArray(a) !== Array.isArray(b)) return false;
  return Object.keys(a).length === Object.keys(b).length &&
    Object.keys(a).every(key => Object.hasOwn(b, key) && same(a[key], b[key]));
}

export const reject = reason => ({ status: "rejected", reason });
export const strongETag = /^[0-9a-f]{32}$/;
export const stopKey = "_ops/stop.json";
const digest = /^[0-9a-f]{64}$/;
const stopped = { status: "stopped" };
const readCap = 16_932;

export function initializeExchange(sql) {
  sql.exec(`CREATE TABLE IF NOT EXISTS joined_exchange (
    id INTEGER PRIMARY KEY CHECK (id = 1), native_task TEXT, native_grant TEXT
  )`);
  sql.exec(`CREATE TABLE IF NOT EXISTS joined_table_reads (
    key TEXT PRIMARY KEY, requested INTEGER NOT NULL, returned INTEGER, sha256 TEXT,
    state TEXT NOT NULL
  )`);
  sql.exec(`CREATE TABLE IF NOT EXISTS joined_exchange_reads (
    seq INTEGER PRIMARY KEY, key TEXT NOT NULL, role TEXT NOT NULL, operation_id TEXT,
    requested INTEGER, returned INTEGER, state TEXT NOT NULL
  )`);
}

export function exchangeJournal(sql) {
  return sql.exec("SELECT * FROM joined_exchange WHERE id = 1").toArray()[0] ?? null;
}

export function tableJournal(sql) {
  return sql.exec("SELECT * FROM joined_table_reads ORDER BY rowid").toArray();
}

export function exchangeReadJournal(sql) {
  return sql.exec("SELECT * FROM joined_exchange_reads ORDER BY seq").toArray();
}

export async function tableRead(ctx, env, allocation, event, allowed) {
  const sql = ctx.storage.sql;
  const binding = sql.exec("SELECT allocation FROM joined_dispatch WHERE id = 1").toArray()[0];
  const claim = executionJournal(sql)[8];
  if (!binding?.allocation || binding.allocation !== allocation || claim?.state !== "settled" ||
      !await allowed.check() || !allowed.current()) return false;
  const fixture = JSON.parse(env.COUNT_JOINED_TABLE_READS);
  const index = fixture.findIndex(item => item.key === event.key);
  if (fixture.length !== 2 || fixture[0].requested !== 16_384 || fixture[1].requested !== 548 ||
      index < 0 || fixture[index].requested !== event.requested || !digest.test(fixture[index].sha256)) return false;
  const rows = tableJournal(sql);
  const row = rows[index];
  if (event.status === "issued") {
    if (rows.length !== index || rows.some(read => read.state !== "complete") ||
        rows.reduce((sum, read) => sum + read.requested, event.requested) > readCap) return false;
    sql.exec("INSERT INTO joined_table_reads (key, requested, state) VALUES (?, ?, 'issued')",
      event.key, event.requested);
  } else {
    if (row?.state !== "issued" || !["complete", "failed", "cancelled"].includes(event.status)) return false;
    const complete = event.status === "complete" && event.returned === fixture[index].bytes &&
      event.sha256 === fixture[index].sha256;
    sql.exec("UPDATE joined_table_reads SET returned = ?, sha256 = ?, state = ? WHERE key = ?",
      event.returned, event.sha256 ?? null, complete ? "complete" : "failed", event.key);
    if (!complete) {
      await ctx.storage.sync();
      return false;
    }
  }
  await ctx.storage.sync();
  return allowed.current();
}

const control = (id, path) => `x/${id}/_control/${id}/${path}`;
export const sealKey = (id, stage) => control(id, `${stage}/_seal.json`);
const bucketFor = (env, scope, key) =>
  key.startsWith(scope.prefix + control(scope.execution, "")) ? env.CONTROL : env.OUTPUT;

function stageContext(scope, rows, stage) {
  const leaf = stage === "partial";
  const plan = parse(rows[leaf ? 1 : 4].body_hex);
  const fence = rows[leaf ? 7 : 14];
  const identity = {
    execution_id: scope.execution, plan_digest: plan.plan_digest, stage_id: stage,
    task_id: plan.tasks[0].task_id, fence: 1, invocation_id: "f1-i1",
  };
  const base = `${scope.prefix}x/${scope.execution}/${scope.execution}/${stage}/${identity.task_id}/00000000000000000001/f1-i1/`;
  return {
    leaf, plan, fence, identity, first: leaf ? 9 : 15,
    part: base + "0000000000/00000000000000000000." + (leaf ? "aggstate" : "parquet"),
    page: base + "_manifest/0000000000.json",
    receipt: base + "_receipt.json",
  };
}

async function objectRef(row) {
  return { key: row.key, bytes: row.body_hex.length / 2, checksum: { algorithm: "sha256", value: await sha256Hex(bytes(row.body_hex)) } };
}

export async function observe(bucket, row) {
  const object = await bucket.get(row.key);
  if (!object) return null;
  if (object.size !== row.body_hex.length / 2 || object.etag !== row.etag ||
      object.customMetadata?.operation !== row.operation_id) {
    await object.body?.cancel();
    return null;
  }
  return hex(new Uint8Array(await object.arrayBuffer())) === row.body_hex ? object : null;
}

export async function exactSnapshot(env, scope, rows) {
  return (await Promise.all([...new Map(rows.map(row => [row.key, row])).values()]
    .map(row => observe(bucketFor(env, scope, row.key), row)))).every(Boolean);
}

const common = ({ plan }) => ({ contract_version: 3, execution_id: plan.execution_id, plan_digest: plan.plan_digest });
const layout = ({ plan }) => ({
  output: plan.output, schema_fingerprint: plan.schema_fingerprint, partitioning: plan.partitioning,
});

export async function exchangePut(ctx, env, scope, grant, allowed, stage, key, body, submit) {
  const rows = executionJournal(ctx.storage.sql);
  if (rows.length < (stage === "partial" ? 9 : 15) ||
      rows.some(row => row.state !== "settled" || row.identity !== grant.identity) ||
      !(body instanceof Uint8Array) || body.byteLength === 0) return reject("exchange_scope");
  const c = stageContext(scope, rows, stage);
  const step = rows.length - c.first;
  if (Date.now() >= parse(c.fence.body_hex).lease_expires_at_ms ||
      key !== [c.part, c.page, c.receipt][step] ||
      body.byteLength > (step === 0 ? c.plan.limits.max_bytes : 4096)) return reject("exchange_key_or_size");
  if (c.leaf ? tableJournal(ctx.storage.sql).filter(row => row.state === "complete").length !== 2
    : !exchangeJournal(ctx.storage.sql)?.native_task) return reject("exchange_attempt");
  const bodyHex = hex(body);
  const totals = part => ({ parts: 1, rows: 1, bytes: part.body_hex.length / 2, pages: 1 });
  let valid;
  if (step === 0) {
    if (c.leaf) {
      const lines = decoder.decode(body).split("\n");
      const group = JSON.parse(lines[1]);
      const count = group?.states?.[0]?.Count;
      valid = lines.length === 4 && lines[3] === "" && Number.isSafeInteger(count) && count >= 0 &&
        same(group, { keys: [], states: [{ Count: count }] }) &&
        same(JSON.parse(lines[0]), { codec: "axon-agg-state-v1", schema_fingerprint: c.plan.schema_fingerprint,
          partition: 0, num_partitions: 1 }) && same(JSON.parse(lines[2]), { groups: 1 });
    } else {
      const parquet = "50415231";
      valid = body.byteLength > 12 && bodyHex.startsWith(parquet) && bodyHex.endsWith(parquet);
    }
  } else if (step === 1) {
    const part = await objectRef(rows[c.first]);
    valid = same(parse(bodyHex), { contract_version: 3, identity: c.identity, page: 0, next: null,
      entries: [{ key: part.key, partition: 0, partition_values: null, sequence: 0,
        codec: c.leaf ? "AggStateV1" : "Parquet", rows: 1, bytes: part.bytes, checksum: part.checksum }] });
  } else {
    valid = same(parse(bodyHex), { contract_version: 3, identity: c.identity, ...layout(c),
      output_partition: c.leaf ? null : 0, totals: totals(rows[c.first]), first_page: await objectRef(rows[c.first + 1]) });
  }
  if (!valid || !await allowed.check() || !await exactSnapshot(env, scope, rows)) return reject("exchange_document");
  return submit(ctx, env, grant, allowed, rows, env.OUTPUT, key, "create", "*", bodyHex);
}

export async function exchangeTransition(scope, rows, doc) {
  const c = stageContext(scope, rows, rows.length <= 13 ? "partial" : "final");
  const fenceKey = control(scope.execution, `${c.plan.stage_id}/${c.identity.task_id}/_fence.json`);
  if (rows.length === 14) {
    const previous = rows[6];
    return { key: fenceKey, previous, valid: typeof doc?.grant_id === "string" &&
      /^[a-zA-Z0-9:_-]{1,128}$/.test(doc.grant_id) && Number.isSafeInteger(doc.lease_expires_at_ms) &&
      doc.lease_expires_at_ms > Date.now() && doc.lease_expires_at_ms <= Date.now() + 120_000 &&
      same(doc, { ...parse(previous.body_hex), fence: 1, grant_id: doc.grant_id,
        lease_expires_at_ms: doc.lease_expires_at_ms, max_lease_expires_at_ms: doc.lease_expires_at_ms }) };
  }
  if (rows.length === 12 || rows.length === 18) {
    const receipt = rows[c.first + 2];
    const winner = { task_id: c.identity.task_id, fence: 1, invocation_id: "f1-i1",
      receipt: { receipt: await objectRef(receipt), totals: parse(receipt.body_hex).totals } };
    return { key: fenceKey, previous: c.fence, valid: Date.now() < parse(c.fence.body_hex).lease_expires_at_ms &&
      same(doc, { ...parse(c.fence.body_hex), winner }) };
  }
  if (rows.length === 13 || rows.length === 19) {
    const { winner } = parse(rows.at(-1).body_hex);
    const { parts, rows: rowCount, bytes } = winner.receipt.totals;
    return { key: sealKey(scope.execution, c.plan.stage_id),
      valid: same(doc, { ...common(c), stage_id: c.plan.stage_id, output_root: c.plan.output_root,
        ...layout(c), winners: [winner], totals: { tasks: 1, parts, rows: rowCount, bytes } }) };
  }
  if (rows.length === 20) {
    const previous = rows[5];
    const running = parse(previous.body_hex);
    const at = doc?.state?.Published?.at_ms;
    return { key: control(scope.execution, "_execution.json"), previous,
      valid: Number.isSafeInteger(at) && at > 0 && at < running.deadline_at_ms && at <= Date.now() &&
        same(doc, { ...running, state: { Published: { stage_id: "final", seal: await objectRef(rows[19]), at_ms: at } } }) };
  }
  return {};
}

export async function authorizeNative(ctx, env, scope, grant, allowed, body) {
  const sql = ctx.storage.sql;
  const rows = executionJournal(sql);
  if (rows.length !== 15 || rows.some(row => row.state !== "settled" || row.identity !== grant.identity) ||
      !(body instanceof Uint8Array) || body.byteLength > 8192 || exchangeJournal(sql)?.native_task ||
      !await allowed.check()) return false;
  const c = stageContext(scope, rows, "final");
  const p = stageContext(scope, rows, "partial");
  const task = JSON.parse(decoder.decode(body));
  const run = task?.task?.RunPartition;
  const operation = run?.operator?.FinalAggregate;
  const { deadline_at_ms } = JSON.parse(grant.identity);
  if (!fields(task, "contract_version,deadline_at_ms,identity,task") ||
      task.contract_version !== 3 || task.deadline_at_ms !== deadline_at_ms || !same(task.identity, c.identity) ||
      Date.now() >= parse(c.fence.body_hex).lease_expires_at_ms ||
      !fields(task.task, "RunPartition") || !fields(run, "inputs,operator,output_partition,sink") ||
      !fields(run.operator, "FinalAggregate") || !fields(operation, "limits,partition,spec") || operation.partition !== 0 ||
      await sha256Hex(new TextEncoder().encode(JSON.stringify({ codec: "axon-agg-state-v1", spec: operation.spec }))) !== p.plan.schema_fingerprint ||
      !same(operation.limits, { max_groups: 1, max_distinct_values: 1, max_part_bytes: 65536, max_buffered_bytes: 16777216 }) ||
      !same(run.inputs, [{ port: 0, input_root: p.plan.output_root, stage_id: "partial", partition: 0,
        schema_fingerprint: p.plan.schema_fingerprint, seal: await objectRef(rows[13]) }]) ||
      run.output_partition !== 0 || !fields(run.sink, "limits,output,output_root,part_target_bytes,partitioning,schema_fingerprint") ||
      !same(run.sink, { ...layout(c), output_root: c.plan.output_root, limits: c.plan.limits,
        part_target_bytes: run.sink.part_target_bytes }) ||
      !Number.isSafeInteger(run.sink.part_target_bytes) || run.sink.part_target_bytes <= 0 ||
      !await exactSnapshot(env, scope, rows) || !await allowed.check()) return false;
  const hash = await sha256Hex(body);
  if (!allowed.current()) return false;
  const changed = sql.exec("UPDATE joined_exchange SET native_task = ?, native_grant = ? WHERE id = 1 AND native_task IS NULL RETURNING id",
    hash, c.fence.operation_id).toArray().length === 1;
  await ctx.storage.sync();
  return changed && allowed.current();
}

export async function exchangeGet(ctx, env, scope, grant, allowed, wire, role) {
  const sql = ctx.storage.sql;
  const rows = executionJournal(sql);
  if (!fields(wire.args, "key") || typeof wire.args.key !== "string" ||
      rows.some(row => row.identity !== grant.identity || row.state !== "settled")) return executionUnknown;
  const key = scope.prefix + wire.args.key;
  if (role === "native") {
    if (rows.length < 15 || rows.length > 18 || exchangeJournal(sql)?.native_grant !== rows[14].operation_id ||
        Date.now() >= parse(rows[14].body_hex).lease_expires_at_ms) return reject("native_grant");
    if (wire.args.key === stopKey) return allowed.readStop();
    if (![9, 10, 11, 13].some(index => rows[index].key === key)) return reject("native_read_scope");
  }
  if (!await allowed.check()) return executionUnknown;
  const row = rows.findLast(item => item.key === key && !item.key.includes("/_ops/count-read-v1/"));
  const absentSeal = role === "coordinator" &&
    ["partial", "final"].some(stage => wire.args.key === sealKey(scope.execution, stage));
  if (!row && !absentSeal) return reject("execution_read_scope");
  const requested = row ? row.body_hex.length / 2 : null;
  if (!allowed.current()) return executionUnknown;
  const { seq } = sql.exec(`INSERT INTO joined_exchange_reads (key, role, operation_id, requested, state)
    VALUES (?, ?, ?, ?, 'issued') RETURNING seq`, key, role, row?.operation_id ?? null, requested).one();
  await ctx.storage.sync();
  if (!allowed.current()) return executionUnknown;
  const matches = row ? await observe(bucketFor(env, scope, key), row) : await env.CONTROL.head(key) === null;
  if (!matches || !allowed.current()) return executionUnknown;
  sql.exec("UPDATE joined_exchange_reads SET returned = ?, state = 'complete' WHERE seq = ?", requested, seq);
  await ctx.storage.sync();
  if (!allowed.current()) return executionUnknown;
  return row ? { status: "ok", etag: row.etag, size: requested, body: row.body_hex } : { status: "absent" };
}

export async function exchangeComplete(ctx, env, scope, grant, allowed) {
  const rows = executionJournal(ctx.storage.sql);
  return rows.length === 21 && rows.every(row => row.identity === grant.identity && row.state === "settled") &&
    Boolean(parse(rows[20].body_hex).state.Published) && await allowed.check() &&
    await exactSnapshot(env, scope, rows) && allowed.current();
}
