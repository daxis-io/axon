// Qualification authority for the two COUNT stages and one leaf attempt.
import { executionJournal, executionUnknown } from "./execution-probe.mjs";
import { reservationKey, sha256Hex, WRITE_REFUSED } from "./gate.js";

import { exactSnapshot, exchangeEnabled, exchangeGet, exchangePut, exchangeTransition } from "./joined-exchange.mjs";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const hex = bytes => Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("");
const bytes = value => Uint8Array.from(value.match(/../g), b => Number.parseInt(b, 16));
const parse = value => JSON.parse(decoder.decode(bytes(value)));
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const fields = (value, names) => value && Object.keys(value).sort().join() === names;
const digest = /^[0-9a-f]{64}$/;
const strongETag = /^[0-9a-f]{32}$/;
const reject = reason => ({ status: "rejected", reason });
const stopped = { status: "stopped" };
const exchangeCap = 65_536;
const outputCap = 4096;
const controlCap = 4096;

export function dispatchJournal(sql) {
  return sql.exec("SELECT * FROM joined_dispatch WHERE id = 1").toArray()[0] ?? null;
}

async function observe(bucket, row) {
  const object = await bucket.get(row.key);
  return object?.size === row.body_hex.length / 2 && object.etag === row.etag &&
    object.customMetadata?.operation === row.operation_id &&
    hex(new Uint8Array(await object.arrayBuffer())) === row.body_hex ? object : null;
}

export async function dispatchOperation(grant, seq, key, op, condition, body) {
  return sha256Hex(encoder.encode(JSON.stringify([
    "count-joined-dispatch-v1", grant.identity, grant.nonce, seq, key, op, condition, await sha256Hex(body),
  ])));
}

export async function submit(ctx, env, grant, allowed, rows, bucket, key, op, condition, bodyHex) {
  const sql = ctx.storage.sql;
  const seq = rows.length + 1;
  const body = bytes(bodyHex);
  const operation = await dispatchOperation(grant, seq, key, op, condition, body);
  if (!await allowed.check() || !allowed.current()) return stopped;
  if (executionJournal(sql).length !== rows.length) return reject("execution_operation_exists");
  sql.exec(`INSERT INTO execution_effects
    (seq, identity, key, op, condition, operation_id, body_hex, state)
    VALUES (?, ?, ?, ?, ?, ?, ?, 'prepared')`, seq, grant.identity, key, op, condition, operation, bodyHex);
  await ctx.storage.sync();

  const fault = env.COUNT_QUALIFICATION_FAULT;
  if (seq === 2 && fault === "hold-stage-before-put") {
    await (await env.HOLD.fetch("http://hold/stage-before-put")).arrayBuffer();
  }
  if (seq === 9 && fault === "hold-claim-before-put") {
    await (await env.HOLD.fetch("http://hold/claim-before-put")).arrayBuffer();
  }
  sql.exec("UPDATE execution_effects SET state = 'dispatched' WHERE seq = ?", seq);
  await ctx.storage.sync();
  if (!await allowed.check() || !allowed.current()) {
    sql.exec("UPDATE execution_effects SET state = 'refused' WHERE seq = ?", seq);
    await ctx.storage.sync();
    return stopped;
  }
  sql.exec("UPDATE execution_effects SET bucket_attempted = 1 WHERE seq = ?", seq);
  if (exchangeEnabled(env)) await ctx.storage.sync();
  if (!allowed.current()) {
    sql.exec("UPDATE execution_effects SET state = 'refused', bucket_attempted = 0 WHERE seq = ?", seq);
    await ctx.storage.sync();
    return stopped;
  }
  const landed = await bucket.put(key, body, {
    onlyIf: op === "create" ? { etagDoesNotMatch: "*" } : { etagMatches: condition },
    customMetadata: { operation },
  });
  if (landed === null) {
    sql.exec("UPDATE execution_effects SET state = 'conflict' WHERE seq = ?", seq);
    await ctx.storage.sync();
    return { status: op === "create" ? "conflict" : "stale" };
  }
  const recoverablePart = seq === 16 && allowed.recoverable;
  if (recoverablePart || allowed.fencing) {
    if (!strongETag.test(landed.etag)) return executionUnknown;
    sql.exec("UPDATE execution_effects SET etag = ? WHERE seq = ?", landed.etag, seq);
    await ctx.storage.sync();
    if (recoverablePart && fault === "hold-native-part-ack") {
      await (await env.HOLD.fetch("http://hold/native-part-ack")).arrayBuffer();
      return executionUnknown;
    }
    if (seq === 20 && fault === "lose-stop-fence-ack") return executionUnknown;
  }
  if (seq === 10 && exchangeEnabled(env) && fault === "hold-exchange-ack") {
    await (await env.HOLD.fetch("http://hold/exchange-ack")).arrayBuffer();
    return executionUnknown;
  }
  if (exchangeEnabled(env) && !allowed.current()) return executionUnknown;
  if (seq === 8 && fault === "hold-attempt-ack") {
    await (await env.HOLD.fetch("http://hold/attempt-ack")).arrayBuffer();
    return executionUnknown;
  }
  const candidate = { key, etag: landed.etag, operation_id: operation, body_hex: bodyHex };
  if (!strongETag.test(landed.etag) || !await observe(bucket, candidate) ||
      (exchangeEnabled(env) && !allowed.current())) return executionUnknown;
  sql.exec("UPDATE execution_effects SET state = 'settled', etag = ? WHERE seq = ?", landed.etag, seq);
  await ctx.storage.sync();
  return { status: op === "create" ? "created" : "swapped", etag: landed.etag, size: body.length };
}

const controlKey = (execution, suffix) => `x/${execution}/_control/${execution}/${suffix}`;
const fenceKey = (execution, stage) => controlKey(execution, `${stage.stage_id}/${stage.tasks[0].task_id}/_fence.json`);

export async function joinedEffect(ctx, env, scope, grant, allowed, wire) {
  if (!fields(wire, "args,op")) return reject("bad_execution_request");
  const { op, args } = wire;
  const { execution, prefix, root } = scope;
  const record = controlKey(execution, "_execution.json");
  const rows = executionJournal(ctx.storage.sql);
  const exchange = exchangeEnabled(env);
  if (op === "get" && exchange) return exchangeGet(ctx, env, scope, grant, allowed, wire, "coordinator");
  if (op === "get" && fields(args, "key") && typeof args.key === "string") {
    const row = rows.findLast(item => item.key === prefix + args.key && !item.key.includes("/_ops/count-read-v1/"));
    if (!row || row.state !== "settled") return reject("execution_effect_unsettled");
    const result = await env.STORE_COORDINATOR.get(args);
    if (result.status !== "ok" || result.etag !== row.etag || hex(result.body) !== row.body_hex ||
        !await observe(env.CONTROL, row)) return reject("execution_snapshot_changed");
    const { body, ...metadata } = result;
    return { ...metadata, body: hex(body) };
  }
  if (!["create", "cas"].includes(op) || !fields(args, op === "create" ? "body_hex,key" : "body_hex,etag,key") ||
      typeof args.body_hex !== "string" || args.body_hex.length > controlCap * 2 ||
      !/^(?:[0-9a-f]{2})+$/.test(args.body_hex)) return reject("execution_key_or_role");
  if (!await allowed.check() || !allowed.current()) return stopped;
  if (rows.some(row => row.identity !== grant.identity || row.state !== "settled")) return executionUnknown;
  let doc;
  try { doc = parse(args.body_hex); } catch { return reject("execution_document"); }
  const { deadline_at_ms } = JSON.parse(grant.identity);
  const open = rows.length ? parse(rows[0].body_hex) : doc;
  const common = { contract_version: 3, execution_id: execution, plan_digest: open?.plan_digest };
  const partial = rows[1] && parse(rows[1].body_hex);
  const final = rows[4] && parse(rows[4].body_hex);
  const emptyFence = stage => ({
    ...common, stage_id: stage.stage_id, task_id: stage.tasks[0].task_id, deadline_at_ms,
    fence: 0, grant_id: null, lease_expires_at_ms: 0, max_lease_expires_at_ms: 0, winner: null, closed: null,
  });
  const stageValid = (stage, output, cap, partition) =>
    fields(doc, "contract_version,execution_id,limits,output,output_root,partitioning,plan_digest,schema_fingerprint,stage_id,tasks") &&
    Object.entries(common).every(([k, v]) => doc[k] === v) && doc.stage_id === stage &&
    doc.output_root === `${root}x/${execution}/` && doc.output === output &&
    digest.test(doc.schema_fingerprint) && same(doc.partitioning, { version: 1, scheme: "Single" }) &&
    (!exchange || (fields(doc.limits, "max_bytes,max_open_partitions,max_parts") && doc.limits.max_parts === 1)) &&
    doc.limits?.max_bytes === cap && doc.limits.max_open_partitions === 1 &&
    Array.isArray(doc.tasks) && doc.tasks.length === 1 && fields(doc.tasks[0], "output_partition,task_id") &&
    typeof doc.tasks[0].task_id === "string" && /^[a-z0-9-]{1,64}$/.test(doc.tasks[0].task_id) &&
    doc.tasks[0].output_partition === partition;
  let key, previous, valid;
  switch (rows.length) {
    case 0:
      key = record;
      valid = typeof doc?.plan_digest === "string" && digest.test(doc.plan_digest) &&
        same(doc, { ...common, deadline_at_ms, stages: [], state: "Running" });
      break;
    case 1:
      key = controlKey(execution, "partial/_stage.json");
      valid = stageValid("partial", "AggregateStateExchange", exchangeCap, null);
      break;
    case 2:
      key = record;
      previous = rows[0];
      valid = same(doc, { ...open, stages: ["partial"] });
      break;
    case 3:
      key = fenceKey(execution, partial);
      valid = same(doc, emptyFence(partial));
      break;
    case 4:
      key = controlKey(execution, "final/_stage.json");
      valid = stageValid("final", "ParquetExport", outputCap, 0);
      break;
    case 5:
      key = record;
      previous = rows[2];
      valid = same(doc, { ...open, stages: ["partial", "final"] });
      break;
    case 6:
      key = fenceKey(execution, final);
      valid = same(doc, emptyFence(final));
      break;
    case 7:
      key = fenceKey(execution, partial);
      previous = rows[3];
      valid = typeof doc?.grant_id === "string" && /^[a-zA-Z0-9:_-]{1,128}$/.test(doc.grant_id) &&
        Number.isSafeInteger(doc.lease_expires_at_ms) && doc.lease_expires_at_ms > Date.now() &&
        doc.lease_expires_at_ms <= Date.now() + 120_000 &&
        same(doc, { ...emptyFence(partial), fence: 1, grant_id: doc.grant_id,
          lease_expires_at_ms: doc.lease_expires_at_ms, max_lease_expires_at_ms: doc.lease_expires_at_ms });
      break;
    default:
      if (!exchange) return reject("execution_operation_exists");
      ({ key, previous, valid } = await exchangeTransition(scope, rows, doc));
      break;
  }
  if (!valid || args.key !== key || op !== (previous ? "cas" : "create") ||
      (previous && args.etag !== previous.etag)) return reject("execution_transition");
  const verdict = await env.STORE_COORDINATOR[op]({ key, body: bytes(args.body_hex),
    ...(previous && { etag: args.etag }) });
  if (verdict.status !== "rejected" || verdict.reason !== WRITE_REFUSED) return verdict;
  // Use the current exact receipt for every prior key, including immutable stage bytes.
  const exact = exchange ? await exactSnapshot(env, scope, rows) :
    (await Promise.all([...new Map(rows.map(row => [row.key, row])).values()]
      .map(row => observe(env.CONTROL, row)))).every(Boolean);
  if (!exact) return reject("execution_snapshot_changed");
  return submit(ctx, env, grant, allowed, rows, env.CONTROL, prefix + key, op, args.etag ?? "*", args.body_hex);
}

export async function authorizeLeaf(ctx, env, scope, grant, allowed, body, allocation) {
  const sql = ctx.storage.sql;
  const rows = executionJournal(sql);
  if (rows.length !== 8 || rows.some(row => row.state !== "settled" || row.identity !== grant.identity) ||
      dispatchJournal(sql)?.task_sha256 !== null || !(body instanceof Uint8Array) ||
      body.byteLength > 1024 * 1024) return false;
  const { execution, prefix } = scope;
  if (env.COUNT_OWNER_SHA256 !== env.COUNT_STORE_OWNER_SHA256) return false;
  const stage = parse(rows[1].body_hex);
  const fence = parse(rows[7].body_hex);
  const pin = JSON.parse(grant.identity);
  const hash = await sha256Hex(body);
  const task = JSON.parse(decoder.decode(body));
  const { identity, task: { ScanToObjects: scan } = {} } = task;
  const receipt = await env.CONTROL.get(prefix + reservationKey(env));
  if (!receipt || receipt.size > 1024 || receipt.customMetadata?.operation !== pin.reservation) return false;
  const receiptBytes = new Uint8Array(await receipt.arrayBuffer());
  const reservation = JSON.parse(decoder.decode(receiptBytes));
  const allowance = reservation.leaf_read_bytes;
  if (exchangeEnabled(env) && (allowance !== 16932 || reservation.planning_read_bytes !== 16384 ||
      reservation.reserved_table_read_bytes !== 33316 || !digest.test(pin.owner) ||
      !digest.test(pin.reservation) || !digest.test(pin.marker) || task.contract_version !== 3)) return false;
  if (await sha256Hex(receiptBytes) !== pin.receipt_sha256 || allocation !== `${hash}:${allowance}` ||
      !fields(identity, "execution_id,fence,invocation_id,plan_digest,stage_id,task_id") ||
      identity.execution_id !== execution || identity.stage_id !== "partial" ||
      identity.plan_digest !== stage.plan_digest || identity.task_id !== fence.task_id ||
      identity.fence !== 1 || identity.invocation_id !== "f1-i1" ||
      task.deadline_at_ms !== pin.deadline_at_ms || Date.now() >= fence.lease_expires_at_ms ||
      scan?.scan?.table?.root_uri !== env.COUNT_QUALIFICATION_TABLE_URI || scan.scan.table.snapshot_version !== 0 ||
      !["output", "output_root", "partitioning", "schema_fingerprint", "limits"].every(k =>
        same(scan?.sink?.[k], stage[k])) ||
      !(await Promise.all([...new Map(rows.map(row => [row.key, row])).values()]
        .map(row => observe(env.CONTROL, row)))).every(Boolean) || !await allowed.check() || !allowed.current()) return false;
  const operation = rows[7].operation_id;
  const changed = sql.exec(`UPDATE joined_dispatch
    SET task_sha256 = ?, allocation = ?, attempt_operation = ?
    WHERE id = 1 AND task_sha256 IS NULL RETURNING id`, hash, allocation, operation).toArray().length === 1;
  await ctx.storage.sync();
  return changed && await allowed.check();
}

export async function leafPut(ctx, env, scope, grant, allowed, key, body, options, allocation) {
  const sql = ctx.storage.sql;
  const run = dispatchJournal(sql);
  if (!run?.task_sha256 || (exchangeEnabled(env) && allocation !== run.allocation) || !(body instanceof Uint8Array) || !fields(options?.onlyIf, "etagDoesNotMatch") ||
      options.onlyIf.etagDoesNotMatch !== "*") return reject("leaf_write_scope");
  const claim = scope.prefix + `_ops/count-read-v1/${scope.execution}`;
  const rows = executionJournal(sql);
  if (key === claim && rows.length === 8 && rows.at(-1).operation_id === run.attempt_operation &&
      body.byteLength === run.allocation.length && decoder.decode(body) === run.allocation) {
      return submit(ctx, env, grant, allowed, rows, env.OUTPUT, key, "create", "*", hex(body));
  }
  if (exchangeEnabled(env)) {
    return exchangePut(ctx, env, scope, grant, allowed, "partial", key, body, submit);
  }
  const task = parse(rows[7].body_hex).task_id;
  const firstPart = `${scope.prefix}x/${scope.execution}/${scope.execution}/partial/${task}/00000000000000000001/f1-i1/0000000000/00000000000000000000.aggstate`;
  if (key === firstPart && rows.length === 9 && rows[8].state === "settled" &&
      body.byteLength > 0 && body.byteLength <= exchangeCap) {
    const hash = await sha256Hex(body);
    sql.exec("UPDATE joined_dispatch SET refused_key = ?, refused_bytes = ?, refused_sha256 = ? WHERE id = 1 AND refused_key IS NULL",
      key, body.byteLength, hash);
    await ctx.storage.sync();
    return reject("aggregate_state_part_create_requires_authority");
  }
  return reject("leaf_write_scope");
}
