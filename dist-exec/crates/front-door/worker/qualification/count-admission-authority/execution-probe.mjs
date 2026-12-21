// Local COUNT pre-dispatch probe. Its only writable address is the empty execution record.
import { sha256Hex, WRITE_REFUSED } from "./gate.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const hex = bytes => Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("");
const unhex = value => Uint8Array.from(value.match(/../g), b => Number.parseInt(b, 16));
const digest = /^[0-9a-f]{64}$/;
const strongETag = /^[0-9a-f]{32}$/;
const maxBytes = 4096;
export const executionUnknown = { status: "unknown", attempted: true };
const reject = reason => ({ status: "rejected", reason });
const hasFields = (value, fields) => value && Object.keys(value).sort().join() === fields;

export function executionKeys(execution) {
  const control = `x/${execution}/_control/${execution}`;
  return { record: `${control}/_execution.json`, stage: `${control}/partial/_stage.json` };
}

export function executionJournal(sql) {
  return sql.exec("SELECT * FROM execution_effects ORDER BY seq").toArray();
}

export function probeJournal(sql) {
  return sql.exec("SELECT refusals, leaf, native, output, proven FROM execution_probe WHERE id = 1").one();
}

export function cleanProbe(probe) {
  return probe.leaf === 0 && probe.native === 0 && probe.output === 0;
}

export async function executionClosed(env, sql, identity, { execution, prefix }) {
  const key = prefix + executionKeys(execution).record;
  const effects = executionJournal(sql);
  const last = effects.at(-1);
  if (effects.length !== 3 || effects.some(row => row.identity !== identity || row.key !== key) ||
      effects.slice(0, -1).some(row => row.state !== "settled") ||
      !["dispatched", "settled"].includes(last.state) ||
      (last.state === "dispatched" && env.COUNT_QUALIFICATION_FAULT === "lose-close-ack")) return false;
  const object = await env.CONTROL.get(key);
  if (object?.size !== last.body_hex.length / 2 || object.customMetadata?.operation !== last.operation_id ||
      hex(new Uint8Array(await object.arrayBuffer())) !== last.body_hex ||
      (last.etag !== null && object.etag !== last.etag)) return false;
  sql.exec("UPDATE execution_effects SET state = 'settled', etag = ? WHERE seq = 3", object.etag);
  return true;
}

// One open and two cancellation CASes. The pinned read-only Store validates both record
// and stage requests. The actual stage creation hits its existing mutation refusal.
export async function executionEffect(ctx, env, { execution, prefix }, grant, allowed, wire) {
  const { record, stage } = executionKeys(execution);
  const { op, args } = wire ?? {};
  if (!hasFields(wire, "args,op") || !args) return reject("bad_execution_request");
  const sql = ctx.storage.sql;
  if (typeof args.key === "string" && args.key.startsWith(`x/${execution}/${execution}/`)) {
    sql.exec("UPDATE execution_probe SET output = output + 1 WHERE id = 1");
    return reject("execution_key_or_role");
  }
  if (op === "get" && hasFields(args, "key") && args.key === record) {
    const result = await env.STORE_COORDINATOR.get(args);
    if (result.status !== "ok") return result;
    const { body, ...metadata } = result;
    return { ...metadata, body: hex(body) };
  }
  if (!(op === "create" && hasFields(args, "body_hex,key") && [record, stage].includes(args.key)) &&
      !(op === "cas" && hasFields(args, "body_hex,etag,key") && args.key === record &&
        typeof args.etag === "string" && strongETag.test(args.etag))) return reject("execution_key_or_role");
  if (typeof args.body_hex !== "string" || args.body_hex.length > 2 * maxBytes ||
      !/^(?:[0-9a-f]{2})+$/.test(args.body_hex)) return reject("execution_body");
  const body = unhex(args.body_hex);
  const verdict = await env.STORE_COORDINATOR[op]({ key: args.key, body,
    ...(op === "cas" && { etag: args.etag }) });
  if (args.key === stage) {
    if (!allowed()) return { status: "stopped" };
    const [opened, ...rest] = executionJournal(sql);
    if (opened?.state !== "settled" || opened.identity !== grant.identity || rest.length) {
      return reject("execution_stage_unavailable");
    }
    if (hasFields(verdict, "reason,status") && verdict.status === "rejected" && verdict.reason === WRITE_REFUSED) {
      sql.exec("UPDATE execution_probe SET refusals = refusals + 1 WHERE id = 1");
    }
    return verdict;
  }
  if (verdict.status !== "rejected" || verdict.reason !== WRITE_REFUSED) return verdict;
  let doc;
  try { doc = JSON.parse(decoder.decode(body)); } catch { return reject("execution_document"); }
  const pin = JSON.parse(grant.identity);
  if (!hasFields(doc, "contract_version,deadline_at_ms,execution_id,plan_digest,stages,state") ||
      doc.contract_version !== 3 || doc.execution_id !== execution || doc.deadline_at_ms !== pin.deadline_at_ms ||
      typeof doc.plan_digest !== "string" || !digest.test(doc.plan_digest) ||
      !Array.isArray(doc.stages) || doc.stages.length !== 0) return reject("execution_document");
  const rows = executionJournal(sql);
  const prior = rows.at(-1);
  const seq = rows.length + 1;
  if (seq === 1) {
    if (op !== "create" || doc.state !== "Running") return reject("execution_transition");
  } else {
    if (seq > 3 || op !== "cas" || prior.state !== "settled" || prior.identity !== grant.identity ||
        prior.etag !== args.etag) return reject("execution_transition");
    const previous = JSON.parse(decoder.decode(unhex(prior.body_hex)));
    const next = doc.state?.Cancelled;
    if (doc.plan_digest !== previous.plan_digest || !hasFields(doc.state, "Cancelled") ||
        !hasFields(next, "at_ms,fenced,reason") || typeof next.reason !== "string" ||
        encoder.encode(next.reason).length > 1024 || !Number.isSafeInteger(next.at_ms) ||
        next.at_ms <= 0 || next.fenced !== (seq === 3) ||
        (seq === 3 && (next.at_ms !== previous.state.Cancelled.at_ms ||
          next.reason !== previous.state.Cancelled.reason))) return reject("execution_transition");
  }
  const condition = args.etag ?? "*";
  const operation = await sha256Hex(encoder.encode(JSON.stringify([
    "count-execution-probe-v1", grant.identity, grant.nonce, args.key, seq, condition, args.body_hex,
  ])));
  if (await env.CONTROL.head(prefix + "_ops/stop.json") !== null || !allowed() ||
      (seq === 1 && Date.now() >= pin.deadline_at_ms)) return { status: "stopped" };
  if (executionJournal(sql).length !== rows.length) return reject("execution_operation_exists");
  sql.exec(`INSERT INTO execution_effects
    (seq, identity, key, op, condition, operation_id, body_hex, state)
    VALUES (?, ?, ?, ?, ?, ?, ?, 'prepared')`,
  seq, grant.identity, prefix + record, op, condition, operation, args.body_hex);
  await ctx.storage.sync();

  if (seq === 3 && env.COUNT_QUALIFICATION_FAULT === "hold-close-before-cas") {
    await (await env.HOLD.fetch("http://hold/close-before-cas")).arrayBuffer();
  }

  // A prepared row prevents release. Mark dispatch durably before the bucket call. Once
  // dispatched, absence or the old ETag is insufficient to settle a missing acknowledgement.
  sql.exec("UPDATE execution_effects SET state = 'dispatched' WHERE seq = ?", seq);
  await ctx.storage.sync();
  if (!allowed() || (seq === 1 && Date.now() >= pin.deadline_at_ms)) {
    sql.exec("UPDATE execution_effects SET state = 'refused' WHERE seq = ?", seq);
    return { status: "stopped" };
  }
  sql.exec("UPDATE execution_effects SET bucket_attempted = 1 WHERE seq = ?", seq);
  const landed = await env.CONTROL.put(prefix + record, body, {
    onlyIf: op === "create" ? { etagDoesNotMatch: "*" } : { etagMatches: condition },
    customMetadata: { operation },
  });
  if (landed === null) {
    sql.exec("UPDATE execution_effects SET state = 'conflict' WHERE seq = ?", seq);
    return op === "create" ? { status: "conflict" } : { status: "stale" };
  }
  if (seq === 3 && env.COUNT_QUALIFICATION_FAULT === "lose-close-ack") return executionUnknown;
  sql.exec("UPDATE execution_effects SET state = 'settled', etag = ? WHERE seq = ?", landed.etag, seq);
  return { status: op === "create" ? "created" : "swapped", etag: landed.etag, size: landed.size };
}
